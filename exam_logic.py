"""Lệnh chạy
    python -c "import db_manager, exam_logic; print('OK')"
    python tests/test_auto.py --host 127.0.0.1 --port 9011 --udp-port 8011 --standalone
"""

from __future__ import annotations

import copy
import csv
import datetime as dt
import io
import json
import random
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from config import (
    ERR_AUTH_FAILED,
    ERR_EXAM_LOCKED,
    ERR_NOT_FOUND,
    ERR_OUT_OF_SEQUENCE,
    ERR_PERMISSION,
    ERR_STALE_SEQ,
)
from protocol import build_error

VALID_FORCE_REASONS = frozenset({"TIMEOUT", "KICK"})
LOCKED_OR_FINISHED_STATUSES = frozenset({
    "SUBMITTED",
    "TIMEOUT",
    "KICKED",
    "FORCE_SUBMITTED",
    "LOCKED",
    "EXPIRED",
})
OPEN_SESSION_STATUSES = frozenset({"OPEN", "RUNNING", "ACTIVE"})
MAX_CHAT_TEXT_LEN = 2000


def _now_iso() -> str:
    return dt.datetime.now().isoformat(timespec="seconds")


def _msg_payload(msg_type: str, **fields: Any) -> dict[str, Any]:
    """Tạo gói tin chuẩn có đồng thời khóa `type` và `cmd` cho protocol.py."""
    data: dict[str, Any] = {
        "type": msg_type,
        "cmd": msg_type,
        "timestamp": _now_iso(),
    }
    data.update(fields)
    return data


def _error_response(
    code: str,
    message: str,
    *,
    attempt_id: str | None = None,
    session_id: str | None = None,
    ref_cmd: str | None = None,
) -> dict[str, Any]:
    """Tạo payload lỗi chuẩn theo mã E001-E010 trong config.py."""
    payload: dict[str, Any] = {
        "ok": False,
        "type": "ERROR",
        "cmd": "ERROR",
        "code": code,
        "message": message,
        "timestamp": _now_iso(),
    }
    if attempt_id is not None:
        payload["attempt_id"] = attempt_id
    if session_id is not None:
        payload["session_id"] = session_id
    if ref_cmd is not None:
        payload["ref_cmd"] = ref_cmd
    return payload


# ==============================================================================
# --- BẮT ĐẦU PHẦN CỦA TV4: ĐINH THỊ MỸ DUYÊN (3120224037) - Xáo đề seed & SAVE chống ghi đè ---
# ==============================================================================
def build_student_exam(
    attempt_id: str,
    questions: list[dict[str, Any]],
    seed: int,
    remaining_sec: int,
    saved_map: dict[str, Any] | None = None,
    review_list: list[Any] | None = None,
    seqs_map: dict[str, int] | None = None,
) -> dict[str, Any]:
    """Dựng gói EXAM đã xáo trộn nhất quán theo seed (tuyệt đối không gửi đáp án đúng)."""
    rng = random.Random(int(seed))

    # Sao chép sâu để không làm biến đổi ngân hàng câu hỏi gốc trên bộ nhớ Server
    shuffled_questions = copy.deepcopy(questions)
    rng.shuffle(shuffled_questions)

    sanitized_questions: list[dict[str, Any]] = []
    for q in shuffled_questions:
        qid = q.get("qid") if q.get("qid") is not None else q.get("id")
        content = str(q.get("q") or q.get("content") or q.get("text") or "")
        q_type = str(q.get("q_type") or "").strip().lower()
        is_multi = bool(q.get("multi", False)) or q_type in {"multiple", "multi", "checkbox", "weighted"}

        # Xáo trộn phương án lựa chọn (hỗ trợ cả list ["A...", "B..."] và dict {"A": "..."} và JSON string)
        raw_opts = q.get("options") if q.get("options") is not None else q.get("opt")
        while isinstance(raw_opts, str):
            stripped = raw_opts.strip()
            if not stripped:
                raw_opts = []
                break
            try:
                raw_opts = json.loads(stripped)
            except json.JSONDecodeError:
                raw_opts = []
                break

        if isinstance(raw_opts, dict):
            items = list(raw_opts.items())
            rng.shuffle(items)
            shuffled_opts: Any = dict(items)
        elif isinstance(raw_opts, list):
            shuffled_opts = list(raw_opts)
            rng.shuffle(shuffled_opts)
        else:
            shuffled_opts = []

        sanitized_questions.append(
            {
                "qid": qid,
                "id": qid,
                "q": content,
                "content": content,
                "options": shuffled_opts,
                "q_type": q_type or ("multiple" if is_multi else "single"),
                "multi": is_multi,
            }
        )

    rem = max(0, int(remaining_sec))
    return {
        "type": "EXAM",
        "cmd": "EXAM",
        "attempt_id": str(attempt_id),
        "remaining": rem,
        "remaining_sec": rem,
        "questions": sanitized_questions,
        "saved": dict(saved_map or {}),
        "review": list(review_list or []),
        "seqs": dict(seqs_map or {}),
        "seed": int(seed),
    }


def handle_save_answer(
    attempt_state: dict[str, Any] | None,
    msg: dict[str, Any],
    now_ts: float,
    persist_fn: Callable[[str, Any, list[str], bool, int, float], None] | None = None,
) -> dict[str, Any]:
    """Xử lý gói SAVE kèm số thứ tự seq chống ghi đè gói tin cũ đến trễ."""
    if not attempt_state or attempt_state.get("status") != "IN_PROGRESS":
        return build_error(ERR_EXAM_LOCKED, "Bài thi đã nộp hoặc phiên làm bài không còn hiệu lực")

    req_attempt = str(msg.get("attempt_id", "")).strip()
    cur_attempt = str(attempt_state.get("attempt_id", "")).strip()
    if not req_attempt or not cur_attempt or req_attempt != cur_attempt:
        return build_error(ERR_OUT_OF_SEQUENCE, "Thiếu hoặc sai mã lượt thi (attempt_id)")

    # 1. Kiểm tra đồng hồ chuẩn Server (het_gio = bat_dau + thoi_luong + cong_gio)
    deadline = float(attempt_state.get("deadline", 0))
    if deadline > 0 and float(now_ts) > deadline:
        attempt_state["status"] = "TIMEOUT"
        return build_error(ERR_EXAM_LOCKED, "Đã hết giờ làm bài, từ chối lưu thêm đáp án")

    # 2. Kiểm tra dữ liệu đầu vào (qid, seq)
    qid = msg.get("qid")
    if qid is None or str(qid).strip() == "":
        return build_error(ERR_OUT_OF_SEQUENCE, "Thiếu mã câu hỏi (qid) trong gói SAVE")

    try:
        new_seq = int(msg.get("seq", 0))
    except (TypeError, ValueError):
        return build_error(ERR_OUT_OF_SEQUENCE, "Số thứ tự lưu (seq) không hợp lệ")

    qid_str = str(qid)
    seqs_map: dict[str, int] = attempt_state.setdefault("seqs", {})
    old_seq = int(seqs_map.get(qid_str, 0))

    # 3. Chống ghi đè: từ chối gói tin cũ đến trễ (seq <= old_seq)
    if new_seq <= old_seq:
        return build_error(
            ERR_STALE_SEQ,
            f"Từ chối gói lưu cũ (seq={new_seq} <= seq đã lưu={old_seq})",
            qid=qid,
            seq=new_seq,
        )

    raw_selected = msg.get("selected") if msg.get("selected") is not None else msg.get("ans", [])
    if isinstance(raw_selected, list):
        selected = [str(x) for x in raw_selected]
    elif raw_selected is None or str(raw_selected) == "":
        selected = []
    else:
        selected = [str(raw_selected)]

    is_review = bool(msg.get("review", False))

    # 4. Ghi và COMMIT vào SQLite trước khi cập nhật RAM & trả về SAVED
    if persist_fn is not None:
        persist_fn(cur_attempt, qid, selected, is_review, new_seq, float(now_ts))

    seqs_map[qid_str] = new_seq
    attempt_state.setdefault("answers", {})[qid_str] = selected
    review_set: set[str] = attempt_state.setdefault("review", set())
    if is_review:
        review_set.add(qid_str)
    else:
        review_set.discard(qid_str)

    return {
        "type": "SAVED",
        "cmd": "SAVED",
        "attempt_id": cur_attempt,
        "qid": qid,
        "seq": new_seq,
    }
# --- KẾT THÚC PHẦN CỦA TV4: ĐINH THỊ MỸ DUYÊN (3120224037) ---


# ==============================================================================
# --- BẮT ĐẦU PHẦN CỦA TV5: PHAN THANH TRÚC (3120224161) - Nộp/Thu bài, Chấm điểm, CSV & Chat ---
# ==============================================================================
# PHẦN 1 (TV5 - F12): NỘP BÀI, THU BÀI CƯỠNG CHẾ & CHẤM ĐIỂM TỰ ĐỘNG
def _normalize_selected(selected: Any) -> list[str]:
    if selected is None:
        return []
    if isinstance(selected, (list, tuple, set)):
        items = [str(x).strip() for x in selected if str(x).strip() != ""]
    else:
        s = str(selected).strip()
        items = [s] if s else []
    return list(dict.fromkeys(items))


def grade_question(question: dict[str, Any], selected: Any) -> dict[str, Any]:
    qid = int(question["qid"])
    max_points = float(question.get("points", 1.0))
    q_type = str(question.get("q_type", "single")).lower()
    correct_list = [
        str(x).strip()
        for x in (question.get("correct") or [])
        if str(x).strip() != ""
    ]
    correct_set = set(correct_list)
    weights: dict[str, float] = question.get("weights") or {}

    chosen_list = _normalize_selected(selected)
    chosen_set = set(chosen_list)

    if not chosen_set:
        return {
            "qid": qid,
            "earned": 0.0,
            "max_points": max_points,
            "is_correct": False,
            "answered": False,
            "selected": [],
        }

    if weights:
        raw_ratio = sum(float(weights.get(opt, 0.0)) for opt in chosen_set)
        clamped_ratio = max(0.0, min(1.0, raw_ratio))
        earned = round(max_points * clamped_ratio, 4)
        is_correct = chosen_set == correct_set and earned >= round(max_points, 4)
        return {
            "qid": qid,
            "earned": earned,
            "max_points": max_points,
            "is_correct": is_correct,
            "answered": True,
            "selected": sorted(chosen_set),
        }

    if q_type in {"multiple", "multi", "checkbox", "weighted"} or len(correct_set) > 1:
        if not correct_set:
            earned = 0.0
        else:
            hits = len(chosen_set & correct_set)
            wrong_picks = len(chosen_set - correct_set)
            ratio = max(0.0, (hits - wrong_picks) / len(correct_set))
            earned = round(max_points * ratio, 4)
        is_correct = (chosen_set == correct_set) and len(correct_set) > 0
        return {
            "qid": qid,
            "earned": earned,
            "max_points": max_points,
            "is_correct": is_correct,
            "answered": True,
            "selected": sorted(chosen_set),
        }

    is_correct = len(chosen_set) == 1 and chosen_set == correct_set
    earned = round(max_points, 4) if is_correct else 0.0
    return {
        "qid": qid,
        "earned": earned,
        "max_points": max_points,
        "is_correct": is_correct,
        "answered": True,
        "selected": sorted(chosen_set),
    }


def grade_attempt(
    questions: list[dict[str, Any]],
    saved_answers: dict[int, Any],
) -> dict[str, Any]:
    total_score = 0.0
    max_score = 0.0
    correct_count = 0
    details: list[dict[str, Any]] = []

    for q in questions:
        qid = int(q["qid"])
        res = grade_question(q, saved_answers.get(qid, []))
        total_score += float(res["earned"])
        max_score += float(res["max_points"])
        if res["is_correct"]:
            correct_count += 1
        details.append(res)

    normalized_score = round((total_score / max_score) * 10.0, 2) if max_score > 0 else 0.0

    return {
        "score": normalized_score,
        "max_score": 10.0,
        "correct": correct_count,
        "total_questions": len(questions),
        "details": details,
    }


def _is_expired(attempt: dict[str, Any], now_ts: float) -> bool:
    end_time = attempt.get("end_time")
    if end_time is None:
        return False
    try:
        extra_sec = float(attempt.get("extra_sec") or 0.0)
        return now_ts > (float(end_time) + extra_sec)
    except (ValueError, TypeError):
        return False


def handle_submit(
    db: Any,
    attempt_id: str,
    now_ts: float | None = None,
) -> dict[str, Any]:
    if not isinstance(attempt_id, str) or not attempt_id.strip():
        return _error_response(
            ERR_NOT_FOUND,
            "Thiếu hoặc sai định dạng mã lượt thi (attempt_id).",
            ref_cmd="SUBMIT",
        )

    clean_attempt_id = attempt_id.strip()
    ts = time.time() if now_ts is None else float(now_ts)

    try:
        attempt = db.get_attempt_for_submission(clean_attempt_id)
        if attempt is None:
            return _error_response(
                ERR_NOT_FOUND,
                f"Không tìm thấy lượt thi '{clean_attempt_id}'.",
                attempt_id=clean_attempt_id,
                ref_cmd="SUBMIT",
            )

        status = str(attempt.get("status") or "").upper()
        if status in LOCKED_OR_FINISHED_STATUSES:
            return _error_response(
                ERR_EXAM_LOCKED,
                "Bài thi đã được nộp hoặc phiên thi đã bị khóa, không thể nộp lại.",
                attempt_id=clean_attempt_id,
                ref_cmd="SUBMIT",
            )

        if status != "IN_PROGRESS":
            return _error_response(
                ERR_EXAM_LOCKED,
                f"Phiên thi hiện ở trạng thái '{status}', không thể thực hiện nộp bài.",
                attempt_id=clean_attempt_id,
                ref_cmd="SUBMIT",
            )

        if _is_expired(attempt, ts):
            return handle_force_submit(db, clean_attempt_id, reason="TIMEOUT", now_ts=ts)

        session_id = str(attempt["session_id"])
        questions, saved_answers = db.get_attempt_questions_and_answers(
            clean_attempt_id, session_id
        )
        graded = grade_attempt(questions, saved_answers)

        finalized = db.finalize_attempt_idempotent(
            attempt_id=clean_attempt_id,
            target_status="SUBMITTED",
            score=graded["score"],
            reason="MANUAL_SUBMIT",
            now_ts=ts,
        )

        return _msg_payload(
            "SUBMITTED",
            ok=True,
            attempt_id=clean_attempt_id,
            status="SUBMITTED",
            score=finalized["score"],
            correct=graded["correct"],
            total_questions=graded["total_questions"],
            details=graded["details"],
            idempotent_replay=bool(finalized.get("already_finalized")),
        )
    except Exception:
        return _error_response(
            ERR_EXAM_LOCKED,
            "Đã xảy ra lỗi khi xử lý nộp bài, vui lòng thử lại hoặc liên hệ giám thị.",
            attempt_id=clean_attempt_id,
            ref_cmd="SUBMIT",
        )


def handle_force_submit(
    db: Any,
    attempt_id: str,
    reason: str,
    now_ts: float | None = None,
) -> dict[str, Any]:
    if not isinstance(attempt_id, str) or not attempt_id.strip():
        return _error_response(
            ERR_NOT_FOUND,
            "Thiếu hoặc sai định dạng mã lượt thi (attempt_id).",
            ref_cmd="FORCE_SUBMIT",
        )

    clean_attempt_id = attempt_id.strip()
    clean_reason = str(reason or "").strip().upper()
    if clean_reason not in VALID_FORCE_REASONS:
        return _error_response(
            ERR_PERMISSION,
            "Lý do thu bài cưỡng chế không hợp lệ (chỉ hỗ trợ TIMEOUT hoặc KICK).",
            attempt_id=clean_attempt_id,
            ref_cmd="FORCE_SUBMIT",
        )

    ts = time.time() if now_ts is None else float(now_ts)

    try:
        attempt = db.get_attempt_for_submission(clean_attempt_id)
        if attempt is None:
            return _error_response(
                ERR_NOT_FOUND,
                f"Không tìm thấy lượt thi '{clean_attempt_id}' để thu bài cưỡng chế.",
                attempt_id=clean_attempt_id,
                ref_cmd="FORCE_SUBMIT",
            )

        current_status = str(attempt.get("status") or "").upper()
        if current_status in LOCKED_OR_FINISHED_STATUSES:
            existing_score = float(
                attempt.get("score") if attempt.get("score") is not None else 0.0
            )
            existing_reason = attempt.get("submit_reason") or clean_reason
            return _msg_payload(
                "FORCE_SUBMIT",
                ok=True,
                attempt_id=clean_attempt_id,
                status=current_status,
                reason=existing_reason,
                score=round(existing_score, 4),
                idempotent_replay=True,
            )

        session_id = str(attempt["session_id"])
        questions, saved_answers = db.get_attempt_questions_and_answers(
            clean_attempt_id, session_id
        )
        graded = grade_attempt(questions, saved_answers)

        target_status = "TIMEOUT" if clean_reason == "TIMEOUT" else "KICKED"
        finalized = db.finalize_attempt_idempotent(
            attempt_id=clean_attempt_id,
            target_status=target_status,
            score=graded["score"],
            reason=clean_reason,
            now_ts=ts,
        )

        return _msg_payload(
            "FORCE_SUBMIT",
            ok=True,
            attempt_id=clean_attempt_id,
            status=finalized["status"],
            reason=finalized.get("reason") or clean_reason,
            score=finalized["score"],
            correct=graded["correct"],
            total_questions=graded["total_questions"],
            idempotent_replay=bool(finalized.get("already_finalized")),
        )
    except Exception:
        return _error_response(
            ERR_EXAM_LOCKED,
            "Không thể hoàn tất thu bài cưỡng chế do lỗi dữ liệu phía máy chủ.",
            attempt_id=clean_attempt_id,
            ref_cmd="FORCE_SUBMIT",
        )


# PHẦN 2 (TV5 - F13): THỐNG KÊ KẾT QUẢ & XUẤT TỆP CSV (RESULTS / EXPORT)
def build_results_payload(db: Any, session_id: str) -> dict[str, Any]:
    if not isinstance(session_id, str) or not session_id.strip():
        return _error_response(
            ERR_NOT_FOUND,
            "Thiếu hoặc sai định dạng mã ca thi (session_id).",
            ref_cmd="RESULTS",
        )

    clean_session_id = session_id.strip()
    session_info = db.get_session_info(clean_session_id)
    if session_info is None:
        return _error_response(
            ERR_NOT_FOUND,
            f"Không tìm thấy ca thi '{clean_session_id}'.",
            session_id=clean_session_id,
            ref_cmd="RESULTS",
        )

    scoreboard = db.get_session_scoreboard(clean_session_id)
    question_stats = db.get_question_statistics(clean_session_id)

    finalized_scores = [
        float(item["score"])
        for item in scoreboard
        if item["status"] in LOCKED_OR_FINISHED_STATUSES
    ]

    summary = {
        "total_students": len(scoreboard),
        "submitted_count": len(finalized_scores),
        "avg_score": (
            round(sum(finalized_scores) / len(finalized_scores), 4)
            if finalized_scores
            else 0.0
        ),
        "max_score": max(finalized_scores) if finalized_scores else 0.0,
        "min_score": min(finalized_scores) if finalized_scores else 0.0,
    }

    return _msg_payload(
        "RESULTS",
        ok=True,
        session_id=clean_session_id,
        session_title=session_info.get("title", ""),
        session_status=session_info.get("status", ""),
        summary=summary,
        scoreboard=scoreboard,
        question_stats=question_stats,
    )


def _write_csv_if_needed(csv_text: str, file_path: str | Path | None) -> str | None:
    if file_path is None:
        return None
    out_path = Path(file_path)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with out_path.open("w", encoding="utf-8-sig", newline="") as f:
        f.write(csv_text)
    return str(out_path)


def export_scoreboard_csv(
    db: Any,
    session_id: str,
    file_path: str | Path | None = None,
) -> dict[str, Any]:
    result = build_results_payload(db, session_id)
    if not result.get("ok"):
        return result

    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow([
        "STT",
        "MSSV",
        "Họ và tên",
        "Lớp",
        "Trạng thái phiên",
        "Điểm số",
        "Thời điểm nộp/hoàn thành",
        "Ghi chú thu bài",
    ])
    for row in result["scoreboard"]:
        writer.writerow([
            row["stt"],
            row["mssv"],
            row["full_name"],
            row["class_name"],
            row["status"],
            f"{row['score']:.2f}",
            row["completed_at"],
            row["submit_reason"],
        ])

    csv_content = buf.getvalue()
    saved_path = _write_csv_if_needed(csv_content, file_path)
    return _msg_payload(
        "EXPORT",
        ok=True,
        export_type="SCOREBOARD",
        session_id=result["session_id"],
        row_count=len(result["scoreboard"]),
        file_path=saved_path,
        csv_content=csv_content,
    )


def export_question_stats_csv(
    db: Any,
    session_id: str,
    file_path: str | Path | None = None,
) -> dict[str, Any]:
    result = build_results_payload(db, session_id)
    if not result.get("ok"):
        return result

    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow([
        "Mã câu (QID)",
        "Chương",
        "Mức độ",
        "Nội dung câu hỏi",
        "Điểm câu",
        "Tổng lượt thi",
        "Số lượt đúng",
        "Tỉ lệ đúng (%)",
        "Số lượt sai",
        "Tỉ lệ sai (%)",
        "Số lượt bỏ trống",
        "Tỉ lệ bỏ trống (%)",
    ])
    for q in result["question_stats"]:
        writer.writerow([
            q["qid"],
            q["chapter"],
            q["level"],
            q["content"],
            f"{q['points']:.2f}",
            q["total_attempts"],
            q["correct_count"],
            f"{q['correct_rate']:.2f}",
            q["wrong_count"],
            f"{q['wrong_rate']:.2f}",
            q["blank_count"],
            f"{q['blank_rate']:.2f}",
        ])

    csv_content = buf.getvalue()
    saved_path = _write_csv_if_needed(csv_content, file_path)
    return _msg_payload(
        "EXPORT",
        ok=True,
        export_type="QUESTION_STATS",
        session_id=result["session_id"],
        row_count=len(result["question_stats"]),
        file_path=saved_path,
        csv_content=csv_content,
    )


def export_full_report_csv(
    db: Any,
    session_id: str,
    file_path: str | Path | None = None,
) -> dict[str, Any]:
    result = build_results_payload(db, session_id)
    if not result.get("ok"):
        return result

    buf = io.StringIO(newline="")
    writer = csv.writer(buf)
    writer.writerow([
        f"BÁO CÁO KẾT QUẢ CA THI: {result['session_id']} - {result['session_title']}"
    ])
    writer.writerow([
        "Tổng thí sinh",
        result["summary"]["total_students"],
        "Đã nộp bài",
        result["summary"]["submitted_count"],
        "Điểm trung bình",
        f"{result['summary']['avg_score']:.2f}",
    ])
    writer.writerow([])

    writer.writerow(["I. BẢNG ĐIỂM THÍ SINH"])
    writer.writerow([
        "STT",
        "MSSV",
        "Họ và tên",
        "Lớp",
        "Trạng thái phiên",
        "Điểm số",
        "Thời điểm nộp/hoàn thành",
        "Lý do thu bài",
    ])
    for row in result["scoreboard"]:
        writer.writerow([
            row["stt"],
            row["mssv"],
            row["full_name"],
            row["class_name"],
            row["status"],
            f"{row['score']:.2f}",
            row["completed_at"],
            row["submit_reason"],
        ])

    writer.writerow([])
    writer.writerow(["II. THỐNG KÊ TỪNG CÂU HỎI"])
    writer.writerow([
        "Mã câu (QID)",
        "Chương",
        "Mức độ",
        "Nội dung câu hỏi",
        "Điểm tối đa",
        "Tổng lượt thi",
        "Đúng",
        "Tỉ lệ đúng (%)",
        "Sai",
        "Tỉ lệ sai (%)",
        "Bỏ trống",
        "Tỉ lệ bỏ trống (%)",
    ])
    for q in result["question_stats"]:
        writer.writerow([
            q["qid"],
            q["chapter"],
            q["level"],
            q["content"],
            f"{q['points']:.2f}",
            q["total_attempts"],
            q["correct_count"],
            f"{q['correct_rate']:.2f}",
            q["wrong_count"],
            f"{q['wrong_rate']:.2f}",
            q["blank_count"],
            f"{q['blank_rate']:.2f}",
        ])

    csv_content = buf.getvalue()
    saved_path = _write_csv_if_needed(csv_content, file_path)
    return _msg_payload(
        "EXPORT",
        ok=True,
        export_type="FULL_REPORT",
        session_id=result["session_id"],
        student_count=len(result["scoreboard"]),
        question_count=len(result["question_stats"]),
        file_path=saved_path,
        csv_content=csv_content,
    )


# PHẦN 3 (TV5 - F14..F17): KÊNH CHAT PHÒNG THI & VÒNG ĐỜI PHIÊN (SANS-I/O)
@dataclass
class ClientPresence:
    conn_id: str
    user_id: str
    display_name: str
    role: str = "student"
    session_id: str | None = None
    attempt_status: str = "WAIT"
    joined_at: float = field(default_factory=time.time)
    cleaned_up: bool = False

    def is_in_progress_student(self) -> bool:
        return str(self.role or "").strip().lower() != "supervisor" and (
            str(self.attempt_status or "").strip().upper() == "IN_PROGRESS"
        )

    def to_online_item(self) -> dict[str, Any]:
        item: dict[str, Any] = {
            "conn_id": self.conn_id,
            "user_id": self.user_id,
            "display_name": self.display_name,
            "role": self.role,
            "session_id": self.session_id,
            "attempt_status": self.attempt_status,
        }
        if self.role == "student":
            item["mssv"] = self.user_id
        return item


@dataclass
class OutboundMessage:
    recipients: list[str]
    payload: dict[str, Any]


@dataclass
class RoomState:
    session_id: str = "DEFAULT"
    session_status: str = "RUNNING"
    chat_locked: bool = False
    clients: dict[str, ClientPresence] = field(default_factory=dict)

    def get_active_client(self, conn_id: str) -> ClientPresence | None:
        client = self.clients.get(conn_id)
        if client is None or client.cleaned_up:
            return None
        return client

    def find_online_conns_by_user(self, target_user_id: str) -> list[str]:
        clean_target = str(target_user_id).strip()
        return [
            cid
            for cid, c in self.clients.items()
            if not c.cleaned_up and c.user_id == clean_target
        ]

    def get_all_active_conn_ids(self) -> list[str]:
        return [cid for cid, c in self.clients.items() if not c.cleaned_up]

    def get_supervisor_conns(self) -> list[str]:
        return [
            cid
            for cid, c in self.clients.items()
            if not c.cleaned_up and str(c.role or "").strip().lower() == "supervisor"
        ]

    def get_non_exam_conn_ids(self) -> list[str]:
        """Các kết nối ở phòng chờ/sau nộp bài/giám thị (loại trừ thí sinh đang làm bài IN_PROGRESS)."""
        return [
            cid
            for cid, c in self.clients.items()
            if not c.cleaned_up and not c.is_in_progress_student()
        ]

    def build_online_list_entries(self) -> list[dict[str, Any]]:
        return [c.to_online_item() for c in self.clients.values() if not c.cleaned_up]


def _is_session_chat_allowed(state: RoomState) -> tuple[bool, str]:
    if state.chat_locked:
        return False, "Kênh chat hiện đang bị khóa theo chính sách ca thi."
    if str(state.session_status or "").upper() not in OPEN_SESSION_STATUSES:
        return (
            False,
            f"Ca thi đang ở trạng thái '{state.session_status}', không thể gửi tin nhắn chung.",
        )
    return True, ""


def handle_join(
    state: RoomState,
    conn_id: str,
    user_id: str,
    display_name: str,
    role: str = "student",
    session_id: str | None = None,
    attempt_status: str | None = None,
) -> list[OutboundMessage]:
    clean_conn = str(conn_id).strip()
    clean_user = str(user_id).strip()
    clean_name = str(display_name).strip() or clean_user
    clean_role = str(role or "student").strip().lower()
    effective_session = session_id or state.session_id
    if attempt_status is not None and str(attempt_status).strip():
        clean_attempt_status = str(attempt_status).strip().upper()
    else:
        clean_attempt_status = "SUPERVISOR" if clean_role == "supervisor" else "WAIT"

    if not clean_conn or not clean_user:
        return [
            OutboundMessage(
                recipients=[clean_conn] if clean_conn else [],
                payload=_error_response(
                    ERR_AUTH_FAILED,
                    "Thiếu thông tin kết nối hoặc định danh người dùng khi vào phòng.",
                    ref_cmd="JOIN",
                ),
            )
        ]

    messages: list[OutboundMessage] = []
    existing = state.clients.get(clean_conn)
    if existing is not None and not existing.cleaned_up:
        messages.extend(handle_leave(state, clean_conn, reason="REJOIN"))

    state.clients[clean_conn] = ClientPresence(
        conn_id=clean_conn,
        user_id=clean_user,
        display_name=clean_name,
        role=clean_role,
        session_id=effective_session,
        attempt_status=clean_attempt_status,
        joined_at=time.time(),
        cleaned_up=False,
    )

    all_active = state.get_all_active_conn_ids()
    online_entries = state.build_online_list_entries()
    ts = _now_iso()

    join_extra: dict[str, Any] = {
        "event": "JOIN",
        "session_id": effective_session,
        "user_id": clean_user,
        "display_name": clean_name,
        "role": clean_role,
        "timestamp": ts,
        "online_count": len(online_entries),
    }
    if clean_role == "student":
        join_extra["mssv"] = clean_user

    messages.append(
        OutboundMessage(recipients=all_active, payload=_msg_payload("USER_JOINED", **join_extra))
    )
    messages.append(
        OutboundMessage(
            recipients=all_active,
            payload=_msg_payload(
                "ONLINE_LIST",
                session_id=effective_session,
                users=online_entries,
                count=len(online_entries),
                timestamp=ts,
            ),
        )
    )
    return messages


def handle_leave(
    state: RoomState,
    conn_id: str,
    reason: str = "QUIT",
) -> list[OutboundMessage]:
    clean_conn = str(conn_id).strip()
    presence = state.clients.get(clean_conn)
    if presence is None or presence.cleaned_up:
        return []

    presence.cleaned_up = True
    state.clients.pop(clean_conn, None)

    remaining_conns = state.get_all_active_conn_ids()
    online_entries = state.build_online_list_entries()
    if not remaining_conns:
        return []

    ts = _now_iso()
    clean_reason = str(reason or "QUIT").strip().upper()
    left_extra: dict[str, Any] = {
        "event": "LEAVE",
        "session_id": presence.session_id or state.session_id,
        "user_id": presence.user_id,
        "display_name": presence.display_name,
        "role": presence.role,
        "reason": clean_reason,
        "timestamp": ts,
        "online_count": len(online_entries),
    }
    if presence.role == "student":
        left_extra["mssv"] = presence.user_id

    return [
        OutboundMessage(recipients=remaining_conns, payload=_msg_payload("USER_LEFT", **left_extra)),
        OutboundMessage(
            recipients=remaining_conns,
            payload=_msg_payload(
                "ONLINE_LIST",
                session_id=presence.session_id or state.session_id,
                users=online_entries,
                count=len(online_entries),
                timestamp=ts,
            ),
        ),
    ]


def set_client_attempt_status(state: RoomState, conn_id: str, attempt_status: str) -> None:
    """Cập nhật trạng thái bài thi của kết nối trong phòng (WAIT / IN_PROGRESS / SUBMITTED / TIMEOUT / KICKED)."""
    presence = state.get_active_client(str(conn_id).strip())
    if presence is not None and presence.role != "supervisor":
        presence.attempt_status = str(attempt_status or "WAIT").strip().upper()


def handle_online_list(
    state: RoomState,
    conn_id: str,
) -> list[OutboundMessage]:
    clean_conn = str(conn_id).strip()
    sender = state.get_active_client(clean_conn)
    if sender is None:
        return [
            OutboundMessage(
                recipients=[clean_conn] if clean_conn else [],
                payload=_error_response(
                    ERR_OUT_OF_SEQUENCE,
                    "Phiên chưa đăng nhập hoặc chưa tham gia phòng thi.",
                    ref_cmd="ONLINE_LIST",
                ),
            )
        ]

    if sender.is_in_progress_student():
        # Khi thí sinh đang làm bài (IN_PROGRESS), chỉ cho phép thấy Giám thị để giữ riêng tư phòng thi.
        online_entries = [
            c.to_online_item()
            for c in state.clients.values()
            if not c.cleaned_up and (c.role == "supervisor" or c.conn_id == clean_conn)
        ]
    else:
        online_entries = state.build_online_list_entries()
    return [
        OutboundMessage(
            recipients=[clean_conn],
            payload=_msg_payload(
                "ONLINE_LIST",
                session_id=sender.session_id or state.session_id,
                users=online_entries,
                count=len(online_entries),
            ),
        )
    ]


def handle_chat_public(
    state: RoomState,
    sender_conn_id: str,
    text: Any,
    msg_id: str | None = None,
) -> list[OutboundMessage]:
    clean_sender_conn = str(sender_conn_id).strip()
    sender = state.get_active_client(clean_sender_conn)
    if sender is None:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn] if clean_sender_conn else [],
                payload=_error_response(
                    ERR_OUT_OF_SEQUENCE,
                    "Bạn cần đăng nhập và vào phòng trước khi gửi tin nhắn công khai.",
                    ref_cmd="CHAT_PUBLIC",
                ),
            )
        ]

    is_supervisor = str(sender.role or "").strip().lower() == "supervisor"
    if not is_supervisor:
        allowed, policy_msg = _is_session_chat_allowed(state)
        if not allowed:
            return [
                OutboundMessage(
                    recipients=[clean_sender_conn],
                    payload=_error_response(ERR_PERMISSION, policy_msg, ref_cmd="CHAT_PUBLIC"),
                )
            ]

    clean_text = "" if text is None else str(text).strip()
    if not clean_text:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload=_error_response(
                    ERR_NOT_FOUND,
                    "Nội dung tin nhắn công khai không được để trống.",
                    ref_cmd="CHAT_PUBLIC",
                ),
            )
        ]
    if len(clean_text) > MAX_CHAT_TEXT_LEN:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload=_error_response(
                    ERR_PERMISSION,
                    f"Tin nhắn vượt quá giới hạn {MAX_CHAT_TEXT_LEN} ký tự.",
                    ref_cmd="CHAT_PUBLIC",
                ),
            )
        ]

    # Khi thí sinh đang làm bài (IN_PROGRESS): chặn broadcast cho bạn thi, chỉ định tuyến sang kênh Hỗ trợ Giám thị.
    if sender.is_in_progress_student():
        supervisor_conns = state.get_supervisor_conns()
        if not supervisor_conns:
            return [
                OutboundMessage(
                    recipients=[clean_sender_conn],
                    payload=_error_response(
                        ERR_NOT_FOUND,
                        "Đang làm bài: chỉ có thể gửi hỗ trợ tới Giám thị, nhưng hiện chưa có Giám thị trực tuyến.",
                        ref_cmd="CHAT_PUBLIC",
                    ),
                )
            ]
        support_extra: dict[str, Any] = {
            "scope": "SUPERVISOR_SUPPORT",
            "routed_to_supervisor": True,
            "session_id": sender.session_id or state.session_id,
            "sender_id": sender.user_id,
            "sender_name": sender.display_name,
            "sender_role": sender.role,
            "target_id": "SUPERVISOR",
            "target_name": "Giám thị coi thi",
            "text": clean_text,
        }
        if msg_id:
            support_extra["msg_id"] = str(msg_id)
        support_payload = _msg_payload("CHAT_PRIVATE", **support_extra)
        return [
            OutboundMessage(recipients=supervisor_conns, payload=support_payload),
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload={**support_payload, "delivered": True},
            ),
        ]

    extra: dict[str, Any] = {
        "scope": "PUBLIC",
        "session_id": sender.session_id or state.session_id,
        "sender_id": sender.user_id,
        "sender_name": sender.display_name,
        "sender_role": sender.role,
        "text": clean_text,
    }
    if msg_id:
        extra["msg_id"] = str(msg_id)

    # Giám thị broadcast toàn phòng thi; thí sinh (WAIT / sau khi nộp bài) chỉ phát cho nhóm không phải IN_PROGRESS + Giám thị.
    recipients = state.get_all_active_conn_ids() if is_supervisor else state.get_non_exam_conn_ids()
    return [
        OutboundMessage(
            recipients=recipients,
            payload=_msg_payload("CHAT_PUBLIC", **extra),
        )
    ]


def handle_chat_private(
    state: RoomState,
    sender_conn_id: str,
    target_user_id: Any,
    text: Any,
    msg_id: str | None = None,
) -> list[OutboundMessage]:
    clean_sender_conn = str(sender_conn_id).strip()
    sender = state.get_active_client(clean_sender_conn)
    if sender is None:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn] if clean_sender_conn else [],
                payload=_error_response(
                    ERR_OUT_OF_SEQUENCE,
                    "Bạn cần đăng nhập và vào phòng trước khi gửi tin nhắn riêng.",
                    ref_cmd="CHAT_PRIVATE",
                ),
            )
        ]

    clean_target_user = "" if target_user_id is None else str(target_user_id).strip()
    if not clean_target_user:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload=_error_response(
                    ERR_NOT_FOUND,
                    "Thiếu thông tin người nhận tin nhắn riêng.",
                    ref_cmd="CHAT_PRIVATE",
                ),
            )
        ]

    clean_text = "" if text is None else str(text).strip()
    if not clean_text:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload=_error_response(
                    ERR_NOT_FOUND,
                    "Nội dung tin nhắn riêng không được để trống.",
                    ref_cmd="CHAT_PRIVATE",
                ),
            )
        ]
    if len(clean_text) > MAX_CHAT_TEXT_LEN:
        return [
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload=_error_response(
                    ERR_PERMISSION,
                    f"Tin nhắn riêng vượt quá giới hạn {MAX_CHAT_TEXT_LEN} ký tự.",
                    ref_cmd="CHAT_PRIVATE",
                ),
            )
        ]

    target_conns = state.find_online_conns_by_user(clean_target_user)
    is_supervisor = str(sender.role or "").strip().lower() == "supervisor"

    if sender.is_in_progress_student():
        # Thí sinh đang làm bài (IN_PROGRESS): chặn hoàn toàn @MSSV hoặc bất kỳ ai không phải Giám thị trực tuyến.
        target_is_supervisor = bool(target_conns) and all(
            (p := state.clients.get(cid)) is not None and str(p.role or "").strip().lower() == "supervisor"
            for cid in target_conns
        )
        if not target_is_supervisor:
            return [
                OutboundMessage(
                    recipients=[clean_sender_conn],
                    payload=_error_response(
                        ERR_PERMISSION,
                        "Khi đang làm bài (IN_PROGRESS), thí sinh không được nhắn riêng cho thí sinh khác (@MSSV). Hãy nhắn trực tiếp để gửi hỗ trợ tới Giám thị.",
                        ref_cmd="CHAT_PRIVATE",
                    ),
                )
            ]
    else:
        if not target_conns:
            return [
                OutboundMessage(
                    recipients=[clean_sender_conn],
                    payload=_error_response(
                        ERR_NOT_FOUND,
                        f"Không tìm thấy người nhận '{clean_target_user}' hoặc người nhận hiện không trực tuyến.",
                        ref_cmd="CHAT_PRIVATE",
                    ),
                )
            ]
        # Kể cả thí sinh ở WAIT/sau nộp bài cũng không được nhắn riêng cho bạn đang làm bài IN_PROGRESS.
        if not is_supervisor and any(
            (p := state.clients.get(cid)) is not None and p.is_in_progress_student()
            for cid in target_conns
        ):
            return [
                OutboundMessage(
                    recipients=[clean_sender_conn],
                    payload=_error_response(
                        ERR_PERMISSION,
                        f"Thí sinh '{clean_target_user}' hiện đang làm bài (IN_PROGRESS), không thể nhận tin nhắn riêng.",
                        ref_cmd="CHAT_PRIVATE",
                    ),
                )
            ]

    target_presence = state.clients.get(target_conns[0])
    target_name = target_presence.display_name if target_presence else clean_target_user
    extra: dict[str, Any] = {
        "scope": "PRIVATE",
        "session_id": sender.session_id or state.session_id,
        "sender_id": sender.user_id,
        "sender_name": sender.display_name,
        "sender_role": sender.role,
        "target_id": clean_target_user,
        "target_name": target_name,
        "text": clean_text,
    }
    if msg_id:
        extra["msg_id"] = str(msg_id)

    private_payload = _msg_payload("CHAT_PRIVATE", **extra)
    results: list[OutboundMessage] = [
        OutboundMessage(recipients=target_conns, payload=private_payload)
    ]
    if clean_sender_conn not in target_conns:
        results.append(
            OutboundMessage(
                recipients=[clean_sender_conn],
                payload={**private_payload, "delivered": True},
            )
        )
    return results