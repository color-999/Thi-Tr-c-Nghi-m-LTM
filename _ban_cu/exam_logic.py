"""Logic nghiệp vụ thi thuần (Sans-I/O) cho đề tài LTM17 (Nhóm 11).

Người thực hiện & Phân công đóng góp:
- [TV4 - Đinh Thị Mỹ Duyên - 3120224037]: Xáo trộn đề nhất quán theo random.Random(seed)
  (ẩn hoàn toàn đáp án đúng trước khi nộp bài) và xử lý gói SAVE kèm số thứ tự seq tăng dần
  chống ghi đè gói cũ đến trễ (E007), kiểm tra mã phiên (E002) và hạn giờ Server (E006).
- [TV5 - Phan Thanh Trúc - 3120224161]: (Sẽ ghép tiếp) Xử lý nộp bài SUBMIT, tự thu bài
  FORCE_SUBMIT, chấm điểm tự động (kể cả câu trọng số), xuất CSV và kênh chat phòng thi.

Lệnh kiểm thử nhanh logic TV4:
    python -c "import exam_logic; print('Exam Logic TV4 OK')"
"""

from __future__ import annotations

import copy
import random
from typing import Any, Callable

from config import ERR_EXAM_LOCKED, ERR_OUT_OF_SEQUENCE, ERR_STALE_SEQ
from protocol import build_error


# --- BẮT ĐẦU PHẦN CỦA TV4: ĐINH THỊ MỸ DUYÊN (3120224037) - Xáo đề seed & SAVE chống ghi đè ---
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
        content = q.get("q") or q.get("content") or q.get("text") or ""
        is_multi = bool(q.get("multi", False))

        # Xáo trộn phương án lựa chọn (hỗ trợ cả list ["A...", "B..."] và dict {"A": "..."})
        raw_opts = q.get("options") if q.get("options") is not None else q.get("opt")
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
                "options": shuffled_opts,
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