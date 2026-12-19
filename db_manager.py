# Mô tả: Lớp truy xuất SQLite an toàn luồng cho TV5 (F12: nộp/chấm điểm idempotent; F13: bảng điểm & thống kê câu hỏi)
#        + TV3 (Ngô Nguyên Ngọc - 3120224100): lớp ExamDatabase kế thừa TV5ExamDatabase, bổ sung tạo schema,
#          băm/kiểm tra mật khẩu ca PBKDF2-HMAC, lượt thi (attempt) + seed, gia hạn giờ, lưu đáp án và dữ liệu MONITOR.
#        + TV2 (Lê Minh Quân): bổ sung get_questions_for_generation() để truy xuất câu hỏi phục vụ sinh đề;
#          add_questions_batch() để nhập nhiều câu hỏi trong một transaction, hỗ trợ rollback khi có lỗi.
# Lệnh chạy:
#   python tests/test_auto.py
#   py db_manager.py --db data\exam.db --session CA01
import datetime as dt
import json
import sqlite3
import threading
import time
from typing import Any

FINAL_ATTEMPT_STATUSES = frozenset({
    "SUBMITTED",
    "TIMEOUT",
    "KICKED",
    "FORCE_SUBMITTED",
})


class TV5ExamDatabase:
    """Lớp truy xuất SQLite an toàn luồng cho F12 (Nộp/Chấm điểm) và F13 (Thống kê/CSV)."""

    def __init__(self, db_path: str = "data/exam.db") -> None:
        self.db_path = str(db_path)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(self.db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            with self._conn:
                self._conn.execute("PRAGMA foreign_keys = ON;")
                self._ensure_f12_columns_locked()

    def _ensure_f12_columns_locked(self) -> None:
        cols = {
            row["name"]
            for row in self._conn.execute("PRAGMA table_info(attempts);").fetchall()
        }
        if not cols:
            return
        if "submit_reason" not in cols:
            self._conn.execute("ALTER TABLE attempts ADD COLUMN submit_reason TEXT;")
        if "submitted_at" not in cols:
            self._conn.execute("ALTER TABLE attempts ADD COLUMN submitted_at REAL;")

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _parse_json_list(raw_val: Any) -> list[str]:
        if raw_val is None:
            return []
        if isinstance(raw_val, list):
            return [str(x).strip() for x in raw_val if str(x).strip() != ""]
        if isinstance(raw_val, str):
            s = raw_val.strip()
            if not s:
                return []
            try:
                parsed = json.loads(s)
                if isinstance(parsed, list):
                    return [str(x).strip() for x in parsed if str(x).strip() != ""]
                return [str(parsed).strip()] if str(parsed).strip() else []
            except json.JSONDecodeError:
                return [s]
        return [str(raw_val).strip()]

    @staticmethod
    def _parse_weights(raw_weights: Any) -> dict[str, float]:
        if not raw_weights:
            return {}
        if isinstance(raw_weights, dict):
            return {str(k): float(v) for k, v in raw_weights.items()}
        if isinstance(raw_weights, str):
            parsed = json.loads(raw_weights.strip())
            if isinstance(parsed, dict):
                return {str(k): float(v) for k, v in parsed.items()}
        return {}

    @staticmethod
    def _format_timestamp(ts: Any) -> str:
        if ts is None:
            return ""
        try:
            val = float(ts)
            if val <= 0:
                return ""
            return dt.datetime.fromtimestamp(val).strftime("%Y-%m-%d %H:%M:%S")
        except (ValueError, TypeError, OSError):
            return str(ts)

    # --- F12: Nộp bài, Thu bài cưỡng chế & Chấm điểm ---
    def get_attempt_for_submission(self, attempt_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT
                    attempt_id,
                    mssv,
                    session_id,
                    status,
                    score,
                    submit_reason,
                    submitted_at,
                    start_time,
                    end_time,
                    COALESCE(extra_sec, 0) AS extra_sec
                FROM attempts
                WHERE attempt_id = ?;
                """,
                (attempt_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def get_attempt_questions_and_answers(
        self, attempt_id: str, session_id: str
    ) -> tuple[list[dict[str, Any]], dict[int, list[str]]]:
        with self._lock:
            q_cols = {
                r["name"]
                for r in self._conn.execute("PRAGMA table_info(questions);").fetchall()
            }
            weights_select = "weights_json" if "weights_json" in q_cols else "NULL AS weights_json"

            q_rows = self._conn.execute(
                f"""
                SELECT
                    qid,
                    q_type,
                    correct_json,
                    COALESCE(points, 1.0) AS points,
                    {weights_select}
                FROM questions
                WHERE session_id = ?
                ORDER BY qid ASC;
                """,
                (session_id,),
            ).fetchall()

            a_rows = self._conn.execute(
                """
                SELECT qid, selected_json
                FROM answers
                WHERE attempt_id = ?;
                """,
                (attempt_id,),
            ).fetchall()

        questions: list[dict[str, Any]] = []
        for r in q_rows:
            row_dict = dict(r)
            try:
                weights = self._parse_weights(row_dict.get("weights_json"))
            except (ValueError, TypeError, json.JSONDecodeError):
                weights = {}

            questions.append({
                "qid": int(row_dict["qid"]),
                "q_type": (row_dict.get("q_type") or "single").lower(),
                "correct": self._parse_json_list(row_dict.get("correct_json")),
                "points": float(
                    row_dict.get("points") if row_dict.get("points") is not None else 1.0
                ),
                "weights": weights,
            })

        saved_answers: dict[int, list[str]] = {
            int(r["qid"]): self._parse_json_list(r["selected_json"]) for r in a_rows
        }
        return questions, saved_answers

    def get_attempt_review_data(
        self, attempt_id: str, session_id: str
    ) -> list[dict[str, Any]]:
        """Lấy nội dung câu hỏi, lựa chọn, đáp án đúng và câu trả lời đã lưu.
        Chỉ server gọi hàm này sau khi xác nhận quyền review của ca thi.
        """
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT q.qid, q.q_type, q.content, q.options_json, q.correct_json,
                       COALESCE(q.points, 1.0) AS points, q.weights_json,
                       a.selected_json
                FROM questions q
                LEFT JOIN answers a
                  ON a.qid = q.qid AND a.attempt_id = ?
                WHERE q.session_id = ?
                ORDER BY q.qid ASC;
                """,
                (attempt_id, session_id),
            ).fetchall()

        result: list[dict[str, Any]] = []
        for row in rows:
            item = dict(row)
            try:
                weights = self._parse_weights(item.get("weights_json"))
            except (ValueError, TypeError, json.JSONDecodeError):
                weights = {}
            try:
                options = json.loads(item.get("options_json") or "{}")
                if not isinstance(options, (dict, list)):
                    options = {}
            except (TypeError, json.JSONDecodeError):
                options = {}
            result.append({
                "qid": int(item["qid"]),
                "q_type": str(item.get("q_type") or "single").lower(),
                "content": str(item.get("content") or ""),
                "options": options,
                "correct": self._parse_json_list(item.get("correct_json")),
                "points": float(item.get("points") or 0.0),
                "weights": weights or {},
                "selected": self._parse_json_list(item.get("selected_json")),
            })
        return result

    def finalize_attempt_idempotent(
        self,
        attempt_id: str,
        target_status: str,
        score: float,
        reason: str | None,
        now_ts: float | None = None,
    ) -> dict[str, Any]:
        ts = time.time() if now_ts is None else float(now_ts)
        with self._lock:
            with self._conn:
                row = self._conn.execute(
                    """
                    SELECT attempt_id, status, score, submit_reason, submitted_at
                    FROM attempts
                    WHERE attempt_id = ?;
                    """,
                    (attempt_id,),
                ).fetchone()

                if row is None:
                    return {"found": False, "already_finalized": False}

                current_status = str(row["status"] or "")
                if current_status in FINAL_ATTEMPT_STATUSES:
                    return {
                        "found": True,
                        "already_finalized": True,
                        "attempt_id": attempt_id,
                        "status": current_status,
                        "score": float(row["score"] if row["score"] is not None else 0.0),
                        "reason": row["submit_reason"],
                        "submitted_at": row["submitted_at"],
                    }

                rounded_score = round(float(score), 4)
                self._conn.execute(
                    """
                    UPDATE attempts
                    SET
                        status = ?,
                        score = ?,
                        submit_reason = ?,
                        submitted_at = ?
                    WHERE attempt_id = ?
                      AND status NOT IN ('SUBMITTED', 'TIMEOUT', 'KICKED', 'FORCE_SUBMITTED');
                    """,
                    (target_status, rounded_score, reason, ts, attempt_id),
                )

                updated = self._conn.execute(
                    """
                    SELECT attempt_id, status, score, submit_reason, submitted_at
                    FROM attempts
                    WHERE attempt_id = ?;
                    """,
                    (attempt_id,),
                ).fetchone()

                return {
                    "found": True,
                    "already_finalized": False,
                    "attempt_id": attempt_id,
                    "status": str(updated["status"]),
                    "score": float(updated["score"] if updated["score"] is not None else 0.0),
                    "reason": updated["submit_reason"],
                    "submitted_at": updated["submitted_at"],
                }

    # --- Quyền xem lại bài sau thi ---
    def set_session_review_enabled(self, session_id: str, enabled: bool) -> dict[str, Any] | None:
        """Bật/tắt quyền xem lại bài sau thi cho toàn bộ thí sinh của ca."""
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE exam_sessions SET review_enabled = ? WHERE session_id = ?;",
                    (1 if enabled else 0, session_id),
                )
                if cur.rowcount == 0:
                    return None
        return self.get_session_info(session_id)

    # --- F13: Thống kê bảng điểm & từng câu hỏi ---
    def get_session_info(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            cols = {
                r["name"]
                for r in self._conn.execute("PRAGMA table_info(exam_sessions);").fetchall()
            }
            sched_expr = "scheduled_start" if "scheduled_start" in cols else "NULL AS scheduled_start"
            lock_expr = "COALESCE(lock_ip, 0) AS lock_ip" if "lock_ip" in cols else "0 AS lock_ip"
            review_expr = "COALESCE(review_enabled, 0) AS review_enabled" if "review_enabled" in cols else "0 AS review_enabled"
            row = self._conn.execute(
                f"""
                SELECT session_id, title, duration_sec, start_time, status,
                       {sched_expr}, {lock_expr}, {review_expr}
                FROM exam_sessions
                WHERE session_id = ?;
                """,
                (session_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def get_session_scoreboard(self, session_id: str) -> list[dict[str, Any]]:
        with self._lock:
            attempt_cols = {
                r["name"]
                for r in self._conn.execute("PRAGMA table_info(attempts);").fetchall()
            }
            submitted_expr = (
                "COALESCE(a.submitted_at, a.end_time)"
                if "submitted_at" in attempt_cols
                else "a.end_time"
            )
            reason_expr = "a.submit_reason" if "submit_reason" in attempt_cols else "NULL"

            query = f"""
                SELECT
                    a.attempt_id,
                    a.mssv,
                    COALESCE(s.full_name, '') AS full_name,
                    COALESCE(s.class_name, '') AS class_name,
                    COALESCE(a.status, 'OFFLINE') AS status,
                    a.score,
                    {submitted_expr} AS completed_ts,
                    {reason_expr} AS submit_reason
                FROM attempts a
                LEFT JOIN students s ON s.mssv = a.mssv
                WHERE a.session_id = ?
                ORDER BY
                    CASE
                        WHEN UPPER(COALESCE(a.status, '')) IN ('SUBMITTED', 'TIMEOUT', 'KICKED', 'FORCE_SUBMITTED') THEN 0
                        ELSE 1
                    END ASC,
                    COALESCE(a.score, -1.0) DESC,
                    a.mssv ASC;
            """
            rows = self._conn.execute(query, (session_id,)).fetchall()

        scoreboard: list[dict[str, Any]] = []
        for idx, r in enumerate(rows, start=1):
            row_dict = dict(r)
            status = str(row_dict["status"]).upper()
            raw_score = row_dict["score"]
            score_val = round(float(raw_score), 4) if raw_score is not None else 0.0
            completed_ts = row_dict["completed_ts"]
            completed_str = (
                self._format_timestamp(completed_ts)
                if status in FINAL_ATTEMPT_STATUSES
                else ""
            )

            scoreboard.append({
                "stt": idx,
                "attempt_id": row_dict["attempt_id"],
                "mssv": row_dict["mssv"],
                "full_name": row_dict["full_name"],
                "class_name": row_dict["class_name"],
                "status": status,
                "score": score_val,
                "completed_ts": completed_ts if status in FINAL_ATTEMPT_STATUSES else None,
                "completed_at": completed_str,
                "submit_reason": row_dict["submit_reason"] or "",
            })

        return scoreboard

    def get_question_statistics(self, session_id: str) -> list[dict[str, Any]]:
        with self._lock:
            q_rows = self._conn.execute(
                """
                SELECT
                    qid,
                    chapter,
                    level,
                    q_type,
                    content,
                    correct_json,
                    COALESCE(points, 1.0) AS points
                FROM questions
                WHERE session_id = ?
                ORDER BY qid ASC;
                """,
                (session_id,),
            ).fetchall()

            attempt_rows = self._conn.execute(
                """
                SELECT attempt_id
                FROM attempts
                WHERE session_id = ?;
                """,
                (session_id,),
            ).fetchall()
            attempt_ids = [str(r["attempt_id"]) for r in attempt_rows]

            answers_by_qid: dict[int, dict[str, list[str]]] = {}
            if attempt_ids:
                placeholders = ",".join("?" for _ in attempt_ids)
                ans_rows = self._conn.execute(
                    f"""
                    SELECT attempt_id, qid, selected_json
                    FROM answers
                    WHERE attempt_id IN ({placeholders});
                    """,
                    attempt_ids,
                ).fetchall()
                for r in ans_rows:
                    qid = int(r["qid"])
                    att_id = str(r["attempt_id"])
                    answers_by_qid.setdefault(qid, {})[att_id] = self._parse_json_list(
                        r["selected_json"]
                    )

        total_attempts = len(attempt_ids)
        stats: list[dict[str, Any]] = []

        for r in q_rows:
            q = dict(r)
            qid = int(q["qid"])
            correct_set = set(self._parse_json_list(q["correct_json"]))
            q_answers = answers_by_qid.get(qid, {})

            correct_count = 0
            wrong_count = 0
            blank_count = 0

            for att_id in attempt_ids:
                selected_set = set(q_answers.get(att_id, []))
                if not selected_set:
                    blank_count += 1
                elif selected_set == correct_set and len(correct_set) > 0:
                    correct_count += 1
                else:
                    wrong_count += 1

            if total_attempts > 0:
                correct_rate = round(correct_count * 100.0 / total_attempts, 2)
                wrong_rate = round(wrong_count * 100.0 / total_attempts, 2)
                blank_rate = round(blank_count * 100.0 / total_attempts, 2)
            else:
                correct_rate = 0.0
                wrong_rate = 0.0
                blank_rate = 0.0

            stats.append({
                "qid": qid,
                "chapter": q.get("chapter") or "",
                "level": q.get("level") or "",
                "q_type": (q.get("q_type") or "single").lower(),
                "content": q.get("content") or "",
                "points": float(q["points"]),
                "total_attempts": total_attempts,
                "correct_count": correct_count,
                "wrong_count": wrong_count,
                "blank_count": blank_count,
                "correct_rate": correct_rate,
                "wrong_rate": wrong_rate,
                "blank_rate": blank_rate,
            })

        return stats



# ==============================================================================
# --- BẮT ĐẦU PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) - Xác thực PBKDF2, lượt thi, gia hạn & giám sát ---
# ==============================================================================
import hashlib
import hmac
import os
import random
from pathlib import Path

from config import DB_PATH, PBKDF2_ALGO, PBKDF2_ITERATIONS, PBKDF2_SALT_BYTES

ACTIVE_ATTEMPT_STATUS = "IN_PROGRESS"
SESSION_STATUSES = frozenset({"WAITING", "RUNNING", "CLOSED"})
BANK_SESSION_ID = "BANK"

# Schema chuẩn của Nhóm 11 (trùng với init_test_schema trong test_auto.py) + bảng supervisors/question_bank của TV3/TV2.
SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS students (
    mssv TEXT PRIMARY KEY,
    full_name TEXT NOT NULL,
    class_name TEXT
);

CREATE TABLE IF NOT EXISTS exam_sessions (
    session_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    pass_hash TEXT,
    pass_salt TEXT,
    duration_sec INTEGER NOT NULL,
    start_time REAL,
    scheduled_start REAL,
    lock_ip INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS question_bank (
    bid INTEGER PRIMARY KEY AUTOINCREMENT,
    chapter TEXT,
    level TEXT,
    q_type TEXT NOT NULL,
    content TEXT NOT NULL,
    options_json TEXT,
    correct_json TEXT NOT NULL,
    points REAL NOT NULL DEFAULT 1.0,
    weights_json TEXT,
    created_at REAL
);

CREATE TABLE IF NOT EXISTS questions (
    qid INTEGER PRIMARY KEY,
    session_id TEXT NOT NULL,
    chapter TEXT,
    level TEXT,
    q_type TEXT NOT NULL,
    content TEXT NOT NULL,
    options_json TEXT,
    correct_json TEXT NOT NULL,
    points REAL NOT NULL DEFAULT 1.0,
    weights_json TEXT,
    FOREIGN KEY (session_id) REFERENCES exam_sessions(session_id)
);

CREATE TABLE IF NOT EXISTS attempts (
    attempt_id TEXT PRIMARY KEY,
    mssv TEXT NOT NULL,
    session_id TEXT NOT NULL,
    shuffle_seed INTEGER,
    extra_sec INTEGER DEFAULT 0,
    start_time REAL,
    end_time REAL,
    status TEXT NOT NULL,
    score REAL,
    submit_reason TEXT,
    submitted_at REAL,
    last_ip TEXT,
    allow_ip_change INTEGER NOT NULL DEFAULT 0,
    FOREIGN KEY (mssv) REFERENCES students(mssv),
    FOREIGN KEY (session_id) REFERENCES exam_sessions(session_id)
);

CREATE TABLE IF NOT EXISTS answers (
    attempt_id TEXT NOT NULL,
    qid INTEGER NOT NULL,
    selected_json TEXT,
    seq INTEGER NOT NULL,
    updated_at REAL,
    review INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (attempt_id, qid),
    FOREIGN KEY (attempt_id) REFERENCES attempts(attempt_id),
    FOREIGN KEY (qid) REFERENCES questions(qid)
);

CREATE TABLE IF NOT EXISTS supervisors (
    username TEXT PRIMARY KEY,
    full_name TEXT,
    pass_hash TEXT NOT NULL,
    pass_salt TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_attempts_session ON attempts(session_id);
CREATE INDEX IF NOT EXISTS idx_questions_session ON questions(session_id);
"""


def hash_password(
    password: str,
    salt_hex: str | None = None,
    iterations: int = PBKDF2_ITERATIONS,
) -> tuple[str, str]:
    """Băm mật khẩu bằng PBKDF2-HMAC-SHA256 với salt ngẫu nhiên 16 byte.

    Trả về (pass_hash, pass_salt). pass_hash có dạng `pbkdf2_sha256$<số vòng>$<hex>`
    để có thể tăng số vòng lặp về sau mà không phá dữ liệu cũ.
    """
    if not isinstance(password, str) or password == "":
        raise ValueError("Mật khẩu không được để trống")
    salt = bytes.fromhex(salt_hex) if salt_hex else os.urandom(PBKDF2_SALT_BYTES)
    rounds = int(iterations)
    dk = hashlib.pbkdf2_hmac(PBKDF2_ALGO, password.encode("utf-8"), salt, rounds)
    return f"pbkdf2_{PBKDF2_ALGO}${rounds}${dk.hex()}", salt.hex()


def verify_password(password: Any, pass_hash: Any, pass_salt: Any) -> bool:
    """So khớp mật khẩu với hash PBKDF2 bằng hmac.compare_digest (chống tấn công đo thời gian)."""
    if not isinstance(password, str) or not password or not pass_hash or not pass_salt:
        return False
    try:
        algo_tag, rounds_txt, hex_dk = str(pass_hash).split("$", 2)
        algo = algo_tag[len("pbkdf2_"):] if algo_tag.startswith("pbkdf2_") else algo_tag
        rounds = int(rounds_txt)
        expected = bytes.fromhex(hex_dk)
        salt = bytes.fromhex(str(pass_salt))
        dk = hashlib.pbkdf2_hmac(algo, password.encode("utf-8"), salt, rounds)
    except (ValueError, TypeError):
        return False
    return hmac.compare_digest(dk, expected)


# Hash giả để vẫn tốn thời gian PBKDF2 khi tài khoản không tồn tại (không lộ thông tin qua thời gian phản hồi)
_DUMMY_HASH, _DUMMY_SALT = hash_password("ltm17-dummy-password")


def attempt_deadline(attempt: dict[str, Any]) -> float:
    """Hạn nộp chuẩn Server: het_gio = end_time (= bat_dau + thoi_luong) + extra_sec (cộng giờ)."""
    try:
        return float(attempt.get("end_time") or 0.0) + float(attempt.get("extra_sec") or 0.0)
    except (TypeError, ValueError):
        return 0.0


class ExamDatabase(TV5ExamDatabase):
    """Mở rộng TV5ExamDatabase với các chức năng của TV3: xác thực, lượt thi, gia hạn, giám sát."""

    def __init__(self, db_path: str | Path = DB_PATH) -> None:
        db_file = Path(db_path)
        if str(db_path) != ":memory:":
            db_file.parent.mkdir(parents=True, exist_ok=True)
        super().__init__(str(db_path))
        self.init_schema()

    # ---------------------------------------------------------------- schema
    def init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(SCHEMA_SQL)
            self._ensure_column_locked("exam_sessions", "pass_hash", "TEXT")
            self._ensure_column_locked("exam_sessions", "pass_salt", "TEXT")
            self._ensure_column_locked("exam_sessions", "scheduled_start", "REAL")
            self._ensure_column_locked("exam_sessions", "lock_ip", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column_locked("exam_sessions", "review_enabled", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column_locked("attempts", "shuffle_seed", "INTEGER")
            self._ensure_column_locked("attempts", "extra_sec", "INTEGER DEFAULT 0")
            self._ensure_column_locked("attempts", "last_ip", "TEXT")
            self._ensure_column_locked("attempts", "allow_ip_change", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_column_locked("answers", "review", "INTEGER NOT NULL DEFAULT 0")
            self._ensure_f12_columns_locked()
            try:
                # Mỗi thí sinh chỉ có 1 lượt thi trong 1 ca (chặn tạo trùng khi đăng nhập đồng thời)
                self._conn.execute(
                    "CREATE UNIQUE INDEX IF NOT EXISTS idx_attempts_mssv_session "
                    "ON attempts(mssv, session_id);"
                )
            except sqlite3.IntegrityError:
                pass
            self._conn.commit()

    def _ensure_column_locked(self, table: str, column: str, decl: str) -> None:
        cols = {r["name"] for r in self._conn.execute(f"PRAGMA table_info({table});").fetchall()}
        if cols and column not in cols:
            self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {column} {decl};")

    # -------------------------------------------------------------- ca thi
    def create_session(
        self,
        session_id: str,
        title: str,
        password: str,
        duration_sec: int,
        status: str = "WAITING",
        scheduled_start: float | None = None,
        lock_ip: bool = False,
        review_enabled: bool = False,
    ) -> None:
        """Tạo/cập nhật ca thi; mật khẩu ca chỉ lưu dạng hash PBKDF2 + salt."""
        clean_status = str(status).upper()
        if clean_status not in SESSION_STATUSES:
            raise ValueError(f"Trạng thái ca không hợp lệ: {status}")
        if int(duration_sec) <= 0:
            raise ValueError("Thời lượng ca thi phải > 0 giây")
        p_hash, p_salt = hash_password(password)
        start_ts = time.time() if clean_status == "RUNNING" else None
        sched_ts = float(scheduled_start) if scheduled_start is not None else None
        lock_flag = 1 if lock_ip else 0
        review_flag = 1 if review_enabled else 0
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO exam_sessions(
                        session_id, title, pass_hash, pass_salt, duration_sec,
                        start_time, scheduled_start, lock_ip, status, review_enabled
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(session_id) DO UPDATE SET
                        title = excluded.title,
                        pass_hash = excluded.pass_hash,
                        pass_salt = excluded.pass_salt,
                        duration_sec = excluded.duration_sec,
                        scheduled_start = excluded.scheduled_start,
                        lock_ip = excluded.lock_ip,
                        status = excluded.status,
                        review_enabled = excluded.review_enabled,
                        start_time = COALESCE(exam_sessions.start_time, excluded.start_time);
                    """,
                    (session_id, title, p_hash, p_salt, int(duration_sec), start_ts, sched_ts, lock_flag, clean_status, review_flag),
                )

    def set_session_lock_ip(self, session_id: str, lock_ip: bool) -> dict[str, Any] | None:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE exam_sessions SET lock_ip = ? WHERE session_id = ?;",
                    (1 if lock_ip else 0, session_id),
                )
                if cur.rowcount == 0:
                    return None
        return self.get_session_info(session_id)

    def set_session_password(self, session_id: str, password: str) -> bool:
        p_hash, p_salt = hash_password(password)
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE exam_sessions SET pass_hash = ?, pass_salt = ? WHERE session_id = ?;",
                    (p_hash, p_salt, session_id),
                )
                return cur.rowcount > 0

    def set_session_status(self, session_id: str, status: str) -> dict[str, Any] | None:
        clean_status = str(status).upper()
        if clean_status not in SESSION_STATUSES:
            raise ValueError(f"Trạng thái ca không hợp lệ: {status}")
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    UPDATE exam_sessions
                    SET status = ?,
                        start_time = CASE WHEN ? = 'RUNNING' AND start_time IS NULL THEN ? ELSE start_time END
                    WHERE session_id = ?;
                    """,
                    (clean_status, clean_status, time.time(), session_id),
                )
                if cur.rowcount == 0:
                    return None
        return self.get_session_info(session_id)

    def get_session_auth(self, session_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                """
                SELECT session_id, title, pass_hash, pass_salt, duration_sec,
                       start_time, scheduled_start, COALESCE(lock_ip, 0) AS lock_ip, status
                FROM exam_sessions WHERE session_id = ?;
                """,
                (session_id,),
            ).fetchone()
            return dict(row) if row is not None else None

    def verify_session_password(self, session_id: str, password: Any) -> tuple[bool, dict[str, Any] | None]:
        """Kiểm tra mật khẩu ca; luôn chạy PBKDF2 kể cả khi ca không tồn tại."""
        sess = self.get_session_auth(session_id)
        if sess is None:
            verify_password(str(password or "x"), _DUMMY_HASH, _DUMMY_SALT)
            return False, None
        return verify_password(password, sess.get("pass_hash"), sess.get("pass_salt")), sess

    def list_sessions(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT s.session_id, s.title, s.duration_sec, s.start_time,
                       s.scheduled_start, COALESCE(s.lock_ip, 0) AS lock_ip, s.status,
                       COALESCE(s.review_enabled, 0) AS review_enabled,
                       (SELECT COUNT(*) FROM questions q WHERE q.session_id = s.session_id) AS question_count,
                       (SELECT COUNT(*) FROM attempts a WHERE a.session_id = s.session_id) AS attempt_count
                FROM exam_sessions s
                ORDER BY s.session_id;
                """
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------ thí sinh / giám thị
    def upsert_student(self, mssv: str, full_name: str, class_name: str = "") -> None:
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO students(mssv, full_name, class_name) VALUES (?, ?, ?)
                    ON CONFLICT(mssv) DO UPDATE SET full_name = excluded.full_name, class_name = excluded.class_name;
                    """,
                    (mssv, full_name, class_name),
                )

    def import_students_rows(self, rows: list[tuple[str, str, str]]) -> int:
        clean_rows = [
            (str(m).strip(), str(n).strip() or str(m).strip(), str(c).strip())
            for m, n, c in rows
            if str(m).strip()
        ]
        if not clean_rows:
            return 0
        with self._lock:
            with self._conn:
                self._conn.executemany(
                    """
                    INSERT INTO students(mssv, full_name, class_name) VALUES (?, ?, ?)
                    ON CONFLICT(mssv) DO UPDATE SET full_name = excluded.full_name, class_name = excluded.class_name;
                    """,
                    clean_rows,
                )
        return len(clean_rows)

    def list_students(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT mssv, full_name, COALESCE(class_name, '') AS class_name FROM students ORDER BY mssv ASC;"
            ).fetchall()
            return [dict(r) for r in rows]

    def get_student(self, mssv: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT mssv, full_name, class_name FROM students WHERE mssv = ?;", (mssv,)
            ).fetchone()
            return dict(row) if row is not None else None

    def add_supervisor(self, username: str, password: str, full_name: str = "") -> None:
        p_hash, p_salt = hash_password(password)
        with self._lock:
            with self._conn:
                self._conn.execute(
                    """
                    INSERT INTO supervisors(username, full_name, pass_hash, pass_salt) VALUES (?, ?, ?, ?)
                    ON CONFLICT(username) DO UPDATE SET
                        full_name = excluded.full_name, pass_hash = excluded.pass_hash, pass_salt = excluded.pass_salt;
                    """,
                    (username, full_name or username, p_hash, p_salt),
                )

    def verify_supervisor(self, username: str, password: Any) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT username, full_name, pass_hash, pass_salt FROM supervisors WHERE username = ?;",
                (username,),
            ).fetchone()
        if row is None:
            verify_password(str(password or "x"), _DUMMY_HASH, _DUMMY_SALT)
            return None
        if not verify_password(password, row["pass_hash"], row["pass_salt"]):
            return None
        return {"username": row["username"], "full_name": row["full_name"] or row["username"]}

    # ------------------------------------------------------------- câu hỏi
    def add_question(
        self,
        session_id: str,
        content: str,
        options: dict[str, str],
        correct: list[str],
        q_type: str = "single",
        chapter: str = "",
        level: str = "",
        points: float = 1.0,
        weights: dict[str, float] | None = None,
    ) -> int:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    INSERT INTO questions(session_id, chapter, level, q_type, content, options_json,
                                          correct_json, points, weights_json)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                    """,
                    (
                        session_id,
                        chapter,
                        level,
                        q_type,
                        content,
                        json.dumps(options, ensure_ascii=False),
                        json.dumps(list(correct), ensure_ascii=False),
                        float(points),
                        json.dumps(weights, ensure_ascii=False) if weights else None,
                    ),
                )
                return int(cur.lastrowid)

    @staticmethod
    def _parse_options_value(raw_options: Any) -> dict[str, Any] | list[Any]:
        parsed = raw_options
        while isinstance(parsed, str):
            stripped = parsed.strip()
            if not stripped:
                return {}
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError:
                return {}
        if isinstance(parsed, (dict, list)):
            return parsed
        return {}

    @classmethod
    def _normalize_question_for_db(cls, question: dict[str, Any]) -> dict[str, Any]:
        opts = cls._parse_options_value(question.get("options"))
        raw_correct = question.get("correct") or []
        if isinstance(raw_correct, str):
            try:
                decoded = json.loads(raw_correct)
                correct = list(decoded) if isinstance(decoded, list) else [raw_correct]
            except json.JSONDecodeError:
                correct = [raw_correct] if raw_correct else []
        else:
            correct = [str(x) for x in raw_correct]

        weights = question.get("weights")
        if isinstance(weights, str):
            try:
                weights = json.loads(weights)
            except json.JSONDecodeError:
                weights = None

        q_type = str(question.get("q_type") or "").strip().lower()
        if q_type not in {"single", "multiple", "weighted"}:
            if weights:
                q_type = "weighted"
            elif len(correct) > 1:
                q_type = "multiple"
            else:
                q_type = "single"

        return {
            "chapter": str(question.get("chapter") or "").strip(),
            "level": str(question.get("level") or "").strip(),
            "q_type": q_type,
            "content": str(question.get("content") or question.get("q") or "").strip(),
            "options": opts,
            "correct": correct,
            "points": float(question.get("points") or 1.0),
            "weights": weights if isinstance(weights, dict) and weights else None,
        }

    def _insert_questions_locked(
        self,
        session_id: str,
        questions: list[dict[str, Any]],
    ) -> list[int]:
        """Chèn danh sách câu hỏi vào bảng questions của một ca thi trong transaction."""
        inserted_ids: list[int] = []
        for question in questions:
            norm = self._normalize_question_for_db(question)
            weights = norm["weights"]
            cur = self._conn.execute(
                """
                INSERT INTO questions(
                    session_id, chapter, level, q_type, content,
                    options_json, correct_json, points, weights_json
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                (
                    session_id,
                    norm["chapter"],
                    norm["level"],
                    norm["q_type"],
                    norm["content"],
                    json.dumps(norm["options"], ensure_ascii=False),
                    json.dumps(norm["correct"], ensure_ascii=False),
                    norm["points"],
                    json.dumps(weights, ensure_ascii=False) if weights else None,
                ),
            )
            inserted_ids.append(int(cur.lastrowid))
        return inserted_ids

    def add_bank_questions(self, questions: list[dict[str, Any]]) -> list[int]:
        """Lưu danh sách câu hỏi nguồn vào bảng question_bank (tách biệt với ca thi)."""
        now_ts = time.time()
        inserted_ids: list[int] = []
        with self._lock:
            with self._conn:
                for question in questions:
                    norm = self._normalize_question_for_db(question)
                    weights = norm["weights"]
                    cur = self._conn.execute(
                        """
                        INSERT INTO question_bank(
                            chapter, level, q_type, content,
                            options_json, correct_json, points, weights_json, created_at
                        )
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """,
                        (
                            norm["chapter"],
                            norm["level"],
                            norm["q_type"],
                            norm["content"],
                            json.dumps(norm["options"], ensure_ascii=False),
                            json.dumps(norm["correct"], ensure_ascii=False),
                            norm["points"],
                            json.dumps(weights, ensure_ascii=False) if weights else None,
                            now_ts,
                        ),
                    )
                    inserted_ids.append(int(cur.lastrowid))
        return inserted_ids

    def clear_question_bank(self) -> int:
        with self._lock:
            with self._conn:
                cur = self._conn.execute("DELETE FROM question_bank;")
                return int(cur.rowcount)

    def count_bank_questions(self) -> int:
        with self._lock:
            row = self._conn.execute("SELECT COUNT(*) AS n FROM question_bank;").fetchone()
            return int(row["n"])

    def get_bank_chapter_level_counts(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT COALESCE(chapter, '') AS chapter,
                       COALESCE(level, '') AS level,
                       COUNT(*) AS count
                FROM question_bank
                GROUP BY COALESCE(chapter, ''), COALESCE(level, '')
                ORDER BY chapter ASC, level ASC;
                """
            ).fetchall()
        return [dict(r) for r in rows]

    def add_questions_batch(
        self,
        session_id: str,
        questions: list[dict[str, Any]],
    ) -> list[int]:
        """Thêm nhiều câu hỏi trong một transaction (nếu session_id=='BANK' thì lưu vào question_bank)."""
        if str(session_id or "").strip().upper() == BANK_SESSION_ID:
            return self.add_bank_questions(questions)
        with self._lock:
            with self._conn:
                return self._insert_questions_locked(session_id, questions)

    def count_attempts(self, session_id: str) -> int:
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM attempts WHERE session_id = ?;", (session_id,)
            ).fetchone()
            return int(row["n"])

    def replace_session_questions(
        self,
        session_id: str,
        questions: list[dict[str, Any]],
    ) -> list[int]:
        """Thay thế bộ câu hỏi của ca (chỉ cho phép khi ca chưa có thí sinh vào thi)."""
        with self._lock:
            with self._conn:
                cnt_row = self._conn.execute(
                    "SELECT COUNT(*) AS n FROM attempts WHERE session_id = ?;", (session_id,)
                ).fetchone()
                if int(cnt_row["n"]) > 0:
                    raise ValueError(f"Ca '{session_id}' đã có lượt thi, không thể thay thế câu hỏi.")
                self._conn.execute("DELETE FROM questions WHERE session_id = ?;", (session_id,))
                return self._insert_questions_locked(session_id, questions)

    def get_chapter_level_counts(self, session_id: str) -> list[dict[str, Any]]:
        """Thống kê số câu hỏi hiện có theo (chapter, level) để phục vụ sinh đề theo ma trận."""
        if str(session_id or "").strip().upper() == BANK_SESSION_ID:
            return self.get_bank_chapter_level_counts()
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT COALESCE(chapter, '') AS chapter,
                       COALESCE(level, '') AS level,
                       COUNT(*) AS count
                FROM questions
                WHERE session_id = ?
                GROUP BY COALESCE(chapter, ''), COALESCE(level, '')
                ORDER BY chapter ASC, level ASC;
                """,
                (session_id,),
            ).fetchall()
        return [dict(r) for r in rows]
            

    def get_questions_for_generation(self, session_id: str) -> list[dict[str, Any]]:
        """
        Lấy ngân hàng câu hỏi đầy đủ ở phía máy chủ
        để TV2 sinh đề theo ma trận (hỗ trợ nguồn 'BANK' hoặc ca thi nguồn).
        """
        src = str(session_id or "").strip()
        with self._lock:
            if src.upper() == BANK_SESSION_ID:
                rows = self._conn.execute(
                    """
                    SELECT bid AS qid, chapter, level, q_type, content,
                           options_json, correct_json, points, weights_json
                    FROM question_bank
                    ORDER BY bid ASC;
                    """
                ).fetchall()
            else:
                rows = self._conn.execute(
                    """
                    SELECT qid, chapter, level, q_type, content,
                           options_json, correct_json, points, weights_json
                    FROM questions
                    WHERE session_id = ?
                    ORDER BY qid ASC;
                    """,
                    (src,),
                ).fetchall()

        result = []

        for row in rows:
            try:
                options = self._parse_options_value(row["options_json"])
                correct = json.loads(row["correct_json"]) if row["correct_json"] else []
                weights = json.loads(row["weights_json"]) if row["weights_json"] else None
            except (json.JSONDecodeError, TypeError):
                continue

            result.append({
                "qid": int(row["qid"]),
                "chapter": row["chapter"] or "",
                "level": row["level"] or "",
                "q_type": row["q_type"] or "single",
                "content": row["content"],
                "options": options,
                "correct": correct,
                "points": float(row["points"] or 1.0),
                "weights": weights,
            })

        return result

    def count_questions(self, session_id: str) -> int:
        if str(session_id or "").strip().upper() == BANK_SESSION_ID:
            return self.count_bank_questions()
        with self._lock:
            row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM questions WHERE session_id = ?;", (session_id,)
            ).fetchone()
            return int(row["n"])

    def get_session_questions_public(self, session_id: str) -> list[dict[str, Any]]:
        """Lấy đề của ca để gửi thí sinh: TUYỆT ĐỐI không kèm correct_json / weights_json."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT qid, q_type, content, options_json
                FROM questions WHERE session_id = ? ORDER BY qid ASC;
                """,
                (session_id,),
            ).fetchall()
        result: list[dict[str, Any]] = []
        for r in rows:
            opts = self._parse_options_value(r["options_json"])
            q_type = str(r["q_type"] or "single").strip().lower()
            content_str = str(r["content"] or "")
            qid_int = int(r["qid"])
            result.append({
                "qid": qid_int,
                "id": qid_int,
                "q": content_str,
                "content": content_str,
                "options": opts,
                "q_type": q_type,
                "multi": q_type in {"multiple", "multi", "checkbox", "weighted"},
            })
        return result

    # ------------------------------------------------------------- lượt thi
    def get_or_create_attempt(
        self,
        mssv: str,
        session_id: str,
        duration_sec: int,
        now_ts: float | None = None,
    ) -> tuple[dict[str, Any], bool]:
        """Lấy lượt thi hiện có hoặc tạo mới (bat_dau = now, het_gio = now + thoi_luong, seed ngẫu nhiên)."""
        ts = time.time() if now_ts is None else float(now_ts)
        attempt_id = f"ATT-{session_id}-{mssv}"
        seed = random.SystemRandom().randint(100_000, 2**31 - 1)
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    INSERT OR IGNORE INTO attempts(attempt_id, mssv, session_id, shuffle_seed, extra_sec,
                                                   start_time, end_time, status)
                    VALUES (?, ?, ?, ?, 0, ?, ?, ?);
                    """,
                    (attempt_id, mssv, session_id, seed, ts, ts + int(duration_sec), ACTIVE_ATTEMPT_STATUS),
                )
                created = cur.rowcount > 0
                row = self._conn.execute(
                    "SELECT * FROM attempts WHERE mssv = ? AND session_id = ?;", (mssv, session_id)
                ).fetchone()
        return dict(row), created

    def get_attempt(self, attempt_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT * FROM attempts WHERE attempt_id = ?;", (attempt_id,)).fetchone()
            return dict(row) if row is not None else None

    def find_attempt(self, session_id: str, mssv: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM attempts WHERE session_id = ? AND mssv = ?;", (session_id, mssv)
            ).fetchone()
            return dict(row) if row is not None else None

    def list_active_attempts(self, session_id: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if session_id is None:
                rows = self._conn.execute(
                    "SELECT * FROM attempts WHERE status = ?;", (ACTIVE_ATTEMPT_STATUS,)
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM attempts WHERE status = ? AND session_id = ?;",
                    (ACTIVE_ATTEMPT_STATUS, session_id),
                ).fetchall()
            return [dict(r) for r in rows]

    def add_extra_time(self, attempt_id: str, seconds: int) -> dict[str, Any] | None:
        """Cộng giờ cho lượt thi đang làm; trả về bản ghi mới hoặc None nếu đã nộp/không tồn tại."""
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    UPDATE attempts SET extra_sec = COALESCE(extra_sec, 0) + ?
                    WHERE attempt_id = ? AND status = ?;
                    """,
                    (int(seconds), attempt_id, ACTIVE_ATTEMPT_STATUS),
                )
                if cur.rowcount == 0:
                    return None
                row = self._conn.execute("SELECT * FROM attempts WHERE attempt_id = ?;", (attempt_id,)).fetchone()
                return dict(row)

    def update_attempt_ip(self, attempt_id: str, ip: str, clear_switch_flag: bool = False) -> None:
        with self._lock:
            with self._conn:
                if clear_switch_flag:
                    self._conn.execute(
                        "UPDATE attempts SET last_ip = ?, allow_ip_change = 0 WHERE attempt_id = ?;",
                        (str(ip), attempt_id),
                    )
                else:
                    self._conn.execute(
                        "UPDATE attempts SET last_ip = ? WHERE attempt_id = ?;",
                        (str(ip), attempt_id),
                    )

    def set_attempt_allow_ip_change(self, attempt_id: str, allowed: bool = True) -> dict[str, Any] | None:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE attempts SET allow_ip_change = ? WHERE attempt_id = ? AND status = ?;",
                    (1 if allowed else 0, attempt_id, ACTIVE_ATTEMPT_STATUS),
                )
                if cur.rowcount == 0:
                    return None
                row = self._conn.execute("SELECT * FROM attempts WHERE attempt_id = ?;", (attempt_id,)).fetchone()
                return dict(row)

    def allow_session_ip_change(self, session_id: str) -> int:
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    "UPDATE attempts SET allow_ip_change = 1 WHERE session_id = ? AND status = ?;",
                    (session_id, ACTIVE_ATTEMPT_STATUS),
                )
                return int(cur.rowcount)

    # ------------------------------------------------------------- đáp án
    def save_answer(
        self,
        attempt_id: str,
        qid: Any,
        selected: list[str],
        review: bool,
        seq: int,
        ts: float,
    ) -> bool:
        """Ghi & COMMIT đáp án; chỉ ghi đè khi seq mới lớn hơn seq đã lưu (an toàn khi gói đến trễ)."""
        with self._lock:
            with self._conn:
                cur = self._conn.execute(
                    """
                    INSERT INTO answers(attempt_id, qid, selected_json, seq, updated_at, review)
                    VALUES (?, ?, ?, ?, ?, ?)
                    ON CONFLICT(attempt_id, qid) DO UPDATE SET
                        selected_json = excluded.selected_json,
                        seq = excluded.seq,
                        updated_at = excluded.updated_at,
                        review = excluded.review
                    WHERE excluded.seq > answers.seq;
                    """,
                    (
                        attempt_id,
                        int(qid),
                        json.dumps(list(selected), ensure_ascii=False),
                        int(seq),
                        float(ts),
                        1 if review else 0,
                    ),
                )
                return cur.rowcount > 0

    def get_saved_answers(self, attempt_id: str) -> tuple[dict[str, list[str]], dict[str, int], list[str]]:
        """Khôi phục đáp án đã lưu, seq từng câu và danh sách câu đánh dấu xem lại (dùng khi nối lại)."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT qid, selected_json, seq, COALESCE(review, 0) AS review FROM answers WHERE attempt_id = ?;",
                (attempt_id,),
            ).fetchall()
        saved: dict[str, list[str]] = {}
        seqs: dict[str, int] = {}
        review: list[str] = []
        for r in rows:
            key = str(r["qid"])
            saved[key] = self._parse_json_list(r["selected_json"])
            seqs[key] = int(r["seq"])
            if int(r["review"]):
                review.append(key)
        return saved, seqs, review

    # ------------------------------------------------------------- giám sát
    def get_monitor_rows(self, session_id: str) -> list[dict[str, Any]]:
        with self._lock:
            total_row = self._conn.execute(
                "SELECT COUNT(*) AS n FROM questions WHERE session_id = ?;", (session_id,)
            ).fetchone()
            rows = self._conn.execute(
                """
                SELECT a.attempt_id, a.mssv, COALESCE(s.full_name, '') AS full_name,
                       COALESCE(s.class_name, '') AS class_name, a.status, a.start_time, a.end_time,
                       COALESCE(a.extra_sec, 0) AS extra_sec, a.score, a.submit_reason, a.submitted_at,
                       (SELECT COUNT(*) FROM answers x
                         WHERE x.attempt_id = a.attempt_id
                           AND x.selected_json IS NOT NULL
                           AND x.selected_json NOT IN ('', '[]')) AS answered
                FROM attempts a
                LEFT JOIN students s ON s.mssv = a.mssv
                WHERE a.session_id = ?
                ORDER BY a.mssv ASC;
                """,
                (session_id,),
            ).fetchall()
        total = int(total_row["n"])
        result = []
        for r in rows:
            item = dict(r)
            item["total"] = total
            result.append(item)
        return result

    # ------------------------------------------------------------- dữ liệu demo
    def seed_demo_data(self, supervisor_user: str, supervisor_pass: str) -> None:
        """Tạo dữ liệu demo: 2 ca thi, tài khoản giám thị, 5 thành viên + SV001..SV100, bộ câu hỏi mẫu."""
        if self.get_session_auth("CA01") is None:
            self.create_session("CA01", "Kiểm tra Lập trình mạng - Ca 1", "123456", 1800, "RUNNING")
        if self.get_session_auth("CA02") is None:
            self.create_session("CA02", "Ca demo hết giờ nhanh (2 phút)", "123456", 120, "RUNNING")
        self.add_supervisor(supervisor_user, supervisor_pass, "Giám thị demo")

        members = [
            ("3120224037", "Đinh Thị Mỹ Duyên", "24CNTT1"),
            ("3120224116", "Lê Minh Quân", "24CNTT2"),
            ("3120224100", "Ngô Nguyên Ngọc", "24CNTT1"),
            ("3120224161", "Phan Thanh Trúc", "24CNTT1"),
            ("3120224177", "Hồ Dương Thanh Việt", "24CNTT2"),
        ]
        for mssv, name, cls in members:
            self.upsert_student(mssv, name, cls)
        with self._lock:
            with self._conn:
                self._conn.executemany(
                    "INSERT OR IGNORE INTO students(mssv, full_name, class_name) VALUES (?, ?, ?);",
                    [(f"SV{i:03d}", f"Thí sinh {i:03d}", "LOAD") for i in range(1, 101)],
                )

        if self.count_questions("CA01") == 0:
            bank = [
                ("Cổng TCP mặc định của Server nhóm 11 là?", {"A": "8011", "B": "9011", "C": "8080", "D": "443"}, ["B"], "single"),
                ("UDP Broadcast dùng để làm gì trong hệ thống?", {"A": "Dò tìm Server trong LAN", "B": "Gửi đáp án", "C": "Chấm điểm", "D": "Mã hóa mật khẩu"}, ["A"], "single"),
                ("Chọn các giao thức tầng giao vận:", {"A": "TCP", "B": "UDP", "C": "IP", "D": "HTTP"}, ["A", "B"], "multiple"),
                ("Mỗi thông điệp JSON Lines kết thúc bằng ký tự?", {"A": "\\0", "B": "\\t", "C": "\\n", "D": ";"}, ["C"], "single"),
                ("PBKDF2-HMAC được dùng để?", {"A": "Nén dữ liệu", "B": "Băm mật khẩu có salt", "C": "Chia gói tin", "D": "Đồng bộ đồng hồ"}, ["B"], "single"),
                ("Hàm nào chặn cho tới khi gửi hết dữ liệu TCP?", {"A": "send()", "B": "sendall()", "C": "recv()", "D": "sendto()"}, ["B"], "single"),
                ("Những trường hợp nào Server tự thu bài?", {"A": "Hết giờ (TIMEOUT)", "B": "Giám thị KICK", "C": "Thí sinh đổi đáp án", "D": "Gửi PING"}, ["A", "B"], "multiple"),
                ("Kích thước datagram tối đa nhóm chọn để tránh phân mảnh?", {"A": "512 byte", "B": "1200 byte", "C": "64 KB", "D": "9000 byte"}, ["B"], "single"),
            ]
            for idx, (content, opts, correct, q_type) in enumerate(bank, start=1):
                self.add_question("CA01", content, opts, correct, q_type, f"Chương {1 + idx % 5}", "Dễ", 1.25)
        if self.count_questions("CA02") == 0:
            self.add_question("CA02", "1 + 1 = ?", {"A": "1", "B": "2", "C": "3", "D": "4"}, ["B"])
            self.add_question("CA02", "Giao thức nào hướng kết nối?", {"A": "UDP", "B": "TCP"}, ["B"])
            self.add_question("CA02", "Cổng UDP DISCOVER của nhóm 11?", {"A": "8011", "B": "9011"}, ["A"])
# --- KẾT THÚC PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) ---
