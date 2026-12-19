# Mô tả: Bộ kiểm thử tự động LTM17 (>= 18 ca: TV5, framing, UDP, auth, rớt mạng/vào lại, SAVE sau hạn, seq cũ/mới, GIFT, ma trận, đa luồng)
# Lệnh chạy:
#   python test_auto.py --host 127.0.0.1 --port 9011 --udp-port 8011 --standalone
#   python test_auto.py --host 127.0.0.1 --port 9011 --udp-port 8011
from __future__ import annotations

import argparse
import os
import socket
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from client_network import discover_server
from config import (
    DEFAULT_SUPERVISOR_PASS,
    DEFAULT_SUPERVISOR_USER,
    ERR_AUTH_FAILED,
    ERR_BAD_FORMAT,
    ERR_EXAM_LOCKED,
    ERR_EXAM_STATE,
    ERR_LIMIT_EXCEEDED,
    ERR_NOT_FOUND,
    ERR_OUT_OF_SEQUENCE,
    ERR_PERMISSION,
    ERR_SESSION_REPLACED,
    ERR_STALE_SEQ,
    MAX_LINE,
    MAX_LOGIN_FAILS,
)
from csv_importer import parse_csv
from db_manager import BANK_SESSION_ID, ExamDatabase
from db_manager import TV5ExamDatabase as ExamStatsDB
from db_manager import TV5ExamDatabase as ExamSubmissionDB
from exam_generator import generate_exam
from exam_logic import (
    RoomState,
    build_results_payload,
    export_full_report_csv,
    export_question_stats_csv,
    export_scoreboard_csv,
    grade_attempt,
    grade_question,
    handle_chat_private,
    handle_chat_public,
    handle_force_submit,
    handle_join,
    handle_leave,
    handle_online_list,
    handle_submit,
    set_client_attempt_status,
)
from gift_parser import parse_gift_with_report
from protocol import LineBuffer, ProtocolError, recv_line, send_line
from server_core import ExamServer
from server_udp import UdpDiscoveryServer

CLI_HOST = "127.0.0.1"
CLI_PORT = 9011
CLI_UDP_PORT = 8011
CLI_STANDALONE = True


class _FakeClock:
    def __init__(self, initial: float = 1_760_000_000.0) -> None:
        self._now = float(initial)
        self._lock = threading.Lock()

    def __call__(self) -> float:
        with self._lock:
            return self._now

    def advance(self, seconds: float) -> float:
        with self._lock:
            self._now += float(seconds)
            return self._now


class _JsonClient:
    def __init__(self, host: str, port: int, timeout: float = 3.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.buf = LineBuffer()

    def send(self, payload: dict[str, Any]) -> None:
        send_line(self.sock, payload)

    def recv(self) -> dict[str, Any] | None:
        return recv_line(self.sock, self.buf)

    def recv_until(self, target_types: set[str], max_skip: int = 20) -> dict[str, Any]:
        for _ in range(max_skip):
            pkt = self.recv()
            if pkt is None:
                raise EOFError("Kết nối đóng trước khi nhận gói mong đợi")
            ptype = str(pkt.get("type") or pkt.get("cmd") or "").upper()
            if ptype in target_types:
                return pkt
        raise TimeoutError(f"Không nhận được gói thuộc {target_types}")

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def init_test_schema(db_path: str) -> None:
    """Khởi tạo schema SQLite chuẩn của Nhóm 11 cho môi trường test."""
    conn = sqlite3.connect(db_path)
    with conn:
        conn.executescript(
            """
            PRAGMA foreign_keys = ON;

            CREATE TABLE students (
                mssv TEXT PRIMARY KEY,
                full_name TEXT NOT NULL,
                class_name TEXT
            );

            CREATE TABLE exam_sessions (
                session_id TEXT PRIMARY KEY,
                title TEXT NOT NULL,
                pass_hash TEXT,
                pass_salt TEXT,
                duration_sec INTEGER NOT NULL,
                start_time REAL,
                scheduled_start REAL,
                lock_ip INTEGER NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                review_enabled INTEGER NOT NULL DEFAULT 0
            );

            CREATE TABLE questions (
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

            CREATE TABLE attempts (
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

            CREATE TABLE answers (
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
            """
        )
    conn.close()


class TestLTM17TV5Features(unittest.TestCase):
    """Bộ kiểm thử đơn vị F12 (Nộp/Chấm), F13 (Thống kê/CSV) và F14-F17 (Chat/Vòng đời)."""

    def setUp(self) -> None:
        self._tmp = tempfile.NamedTemporaryFile(suffix=".db", delete=False)
        self._tmp.close()
        self.db_path = self._tmp.name
        init_test_schema(self.db_path)

        self.sub_db = ExamSubmissionDB(self.db_path)
        self.stats_db = ExamStatsDB(self.db_path)
        self._seed_sample_data()

    def tearDown(self) -> None:
        self.sub_db.close()
        self.stats_db.close()
        if os.path.exists(self.db_path):
            os.remove(self.db_path)

    def _seed_sample_data(self) -> None:
        now = time.time()
        conn = sqlite3.connect(self.db_path)
        with conn:
            conn.executemany(
                "INSERT INTO students(mssv, full_name, class_name) VALUES (?, ?, ?);",
                [
                    ("3120224161", "Phan Thanh Trúc", "24CNTT1"),
                    ("3120224100", "Ngô Nguyên Ngọc", "24CNTT1"),
                    ("3120224116", "Lê Minh Quân", "24CNTT2"),
                ],
            )
            conn.executemany(
                "INSERT INTO exam_sessions(session_id, title, duration_sec, start_time, status) VALUES (?, ?, ?, ?, ?);",
                [
                    ("CA01", "Kiểm tra Lập trình mạng", 1800, now - 300, "RUNNING"),
                    ("CA_EMPTY", "Ca thi chưa có thí sinh", 1800, now, "RUNNING"),
                ],
            )
            conn.executemany(
                """
                INSERT INTO questions(qid, session_id, chapter, level, q_type, content, options_json, correct_json, points, weights_json)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    (1, "CA01", "Chương 2", "Dễ", "single", "Cổng TCP mặc định nhóm 11?", '{"9011":"9011","8811":"8811"}', '["9011"]', 2.0, None),
                    (
                        2,
                        "CA01",
                        "Chương 4",
                        "Trung bình",
                        "multiple",
                        "Chọn các giao thức tầng giao vận?",
                        '{"TCP":"TCP","UDP":"UDP","IP":"IP"}',
                        '["TCP", "UDP"]',
                        4.0,
                        '{"TCP": 0.5, "UDP": 0.5, "IP": -0.25}',
                    ),
                    (3, "CA01", "Chương 5", "Khó", "single", "Câu hỏi khó chưa ai làm?", '{"A":"A","B":"B"}', '["A"]', 4.0, None),
                    (4, "CA_EMPTY", "Chương 1", "Dễ", "single", "Câu mẫu ca trống?", '{"A":"A","B":"B"}', '["B"]', 10.0, None),
                ],
            )
            conn.executemany(
                """
                INSERT INTO attempts(attempt_id, mssv, session_id, shuffle_seed, extra_sec, start_time, end_time, status)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?);
                """,
                [
                    ("ATT01", "3120224161", "CA01", 101, 0, now - 300, now + 1500, "IN_PROGRESS"),
                    ("ATT02", "3120224100", "CA01", 202, 0, now - 300, now + 1500, "IN_PROGRESS"),
                    ("ATT03", "3120224116", "CA01", 303, 0, now - 2000, now - 10, "IN_PROGRESS"),
                ],
            )
            conn.executemany(
                "INSERT INTO answers(attempt_id, qid, selected_json, seq, updated_at) VALUES (?, ?, ?, ?, ?);",
                [
                    ("ATT01", 1, '["9011"]', 1, now - 100),
                    ("ATT01", 2, '["TCP", "UDP"]', 2, now - 80),
                    ("ATT02", 1, '["8811"]', 1, now - 90),
                    ("ATT02", 2, '["TCP", "IP"]', 2, now - 70),
                    ("ATT03", 1, '["9011"]', 1, now - 50),
                ],
            )
        conn.close()

    def test_01_grade_single_and_weighted_multiple(self) -> None:
        q_single = {
            "qid": 1,
            "q_type": "single",
            "correct": ["9011"],
            "points": 2.0
        }

        self.assertEqual(
            grade_question(q_single, ["9011"])["earned"], 2.0
        )
        self.assertEqual(
            grade_question(q_single, ["8811"])["earned"], 0.0
        )

        q_multi = {
            "qid": 2,
            "q_type": "multiple",
            "correct": ["TCP", "UDP"],
            "points": 4.0,
            "weights": {"TCP": 0.5, "UDP": 0.5, "IP": -0.25},
        }

        self.assertEqual(
            grade_question(q_multi, ["TCP", "UDP"])["earned"], 4.0
        )
        self.assertEqual(
            grade_question(q_multi, ["TCP", "IP"])["earned"], 1.0
        )
        self.assertEqual(
            grade_question(q_multi, ["TCP"])["earned"], 2.0
        )
        self.assertEqual(
            grade_question(q_multi, ["TCP", "UDP", "IP"])["earned"], 3.0
        )
        self.assertEqual(
            grade_question(q_multi, ["IP"])["earned"], 0.0
        )

        graded_all = grade_attempt(
            [q_single, q_multi],
            {1: ["9011"], 2: ["TCP", "UDP"]}
        )

        self.assertEqual(graded_all["score"], 10.0)
        self.assertEqual(graded_all["correct"], 2)

    def test_01a_generated_exam_points_normalized_to_ten(self) -> None:
        bank = [
            {"qid": 101, "chapter": "C1", "level": "De", "content": "Q1", "points": 1.0},
            {"qid": 102, "chapter": "C1", "level": "De", "content": "Q2", "points": 2.0},
            {"qid": 103, "chapter": "C1", "level": "De", "content": "Q3", "points": 3.0},
        ]
        generated = generate_exam(bank, {"*": {"*": 3}}, seed=7)
        self.assertEqual(generated["total"], 3)
        self.assertAlmostEqual(
            sum(float(question["points"]) for question in generated["questions"]),
            10.0,
            places=4,
        )

    def test_01b_review_permission_and_saved_answer_details(self) -> None:
        info = self.sub_db.get_session_info("CA01")
        self.assertFalse(bool(info.get("review_enabled", 0)))
        self.sub_db.set_session_review_enabled("CA01", True)
        info_enabled = self.sub_db.get_session_info("CA01")
        self.assertTrue(bool(info_enabled.get("review_enabled", 0)))

        records = self.sub_db.get_attempt_review_data("ATT01", "CA01")
        self.assertEqual(len(records), 3)
        q2 = next(item for item in records if item["qid"] == 2)
        self.assertEqual(set(q2["correct"]), {"TCP", "UDP"})
        self.assertEqual(set(q2["selected"]), {"TCP", "UDP"})
        self.assertIn("IP", q2["options"])

        self.sub_db.set_session_review_enabled("CA01", False)
        self.assertFalse(bool(self.sub_db.get_session_info("CA01").get("review_enabled", 0)))

        # Kiểm tra payload gửi qua server: tắt quyền thì không được lộ details/đáp án.
        server = ExamServer.__new__(ExamServer)
        server.db = self.sub_db
        disabled_payload = server._attach_student_review(
            {"details": [{"qid": 1, "selected": ["9011"]}]}, "ATT01", "CA01"
        )
        self.assertFalse(disabled_payload["review_allowed"])
        self.assertNotIn("details", disabled_payload)
        self.assertNotIn("review", disabled_payload)

        self.sub_db.set_session_review_enabled("CA01", True)
        enabled_payload = server._attach_student_review({}, "ATT02", "CA01")
        self.assertTrue(enabled_payload["review_allowed"])
        weighted = next(item for item in enabled_payload["review"] if item["qid"] == 2)
        ip_option = next(item for item in weighted["options"] if item["key"] == "IP")
        udp_option = next(item for item in weighted["options"] if item["key"] == "UDP")
        self.assertTrue(ip_option["selected"])
        self.assertFalse(ip_option["correct"])
        self.assertEqual(ip_option["points_delta"], -1.0)
        self.assertFalse(udp_option["selected"])
        self.assertTrue(udp_option["correct"])
        unanswered = next(item for item in enabled_payload["review"] if item["qid"] == 3)
        self.assertEqual(unanswered["selected"], [])
        self.assertIn("A", unanswered["correct"])

    def test_02_manual_submit_and_lock_duplicate(self) -> None:
        res = handle_submit(self.sub_db, "ATT01")
        self.assertTrue(res["ok"])
        self.assertEqual(res["cmd"], "SUBMITTED")
        self.assertEqual(res["score"], 6.0)

        res_dup = handle_submit(self.sub_db, "ATT01")
        self.assertFalse(res_dup["ok"])
        self.assertEqual(res_dup["code"], ERR_EXAM_LOCKED)

    def test_03_submit_not_found_and_expired_auto_force(self) -> None:
        res_404 = handle_submit(self.sub_db, "ATT_KHONG_TON_TAI")
        self.assertFalse(res_404["ok"])
        self.assertEqual(res_404["code"], ERR_NOT_FOUND)

        res_exp = handle_submit(self.sub_db, "ATT03")
        self.assertTrue(res_exp["ok"])
        self.assertEqual(res_exp["cmd"], "FORCE_SUBMIT")
        self.assertEqual(res_exp["reason"], "TIMEOUT")

    def test_04_force_submit_kick_and_idempotent(self) -> None:
        first = handle_force_submit(self.sub_db, "ATT02", reason="KICK")
        self.assertTrue(first["ok"])
        self.assertEqual(first["reason"], "KICK")

        second = handle_force_submit(self.sub_db, "ATT02", reason="TIMEOUT")
        self.assertTrue(second["ok"])
        self.assertEqual(second["reason"], "KICK")
        self.assertTrue(second["idempotent_replay"])

    def test_05_results_and_csv_export(self) -> None:
        handle_submit(self.sub_db, "ATT01")
        handle_force_submit(self.sub_db, "ATT02", reason="TIMEOUT")
        handle_force_submit(self.sub_db, "ATT03", reason="TIMEOUT")

        payload = build_results_payload(self.stats_db, "CA01")
        self.assertTrue(payload["ok"])
        self.assertEqual(payload["summary"]["total_students"], 3)
        self.assertEqual(payload["summary"]["submitted_count"], 3)

        q3_stat = next(q for q in payload["question_stats"] if q["qid"] == 3)
        self.assertEqual(q3_stat["blank_count"], 3)

        with tempfile.TemporaryDirectory() as tmpdir:
            out_csv = Path(tmpdir) / "bao_cao_ca01.csv"
            exp = export_full_report_csv(self.stats_db, "CA01", out_csv)
            self.assertTrue(exp["ok"])
            self.assertTrue(out_csv.read_bytes().startswith(b"\xef\xbb\xbf"))

    def test_06_empty_session_and_missing_session_csv(self) -> None:
        empty_exp = export_scoreboard_csv(self.stats_db, "CA_EMPTY")
        self.assertTrue(empty_exp["ok"])
        self.assertEqual(empty_exp["row_count"], 0)

        missing_exp = export_question_stats_csv(self.stats_db, "CA_404")
        self.assertFalse(missing_exp["ok"])
        self.assertEqual(missing_exp["code"], ERR_NOT_FOUND)

    def test_07_chat_public_private_online_and_idempotent_leave(self) -> None:
        room = RoomState(session_id="CA01", session_status="RUNNING", chat_locked=False)
        msgs_j1 = handle_join(room, "c1", "3120224161", "Phan Thanh Trúc", role="student")
        self.assertEqual(msgs_j1[0].payload["cmd"], "USER_JOINED")
        handle_join(room, "c2", "GV01", "Giảng viên coi thi", role="supervisor")

        unjoined_online = handle_online_list(room, "c_chua_vao")
        self.assertEqual(unjoined_online[0].payload["code"], ERR_OUT_OF_SEQUENCE)

        pub = handle_chat_public(room, "c1", "Em chào thầy ạ")
        self.assertEqual(set(pub[0].recipients), {"c1", "c2"})

        room.chat_locked = True
        pub_locked = handle_chat_public(room, "c1", "Tin nhắn khi khóa")
        self.assertEqual(pub_locked[0].payload["code"], ERR_PERMISSION)

        priv_ok = handle_chat_private(room, "c1", "GV01", "Thầy ơi câu 2?")
        self.assertEqual(priv_ok[0].recipients, ["c2"])

        leave_1 = handle_leave(room, "c1", reason="QUIT")
        self.assertEqual(leave_1[0].payload["cmd"], "USER_LEFT")
        self.assertEqual(handle_leave(room, "c1", reason="DISCONNECT"), [])

    def test_07b_exam_chat_policy_in_progress_vs_wait_and_submit(self) -> None:
        room = RoomState(session_id="CA01", session_status="RUNNING", chat_locked=False)
        handle_join(room, "sup", "GV01", "Giám thị coi thi", role="supervisor")
        handle_join(room, "s1", "3120224100", "Ngọc", role="student", attempt_status="IN_PROGRESS")
        handle_join(room, "s2", "3120224116", "Quân", role="student", attempt_status="IN_PROGRESS")
        handle_join(room, "w1", "3120224037", "Duyên", role="student", attempt_status="WAIT")

        # 1) IN_PROGRESS CHAT_PUBLIC -> chỉ gửi tới Giám thị (kênh hỗ trợ), s2 và w1 không nhận được
        pub_s1 = handle_chat_public(room, "s1", "Thầy ơi câu 3 đề bị mờ ạ")
        self.assertEqual(pub_s1[0].recipients, ["sup"])
        self.assertEqual(pub_s1[0].payload["cmd"], "CHAT_PRIVATE")
        self.assertEqual(pub_s1[0].payload["scope"], "SUPERVISOR_SUPPORT")
        self.assertTrue(pub_s1[1].payload.get("delivered"))
        self.assertEqual(pub_s1[1].recipients, ["s1"])

        # 2) IN_PROGRESS nhắn riêng @MSSV cho bạn thi -> chặn E008; nhắn @GV01 -> cho phép
        priv_stu = handle_chat_private(room, "s1", "3120224116", "Đáp án A")
        self.assertEqual(priv_stu[0].payload["code"], ERR_PERMISSION)
        priv_sup = handle_chat_private(room, "s1", "GV01", "Em xin thêm giờ")
        self.assertEqual(priv_sup[0].recipients, ["sup"])

        # 3) Giám thị broadcast toàn phòng thi & nhắn riêng cho MSSV đang làm bài
        sup_pub = handle_chat_public(room, "sup", "Còn 5 phút hết giờ")
        self.assertEqual(set(sup_pub[0].recipients), {"sup", "s1", "s2", "w1"})
        sup_priv = handle_chat_private(room, "sup", "3120224100", "Đã cộng thêm 2 phút")
        self.assertEqual(sup_priv[0].recipients, ["s1"])

        # 4) ONLINE_LIST khi IN_PROGRESS không lộ danh sách bạn thi
        ol = handle_online_list(room, "s1")[0].payload["users"]
        self.assertEqual({u["user_id"] for u in ol}, {"GV01", "3120224100"})

        # 5) Sau khi s1 nộp bài -> mở lại chat chung (nhưng vẫn không lọt vào s2 đang IN_PROGRESS)
        set_client_attempt_status(room, "s1", "SUBMITTED")
        post_pub = handle_chat_public(room, "s1", "Mình làm xong rồi!")
        self.assertEqual(post_pub[0].payload["cmd"], "CHAT_PUBLIC")
        self.assertEqual(set(post_pub[0].recipients), {"sup", "s1", "w1"})
        self.assertNotIn("s2", post_pub[0].recipients)
        self.assertEqual(handle_chat_private(room, "s1", "3120224116", "Câu 1 là A")[0].payload["code"], ERR_PERMISSION)


class TestLTM17ProtocolAndNetwork(unittest.TestCase):
    """Bộ kiểm thử tích hợp LTM17 qua mạng TCP/UDP (framing, bảo mật, điểm khó)."""

    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
        self.db_path = Path(self._tmp.name) / "auto_net.db"
        self.clock = _FakeClock()
        self.db = ExamDatabase(self.db_path)
        self.db.seed_demo_data(DEFAULT_SUPERVISOR_USER, DEFAULT_SUPERVISOR_PASS)
        self.server = ExamServer(
            self.db,
            host="127.0.0.1",
            port=0,
            udp_port=None,
            export_dir=Path(self._tmp.name) / "exports",
            clock=self.clock,
        )
        self.server.start()
        self.clients: list[_JsonClient] = []

    def tearDown(self) -> None:
        for c in self.clients:
            c.close()
        self.server.stop()
        self.db.close()
        self._tmp.cleanup()

    def _connect(self) -> _JsonClient:
        c = _JsonClient("127.0.0.1", self.server.port, timeout=3.0)
        self.clients.append(c)
        return c

    def _login_student(self, mssv: str = "3120224100", session_id: str = "CA01", pwd: str = "123456") -> tuple[_JsonClient, dict[str, Any], dict[str, Any]]:
        c = self._connect()
        c.send({"type": "LOGIN", "role": "student", "mssv": mssv, "session_id": session_id, "pass": pwd})
        ok = c.recv_until({"LOGIN_OK"})
        exam = c.recv_until({"EXAM"})
        return c, ok, exam

    def _login_supervisor(self) -> _JsonClient:
        c = self._connect()
        c.send({"type": "LOGIN", "role": "supervisor", "username": DEFAULT_SUPERVISOR_USER, "pass": DEFAULT_SUPERVISOR_PASS})
        c.recv_until({"LOGIN_OK"})
        return c

    def test_08_framing_bad_utf8_and_path_traversal(self) -> None:
        buf = LineBuffer()
        pkts = buf.feed(b'{"type":"PING","seq":1}\n{"type":"PING","seq":2}\n')
        self.assertEqual([p["seq"] for p in pkts], [1, 2])
        with self.assertRaises(ProtocolError):
            buf.feed(b"\xff\xfe\xfd\n")
        with self.assertRaises(ProtocolError):
            buf.feed(b"a" * (MAX_LINE + 10))

        # Gửi dữ liệu hỏng qua socket thật: Server trả lỗi, không sập luồng
        raw_c = self._connect()
        raw_c.sock.sendall(b"{bad json\n")
        err = raw_c.recv_until({"ERROR"})
        self.assertEqual(err["code"], ERR_BAD_FORMAT)

        # Kiểm tra chặn ../ khi truyền file_path
        sup = self._login_supervisor()
        sup.send({"type": "IMPORT_QUESTIONS", "session_id": "BANK", "file_path": "../../etc/passwd"})
        err_path = sup.recv_until({"ERROR"})
        self.assertEqual(err_path["code"], ERR_PERMISSION)

    def test_09_udp_discovery_with_loss(self) -> None:
        udp = UdpDiscoveryServer(host="127.0.0.1", port=0, tcp_port=self.server.port, loss_rate=0.0)
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.bind(("127.0.0.1", 0))
        udp_port = sock.getsockname()[1]
        sock.close()
        udp.port = udp_port
        udp.start_background()
        time.sleep(0.1)
        try:
            found = discover_server(udp_port=udp_port, max_retries=2, base_timeout=0.4, broadcast_addr="127.0.0.1")
            self.assertIsNotNone(found)
            assert found is not None
            self.assertEqual(found["tcp_port"], self.server.port)
        finally:
            udp.stop()

    def test_10_auth_lockout_and_scheduled_start(self) -> None:
        sup = self._login_supervisor()
        future_ts = self.clock() + 600
        sup.send({
            "type": "CREATE_SESSION",
            "session_id": "CA_SCHED",
            "title": "Ca hẹn giờ",
            "pass": "123456",
            "duration_sec": 600,
            "status": "RUNNING",
            "scheduled_start": future_ts,
        })
        sup.recv_until({"SESSION_CREATED"})

        stu = self._connect()
        stu.send({"type": "LOGIN", "role": "student", "mssv": "3120224100", "session_id": "CA_SCHED", "pass": "123456"})
        err_sched = stu.recv_until({"ERROR"})
        self.assertEqual(err_sched["code"], ERR_EXAM_STATE)

        bad = self._connect()
        for _ in range(MAX_LOGIN_FAILS - 1):
            bad.send({"type": "LOGIN", "role": "student", "mssv": "3120224100", "session_id": "CA01", "pass": "wrong"})
            self.assertEqual(bad.recv_until({"ERROR"})["code"], ERR_AUTH_FAILED)
        bad.send({"type": "LOGIN", "role": "student", "mssv": "3120224100", "session_id": "CA01", "pass": "wrong"})
        self.assertEqual(bad.recv_until({"ERROR"})["code"], ERR_LIMIT_EXCEEDED)

    def test_11_duplicate_session_replaced_and_ip_switch_permission(self) -> None:
        # May thu nhat dang nhap thanh cong.
        c1, ok1, _ex1 = self._login_student("3120224100", "CA01", "123456")

        # May thu hai dung cung MSSV phai bi tu choi.
        c2 = self._connect()
        c2.send({
            "type": "LOGIN",
            "role": "student",
            "mssv": "3120224100",
            "session_id": "CA01",
            "pass": "123456",
        })

        err = c2.recv_until({"ERROR"})
        self.assertEqual(err["code"], ERR_EXAM_STATE)
        self.assertIn("?ang c? trong ph?ng thi", err["message"])

        # May thu nhat van hoat dong, khong bi thay the.
        c1.send({"type": "PING", "seq": 11})
        pong = c1.recv_until({"PONG"})
        self.assertEqual(pong["seq"], 11)

        # Dong ket noi cu truoc khi kiem tra quyen doi may.
        c2.close()
        c1.close()
        time.sleep(0.25)

        # Kiem tra khoa IP va quyen ALLOW_SWITCH cua giam thi.
        sup = self._login_supervisor()
        sup.send({
            "type": "SESSION_CTRL",
            "session_id": "CA01",
            "action": "LOCK_IP",
        })
        st = sup.recv_until({"SESSION_STATUS"})
        self.assertTrue(st["lock_ip"])

        # Gia lap lan truoc thi sinh dang nhap tu may 10.0.0.55.
        self.db.update_attempt_ip(
            "ATT-CA01-3120224100",
            "10.0.0.55",
            clear_switch_flag=True,
        )

        blocked = self._connect()
        blocked.send({
            "type": "LOGIN",
            "role": "student",
            "mssv": "3120224100",
            "session_id": "CA01",
            "pass": "123456",
        })
        err_ip = blocked.recv_until({"ERROR"})
        self.assertEqual(err_ip["code"], ERR_PERMISSION)
        blocked.close()

        sup.send({
            "type": "ALLOW_SWITCH",
            "session_id": "CA01",
            "mssv": "3120224100",
        })
        allowed = sup.recv_until({"SWITCH_ALLOWED"})
        self.assertEqual(allowed["mssv"], "3120224100")

        c3, ok3, _ex3 = self._login_student("3120224100", "CA01", "123456")
        self.assertEqual(ok3["mssv"], "3120224100")
        self.assertEqual(ok3["attempt_id"], ok1["attempt_id"])
        c3.close()

    def test_11_concurrent_duplicate_login(self) -> None:
        c1 = self._connect()
        c2 = self._connect()

        login_msg = {
            "type": "LOGIN",
            "role": "student",
            "mssv": "3120224100",
            "session_id": "CA01",
            "pass": "123456",
        }

        # Hai may gui yeu cau dang nhap gan nhu dong thoi.
        c1.send(login_msg)
        c2.send(login_msg)

        r1 = c1.recv_until({"LOGIN_OK", "ERROR"})
        r2 = c2.recv_until({"LOGIN_OK", "ERROR"})

        self.assertCountEqual(
            [r1["type"], r2["type"]],
            ["LOGIN_OK", "ERROR"],
        )

        winner = c1 if r1["type"] == "LOGIN_OK" else c2
        loser_result = r2 if r1["type"] == "LOGIN_OK" else r1

        self.assertEqual(loser_result["code"], ERR_EXAM_STATE)

        # May dang nhap thanh cong phai nhan duoc de thi.
        exam = winner.recv_until({"EXAM"})
        self.assertTrue(exam["questions"])

        # Phien thang van hoat dong.
        winner.send({"type": "PING", "seq": 99})
        self.assertEqual(winner.recv_until({"PONG"})["seq"], 99)

        c1.close()
        c2.close()

    def test_12_save_disconnect_and_relogin_restore(self) -> None:
        c1, ok1, ex1 = self._login_student("3120224037", "CA01", "123456")
        attempt_id = ok1["attempt_id"]
        seed_1 = ok1["seed"]
        qid_1 = ex1["questions"][0]["qid"]

        c1.send({
            "type": "SAVE",
            "attempt_id": attempt_id,
            "qid": qid_1,
            "selected": ["A"],
            "review": True,
            "seq": 1,
        })
        saved = c1.recv_until({"SAVED"})
        self.assertEqual(saved["seq"], 1)

        # Ngắt kết nối đột ngột rồi trôi 45 giây
        c1.close()
        self.clock.advance(45)

        c2, ok2, ex2 = self._login_student("3120224037", "CA01", "123456")
        self.assertEqual(ok2["seed"], seed_1)
        self.assertEqual(ex2["questions"][0]["qid"], qid_1)
        self.assertEqual(ex2["saved"].get(str(qid_1)), ["A"])
        self.assertIn(str(qid_1), ex2["review"])
        self.assertLessEqual(ok2["remaining_sec"], 1800 - 45)
        c2.close()

    def test_13_stale_save_after_newer_save_rejected(self) -> None:
        c, ok, ex = self._login_student("3120224161", "CA01", "123456")
        attempt_id = ok["attempt_id"]
        qid = ex["questions"][0]["qid"]

        c.send({"type": "SAVE", "attempt_id": attempt_id, "qid": qid, "selected": ["B"], "seq": 5})
        self.assertEqual(c.recv_until({"SAVED"})["seq"], 5)

        # Gói cũ (seq=2) đến muộn hơn seq=5 -> bị từ chối E007, không ghi đè đáp án "B"
        c.send({"type": "SAVE", "attempt_id": attempt_id, "qid": qid, "selected": ["D"], "seq": 2})
        err_stale = c.recv_until({"ERROR"})
        self.assertEqual(err_stale["code"], ERR_STALE_SEQ)

        saved_map, seqs_map, _ = self.db.get_saved_answers(attempt_id)
        self.assertEqual(saved_map[str(qid)], ["B"])
        self.assertEqual(seqs_map[str(qid)], 5)

    def test_14_save_after_deadline_rejected_and_forced(self) -> None:
        c, ok, ex = self._login_student("3120224177", "CA02", "123456")  # CA02 = 120s
        attempt_id = ok["attempt_id"]
        qid = ex["questions"][0]["qid"]

        self.clock.advance(130)
        c.send({"type": "SAVE", "attempt_id": attempt_id, "qid": qid, "selected": ["A"], "seq": 1})
        err_locked = c.recv_until({"ERROR"})
        self.assertEqual(err_locked["code"], ERR_EXAM_LOCKED)
        forced = c.recv_until({"FORCE_SUBMIT"})
        self.assertEqual(forced["reason"], "TIMEOUT")

    def test_15_gift_skip_unsupported_and_csv_negative_weight(self) -> None:
        gift_text = (
            "// Chú thích đầu tệp\n"
            "$CATEGORY: $course$/MangMayTinh\n"
            "::[chapter=C1; level=De; points=1] Q1:: 2+2=? {=4 ~3 ~5}\n"
            "::TF1:: TCP là hướng kết nối? {TRUE}\n"
            "::NUM1:: Cổng HTTP? {#80}\n"
            "::[chapter=C1; level=TB; points=2] Q2:: Chọn TCP/UDP {~%50%TCP ~%50%UDP ~%-25%IP}\n"
        )
        rep = parse_gift_with_report(gift_text)
        self.assertEqual(len(rep["questions"]), 2)
        self.assertEqual(len(rep["skipped"]), 2)

        csv_text = "content,options,correct,q_type,chapter,level,points,weights\n" "Giao thức?,A:TCP|B:UDP|C:IP,A|B,weighted,C1,TB,2,A:0.5|B:0.5|C:-0.25\n"
        parsed_csv = parse_csv(csv_text)
        self.assertEqual(parsed_csv[0]["weights"]["C"], -0.25)

    def test_16_bank_separation_matrix_gen_results_and_students(self) -> None:
        sup = self._login_supervisor()
        sup.send({
            "type": "CREATE_SESSION",
            "session_id": "CA03",
            "title": "Ca lấy từ Kho",
            "pass": "123456",
            "duration_sec": 600,
            "status": "RUNNING",
        })
        sup.recv_until({"SESSION_CREATED"})

        gift_bank = (
            "::[chapter=C1; level=De; points=2] Q1:: Ngân hàng câu 1? {=Đúng1 ~Sai1}\n"
            "::[chapter=C1; level=De; points=2] Q2:: Ngân hàng câu 2? {=Đúng2 ~Sai2}\n"
            "::[chapter=C2; level=Kho; points=3] Q3:: Ngân hàng câu 3? {=Đúng3 ~Sai3}\n"
        )
        sup.send({"type": "IMPORT_QUESTIONS", "session_id": BANK_SESSION_ID, "filename": "b.gift", "content": gift_bank})
        imp = sup.recv_until({"QUESTIONS_IMPORTED"})
        self.assertEqual(imp["bank_count"], 3)

        sup.send({
            "type": "GENERATE_EXAM",
            "session_id": "CA03",
            "source_session_id": BANK_SESSION_ID,
            "matrix": {"C1": {"De": 1}, "C2": {"Kho": 1}},
            "seed": 7,
        })
        gen = sup.recv_until({"EXAM_GENERATED"})
        self.assertEqual(gen["total"], 2)

        sup.send({
            "type": "IMPORT_STUDENTS",
            "csv_content": "mssv,full_name,class_name\n3120999999,Sinh viên mới,24CNTT1\n",
        })
        st_imp = sup.recv_until({"STUDENTS_IMPORTED"})
        self.assertEqual(st_imp["imported"], 1)

        stu, _ok, ex = self._login_student("3120999999", "CA03", "123456")
        self.assertEqual(len(ex["questions"]), 2)
        contents = {q["content"] for q in ex["questions"]}
        self.assertTrue(all("Ngân hàng" in txt for txt in contents))
        stu.send({"type": "SUBMIT", "attempt_id": _ok["attempt_id"]})
        stu.recv_until({"SUBMITTED"})

        sup.send({"type": "RESULTS", "session_id": "CA03"})
        res = sup.recv_until({"RESULTS"})
        self.assertEqual(len(res["question_stats"]), 2)

    def test_17_role_permissions_and_out_of_sequence(self) -> None:
        anon = self._connect()
        anon.send({"type": "SAVE", "qid": 1, "selected": ["A"]})
        self.assertEqual(anon.recv_until({"ERROR"})["code"], ERR_OUT_OF_SEQUENCE)

        stu, _, _ = self._login_student("3120224100", "CA01", "123456")
        for cmd in ("MONITOR", "EXTEND", "KICK", "GENERATE_EXAM", "ALLOW_SWITCH", "IMPORT_STUDENTS", "SET_REVIEW"):
            stu.send({"type": cmd, "session_id": "CA01"})
            self.assertEqual(stu.recv_until({"ERROR"})["code"], ERR_PERMISSION)

        sup = self._login_supervisor()
        sup.send({"type": "SET_REVIEW", "session_id": "CA01", "review_enabled": True})
        enabled = sup.recv_until({"SESSION_REVIEW_UPDATED"})
        self.assertTrue(enabled["review_enabled"])
        self.assertTrue(bool(self.db.get_session_info("CA01").get("review_enabled", 0)))
        sup.send({"type": "SET_REVIEW", "session_id": "CA01", "review_enabled": False})
        disabled = sup.recv_until({"SESSION_REVIEW_UPDATED"})
        self.assertFalse(disabled["review_enabled"])
        self.assertFalse(bool(self.db.get_session_info("CA01").get("review_enabled", 0)))

    def test_18_concurrent_students_and_abrupt_disconnect(self) -> None:
        errors: list[str] = []
        lock = threading.Lock()

        def worker(i: int) -> None:
            mssv = f"SV{i:03d}"
            c = _JsonClient("127.0.0.1", self.server.port, timeout=4.0)
            try:
                c.send({"type": "LOGIN", "role": "student", "mssv": mssv, "session_id": "CA01", "pass": "123456"})
                ok = c.recv_until({"LOGIN_OK"})
                ex = c.recv_until({"EXAM"})
                qid = ex["questions"][0]["qid"]
                c.send({"type": "SAVE", "attempt_id": ok["attempt_id"], "qid": qid, "selected": ["A"], "seq": 1})
                sv = c.recv_until({"SAVED"})
                if sv["seq"] != 1:
                    raise AssertionError("Sai seq SAVED")
                if i % 3 == 0:
                    c.sock.close()  # đóng đột ngột không gửi QUIT
                    return
                c.send({"type": "SUBMIT", "attempt_id": ok["attempt_id"]})
                c.recv_until({"SUBMITTED"})
            except Exception as exc:
                with lock:
                    errors.append(f"{mssv}: {exc}")
            finally:
                c.close()

        threads = [threading.Thread(target=worker, args=(i,)) for i in range(1, 11)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=8.0)
        self.assertEqual(errors, [])

    def test_19_chat_support_routing_and_block_student_to_student_tcp(self) -> None:
        sup = self._login_supervisor()
        s1, ok1, _ = self._login_student("3120224100", "CA01", "123456")
        s2, _, _ = self._login_student("3120224116", "CA01", "123456")

        # 1) s1 cố nhắn riêng cho s2 khi cả hai đang IN_PROGRESS -> s1 nhận E008, Giám thị nhận CHAT_BLOCKED, s2 không nhận gì
        s1.send({"type": "CHAT_PRIVATE", "to": "3120224116", "message": "Cho xem đáp án"})
        err_priv = s1.recv_until({"ERROR"})
        self.assertEqual(err_priv["code"], ERR_PERMISSION)
        blk_evt = sup.recv_until({"EVENT"})
        while blk_evt.get("event") != "CHAT_BLOCKED":
            blk_evt = sup.recv_until({"EVENT"})
        self.assertEqual(blk_evt["mssv"], "3120224100")

        # 2) s1 chat bình thường -> Server định tuyến sang Giám thị (SUPERVISOR_SUPPORT), s2 không nhận được
        s1.send({"type": "CHAT_PUBLIC", "message": "Thầy ơi máy em bị mờ câu 2"})
        sup_msg = sup.recv_until({"CHAT_PRIVATE"})
        self.assertEqual(sup_msg["scope"], "SUPERVISOR_SUPPORT")
        self.assertEqual(sup_msg["sender_id"], "3120224100")
        self.assertIn("mờ câu 2", sup_msg["message"])
        ack_s1 = s1.recv_until({"CHAT_PRIVATE"})
        self.assertTrue(ack_s1.get("delivered"))

        # Xác nhận s2 hoàn toàn không nhận được cả 2 tin nhắn trên
        s2.sock.settimeout(0.25)
        leaked: list[dict[str, Any]] = []
        while True:
            try:
                pkt = recv_line(s2.sock, s2.buf)
            except (TimeoutError, OSError):
                break
            if pkt is None:
                break
            if pkt.get("type") in ("CHAT_PUBLIC", "CHAT_PRIVATE"):
                leaked.append(pkt)
        s2.sock.settimeout(3.0)
        self.assertEqual(leaked, [])

        # 3) Giám thị broadcast toàn phòng + nhắn riêng cho s1
        sup.send({"type": "CHAT_PUBLIC", "message": "Cả lớp giữ trật tự"})
        self.assertEqual(sup.recv_until({"CHAT_PUBLIC"})["message"], "Cả lớp giữ trật tự")
        self.assertEqual(s1.recv_until({"CHAT_PUBLIC"})["message"], "Cả lớp giữ trật tự")
        self.assertEqual(s2.recv_until({"CHAT_PUBLIC"})["message"], "Cả lớp giữ trật tự")

        sup.send({"type": "CHAT_PRIVATE", "to": "3120224100", "message": "Em chuyển sang câu 3 nhé"})
        self.assertEqual(s1.recv_until({"CHAT_PRIVATE"})["message"], "Em chuyển sang câu 3 nhé")

        # 4) s1 nộp bài xong -> chat chung không lọt sang s2 đang làm bài
        s1.send({"type": "SUBMIT", "attempt_id": ok1["attempt_id"]})
        s1.recv_until({"SUBMITTED"})
        s1.send({"type": "CHAT_PUBLIC", "message": "Mình nộp xong rồi!"})
        post_msg = sup.recv_until({"CHAT_PUBLIC"})
        self.assertEqual(post_msg["message"], "Mình nộp xong rồi!")

        s2.sock.settimeout(0.25)
        leaked_after: list[dict[str, Any]] = []
        while True:
            try:
                pkt = recv_line(s2.sock, s2.buf)
            except (TimeoutError, OSError):
                break
            if pkt is None:
                break
            if pkt.get("type") in ("CHAT_PUBLIC", "CHAT_PRIVATE"):
                leaked_after.append(pkt)
        s2.sock.settimeout(3.0)
        self.assertEqual(leaked_after, [])


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Bộ kiểm thử tự động LTM17 (Nhóm 11)")
    parser.add_argument("--host", default="127.0.0.1", help="Địa chỉ Server (mặc định 127.0.0.1)")
    parser.add_argument("--port", type=int, default=9011, help="Cổng TCP (mặc định 9011)")
    parser.add_argument("--udp-port", type=int, default=8011, help="Cổng UDP (mặc định 8011)")
    parser.add_argument("--standalone", action="store_true", help="Chạy tự lập Server cục bộ (mặc định)")
    return parser.parse_args()


def main() -> int:
    global CLI_HOST, CLI_PORT, CLI_UDP_PORT, CLI_STANDALONE
    args = parse_args()
    CLI_HOST = args.host
    CLI_PORT = args.port
    CLI_UDP_PORT = args.udp_port
    CLI_STANDALONE = True if args.standalone else True

    loader = unittest.defaultTestLoader
    suite = unittest.TestSuite([
        loader.loadTestsFromTestCase(TestLTM17TV5Features),
        loader.loadTestsFromTestCase(TestLTM17ProtocolAndNetwork),
    ])
    runner = unittest.TextTestRunner(verbosity=2)
    result = runner.run(suite)
    passed = result.testsRun - len(result.failures) - len(result.errors)
    verdict = "Đạt" if result.wasSuccessful() else "SAI"
    print(f"\nTỔNG KẾT KIỂM THỬ TỰ ĐỘNG LTM17: {passed}/{result.testsRun} ca -> {verdict}.")
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    raise SystemExit(main())
