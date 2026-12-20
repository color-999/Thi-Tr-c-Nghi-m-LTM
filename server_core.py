"""Server TCP lõi của hệ thống thi trắc nghiệm LTM17 (Nhóm 11).

Người thực hiện:
- [TV3 - Ngô Nguyên Ngọc - 3120224100 - Nhóm trưởng]: Đăng nhập, quản lý thời gian & giám sát ca thi.
  * Xác thực MSSV + mật khẩu ca (PBKDF2-HMAC-SHA256, so khớp hằng thời gian), giới hạn số lần sai (E009).
  * Chống trùng phiên: cùng MSSV đăng nhập ở máy khác -> phiên cũ nhận SESSION_REPLACED (E004) rồi bị đóng.
  * Đồng hồ chuẩn Server: het_gio = bat_dau + thoi_luong + cong_gio; đẩy TIME định kỳ, tự thu bài TIMEOUT.
  * Giám thị: MONITOR (bảng trực tiếp), EXTEND (gia hạn 1 thí sinh / cả ca), KICK (đình chỉ + thu bài),
    SESSION_CTRL (mở/đóng ca), phân quyền lệnh giám thị (E008).
  Ghép nối: protocol.py + server_udp.py (TV1), exam_logic.py (TV4: xáo đề/SAVE, TV5: nộp bài/chấm/chat),
  db_manager.py (TV5 + TV3).

Lệnh chạy tham khảo:
    python server_core.py --init-demo
    python server_core.py --host 0.0.0.0 --port 9011 --udp-port 8011 --db data/exam.db
    python server_core.py --create-session CA03 "Ca thi giữa kỳ" matkhau123 2700
    python server_core.py --add-supervisor gv01 matkhau_gv
"""

from __future__ import annotations

import argparse
import csv
import datetime as dt
import logging
import os
import queue
import socket
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from config import (
    BASE_DIR,
    DATA_DIR,
    DB_PATH,
    DEFAULT_SERVER_HOST,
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
    IO_TIMEOUT,
    MAX_CLIENTS,
    MAX_EXTEND_SEC,
    MAX_LOGIN_FAILS,
    MONITOR_PUSH_INTERVAL,
    OUT_QUEUE_MAX,
    PING_DEAD_TIMEOUT,
    RECV_CHUNK,
    SERVER_TITLE,
    TCP_PORT,
    TICK_INTERVAL,
    TIME_SYNC_INTERVAL,
    UDP_DISCOVER_PORT,
)
from csv_importer import CSVImportError, parse_csv
from db_manager import ACTIVE_ATTEMPT_STATUS, BANK_SESSION_ID, ExamDatabase, attempt_deadline
from exam_generator import ExamGenerationError, generate_exam_from_database
from exam_logic import (
    RoomState,
    build_results_payload,
    build_student_exam,
    export_full_report_csv,
    handle_chat_private,
    handle_chat_public,
    handle_force_submit,
    grade_attempt,
    handle_join,
    handle_leave,
    handle_online_list,
    handle_save_answer,
    handle_submit,
    set_client_attempt_status,
)
from gift_parser import GiftParseError, parse_gift_with_report
from protocol import LineBuffer, ProtocolError, build_error, get_msg_type, send_line
from question_importer import QuestionImportError, import_questions
from server_udp import UdpDiscoveryServer

logger = logging.getLogger("server_core")

# --- BẮT ĐẦU PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) - Server lõi: đăng nhập, đồng hồ, giám sát ---
SUPERVISOR_ROLES = frozenset({"supervisor", "admin", "giamthi", "teacher"})
SUPERVISOR_CMDS = frozenset({
    "MONITOR",
    "EXTEND",
    "KICK",
    "SESSION_CTRL",
    "LIST_SESSIONS",
    "RESULTS",
    "EXPORT",
    "CREATE_SESSION",
    "IMPORT_QUESTIONS",
    "QUESTION_SUMMARY",
    "GENERATE_EXAM",
    "ALLOW_SWITCH",
    "LIST_STUDENTS",
    "IMPORT_STUDENTS",
    "BANK_SUMMARY",
    "SET_REVIEW",
})
STUDENT_CMDS = frozenset({"SAVE", "SUBMIT", "TIME", "SYNC_TIME"})
CHAT_CMDS = frozenset({"CHAT_PUBLIC", "CHAT_PRIVATE", "ONLINE_LIST"})
PRESENCE_EVENTS = frozenset({"USER_JOINED", "USER_LEFT", "ONLINE_LIST"})
_CLOSE_AFTER_FLUSH = object()


def _err(code: str, message: str, ref_cmd: str | None = None, **extra: Any) -> dict[str, Any]:
    """Gói lỗi chuẩn E001..E010 (không bao giờ kèm traceback)."""
    payload = build_error(code, message, ok=False, **extra)
    if ref_cmd:
        payload["ref_cmd"] = ref_cmd
    return payload


def _msg(msg_type: str, **fields: Any) -> dict[str, Any]:
    data: dict[str, Any] = {"type": msg_type, "cmd": msg_type}
    data.update(fields)
    return data


@dataclass
class ClientConn:
    """Trạng thái một kết nối TCP: hàng đợi gửi riêng để client chậm không chặn luồng khác."""

    conn_id: str
    sock: socket.socket
    addr: tuple[str, int]
    out_q: queue.Queue = field(default_factory=lambda: queue.Queue(maxsize=OUT_QUEUE_MAX))
    role: str | None = None
    user_id: str = ""
    display_name: str = ""
    session_id: str | None = None
    attempt_id: str | None = None
    monitor_session: str | None = None
    login_fails: int = 0
    last_seen: float = field(default_factory=time.monotonic)
    closed: threading.Event = field(default_factory=threading.Event)
    cleaned: bool = False

    @property
    def ip(self) -> str:
        return str(self.addr[0]) if self.addr else ""

    def send(self, payload: dict[str, Any]) -> bool:
        if self.closed.is_set():
            return False
        try:
            self.out_q.put_nowait(payload)
            return True
        except queue.Full:
            logger.warning("Hàng đợi gửi của %s đầy (> %d gói) -> ngắt kết nối", self.conn_id, OUT_QUEUE_MAX)
            self.close_now()
            return False

    def close_after_flush(self) -> None:
        """Gửi hết các gói đang chờ rồi mới đóng (dùng cho BYE, SESSION_REPLACED, KICK)."""
        if self.closed.is_set():
            return
        try:
            self.out_q.put_nowait(_CLOSE_AFTER_FLUSH)
        except queue.Full:
            self.close_now()

    def close_now(self) -> None:
        if self.closed.is_set():
            return
        self.closed.set()
        try:
            self.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass


class ExamServer:
    """Server TCP đa luồng: mỗi client 1 luồng đọc + 1 luồng ghi; 1 luồng nhịp (deadline/TIME/MONITOR)."""

    def __init__(
        self,
        db: ExamDatabase,
        host: str = DEFAULT_SERVER_HOST,
        port: int = TCP_PORT,
        udp_port: int | None = UDP_DISCOVER_PORT,
        udp_loss: float = 0.0,
        udp_reply_loss: float = 0.0,
        advertise_host: str | None = None,
        title: str = SERVER_TITLE,
        max_clients: int = MAX_CLIENTS,
        clock: Callable[[], float] = time.time,
        export_dir: Path = DATA_DIR / "exports",
    ) -> None:
        self.db = db
        self.host = host
        self.port = int(port)
        self.title = title
        self.max_clients = int(max_clients)
        self.clock = clock
        self.export_dir = Path(export_dir)

        self._lock = threading.RLock()
        self._student_login_lock = threading.Lock()
        self._conns: dict[str, ClientConn] = {}
        self._online: dict[tuple[str, str], str] = {}      # (session_id, mssv) -> conn_id
        self._attempts: dict[str, dict[str, Any]] = {}      # attempt_id -> trạng thái RAM (TV4 dùng chung)
        self._questions: dict[str, list[dict[str, Any]]] = {}
        self._room = RoomState(session_id="ALL", session_status="RUNNING", chat_locked=False)
        self._room_lock = threading.Lock()

        self._stop = threading.Event()
        self._listener: socket.socket | None = None
        self._threads: list[threading.Thread] = []

        self.udp: UdpDiscoveryServer | None = None
        if udp_port:
            self.udp = UdpDiscoveryServer(
                host=host,
                port=int(udp_port),
                tcp_port=self.port,
                title=title,
                loss_rate=udp_loss,
                reply_loss_rate=udp_reply_loss,
                advertise_host=advertise_host,
                info_provider=self._udp_info,
            )

    # ================================================================ vòng đời
    def start(self) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        if os.name == "nt" and hasattr(socket, "SO_EXCLUSIVEADDRUSE"):
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_EXCLUSIVEADDRUSE, 1)
        else:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind((self.host, self.port))
        listener.listen(128)
        listener.settimeout(IO_TIMEOUT)
        self._listener = listener
        self.port = listener.getsockname()[1]  # hỗ trợ port=0 khi kiểm thử
        if self.udp is not None:
            self.udp.tcp_port = self.port
            self.udp.start_background()

        restored = 0
        for att in self.db.list_active_attempts():
            self._get_runtime(att)
            restored += 1

        self._stop.clear()
        for target, name in ((self._accept_loop, "tcp-accept"), (self._tick_loop, "tick")):
            th = threading.Thread(target=target, name=name, daemon=True)
            th.start()
            self._threads.append(th)
        logger.info(
            "Server TCP %s:%d sẵn sàng (khôi phục %d lượt thi đang làm, tối đa %d client)",
            self.host, self.port, restored, self.max_clients,
        )

    def stop(self) -> None:
        if self._stop.is_set():
            return
        self._stop.set()
        if self.udp is not None:
            self.udp.stop()
        if self._listener is not None:
            try:
                self._listener.close()
            except OSError:
                pass
        with self._lock:
            conns = list(self._conns.values())
        for c in conns:
            c.send(_msg("NOTICE", message="Server đang dừng, vui lòng chờ kết nối lại."))
            c.close_after_flush()
        for th in self._threads:
            th.join(timeout=2.0)
        logger.info("Server đã dừng.")

    def wait(self) -> None:
        while not self._stop.wait(0.5):
            pass

    # ================================================================ mạng
    def _accept_loop(self) -> None:
        assert self._listener is not None
        while not self._stop.is_set():
            try:
                sock, addr = self._listener.accept()
            except (socket.timeout, TimeoutError):
                continue
            except OSError:
                break
            with self._lock:
                too_many = len(self._conns) >= self.max_clients
            if too_many:
                try:
                    send_line(sock, _err(ERR_LIMIT_EXCEEDED, "Server đã đủ số kết nối tối đa, thử lại sau."))
                finally:
                    sock.close()
                continue

            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            sock.settimeout(IO_TIMEOUT)
            conn = ClientConn(conn_id=uuid.uuid4().hex[:10], sock=sock, addr=addr)
            with self._lock:
                self._conns[conn.conn_id] = conn
            logger.info("Kết nối mới %s từ %s:%d", conn.conn_id, addr[0], addr[1])
            threading.Thread(target=self._writer_loop, args=(conn,), name=f"w-{conn.conn_id}", daemon=True).start()
            threading.Thread(target=self._reader_loop, args=(conn,), name=f"r-{conn.conn_id}", daemon=True).start()

    def _writer_loop(self, conn: ClientConn) -> None:
        while not conn.closed.is_set():
            try:
                item = conn.out_q.get(timeout=IO_TIMEOUT)
            except queue.Empty:
                continue
            if item is None:
                break
            if item is _CLOSE_AFTER_FLUSH:
                conn.close_now()
                break
            try:
                send_line(conn.sock, item)
            except ProtocolError as exc:
                logger.error("Bỏ gói %s gửi %s: %s", get_msg_type(item), conn.conn_id, exc)
            except OSError:
                conn.close_now()
                break

    def _reader_loop(self, conn: ClientConn) -> None:
        buf = LineBuffer()
        reason = "DISCONNECT"
        try:
            while not conn.closed.is_set() and not self._stop.is_set():
                try:
                    chunk = conn.sock.recv(RECV_CHUNK)
                except (socket.timeout, TimeoutError):
                    if time.monotonic() - conn.last_seen > PING_DEAD_TIMEOUT * 2:
                        reason = "HEARTBEAT_TIMEOUT"
                        logger.warning("%s im lặng quá lâu -> đóng kết nối nửa mở", conn.conn_id)
                        break
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                conn.last_seen = time.monotonic()
                try:
                    buf.feed(chunk)
                except ProtocolError as exc:
                    conn.send(_err(ERR_BAD_FORMAT, f"Sai định dạng JSON Lines: {exc}"))
                while True:
                    msg = buf.pop_message()
                    if msg is None:
                        break
                    try:
                        if self._dispatch(conn, msg) == "QUIT":
                            reason = "QUIT"
                    except Exception:  # không để 1 gói lỗi làm sập luồng phục vụ
                        logger.exception("Lỗi xử lý gói %s từ %s", get_msg_type(msg), conn.conn_id)
                        conn.send(_err(ERR_BAD_FORMAT, "Server không xử lý được yêu cầu.", get_msg_type(msg)))
        finally:
            self._cleanup(conn, reason)

    def _cleanup(self, conn: ClientConn, reason: str) -> None:
        was_active_student = False
        with self._lock:
            if conn.cleaned:
                return
            conn.cleaned = True
            self._conns.pop(conn.conn_id, None)
            if conn.role == "student" and conn.session_id:
                key = (conn.session_id, conn.user_id)
                if self._online.get(key) == conn.conn_id:
                    del self._online[key]
                    was_active_student = True
        if was_active_student and conn.user_id:
            status_txt = (
                "thoát khỏi phòng thi"
                if reason == "QUIT"
                else "mất nhịp tim (rớt mạng)"
                if reason == "HEARTBEAT_TIMEOUT"
                else "ngắt kết nối khỏi phòng thi"
            )
            self._notify_supervisors(
                "DISCONNECTED",
                f"{conn.user_id} {status_txt} ({conn.ip})",
                session_id=conn.session_id,
                mssv=conn.user_id,
                reason=reason,
            )
        with self._room_lock:
            out = handle_leave(self._room, conn.conn_id, reason=reason)
        self._room_dispatch(out)
        conn.close_now()
        try:
            conn.out_q.put_nowait(None)
        except queue.Full:
            pass
        logger.info("Đóng kết nối %s (%s, %s)", conn.conn_id, conn.user_id or "chưa đăng nhập", reason)

    def _send_to(self, conn_id: str, payload: dict[str, Any]) -> None:
        with self._lock:
            conn = self._conns.get(conn_id)
        if conn is not None:
            conn.send(payload)

    def _conn_of_attempt(self, rt: dict[str, Any]) -> ClientConn | None:
        with self._lock:
            cid = self._online.get((rt["session_id"], rt["mssv"]))
            return self._conns.get(cid) if cid else None

    def _supervisors(self) -> list[ClientConn]:
        with self._lock:
            return [c for c in self._conns.values() if c.role == "supervisor"]

    def _notify_supervisors(self, event: str, message: str, **fields: Any) -> None:
        payload = _msg("EVENT", event=event, message=message, server_time=self.clock(), **fields)
        for sup in self._supervisors():
            sup.send(payload)

    def _udp_info(self) -> dict[str, Any]:
        try:
            running = [s["session_id"] for s in self.db.list_sessions() if s["status"] == "RUNNING"]
        except Exception:
            running = []
        return {"sessions": running[:5]}

    # ================================================================ điều phối
    def _dispatch(self, conn: ClientConn, msg: dict[str, Any]) -> str:
        mtype = get_msg_type(msg)
        if mtype == "PING":
            conn.send(_msg("PONG", seq=msg.get("seq"), server_time=self.clock()))
        elif mtype == "QUIT":
            conn.send(_msg("BYE", message="Tạm biệt!"))
            conn.close_after_flush()
        elif mtype == "LOGIN":
            self._handle_login(conn, msg)
        elif mtype in STUDENT_CMDS:
            if conn.role != "student" or not conn.attempt_id:
                code = ERR_PERMISSION if conn.role == "supervisor" else ERR_OUT_OF_SEQUENCE
                conn.send(_err(code, "Lệnh này chỉ dành cho thí sinh đã đăng nhập.", mtype))
            elif mtype == "SAVE":
                self._handle_save(conn, msg)
            elif mtype == "SUBMIT":
                self._handle_submit(conn, msg)
            else:
                self._send_time(conn, reason="SYNC")
        elif mtype in SUPERVISOR_CMDS:
            if conn.role is None:
                conn.send(_err(ERR_OUT_OF_SEQUENCE, "Cần đăng nhập trước khi gửi lệnh.", mtype))
            elif conn.role != "supervisor":
                logger.warning("Từ chối lệnh %s của thí sinh %s (không đủ quyền)", mtype, conn.user_id)
                conn.send(_err(ERR_PERMISSION, f"Bạn không có quyền thực hiện lệnh {mtype}.", mtype))
            else:
                handler = {
                    "MONITOR": self._handle_monitor,
                    "EXTEND": self._handle_extend,
                    "KICK": self._handle_kick,
                    "SESSION_CTRL": self._handle_session_ctrl,
                    "LIST_SESSIONS": self._handle_list_sessions,
                    "RESULTS": self._handle_results,
                    "EXPORT": self._handle_export,
                    "CREATE_SESSION": self._handle_create_session,
                    "IMPORT_QUESTIONS": self._handle_import_questions,
                    "QUESTION_SUMMARY": self._handle_question_summary,
                    "GENERATE_EXAM": self._handle_generate_exam,
                    "ALLOW_SWITCH": self._handle_allow_switch,
                    "LIST_STUDENTS": self._handle_list_students,
                    "IMPORT_STUDENTS": self._handle_import_students,
                    "BANK_SUMMARY": self._handle_bank_summary,
                    "SET_REVIEW": self._handle_set_review,
                }[mtype]
                handler(conn, msg)
        elif mtype in CHAT_CMDS:
            self._handle_chat(conn, mtype, msg)
        else:
            conn.send(_err(ERR_BAD_FORMAT, f"Lệnh không hỗ trợ: '{mtype or '?'}'", mtype))
        return mtype

    # ================================================================ ĐĂNG NHẬP
    def _login_failed(self, conn: ClientConn, message: str) -> None:
        conn.login_fails += 1
        if conn.login_fails >= MAX_LOGIN_FAILS:
            conn.send(_err(ERR_LIMIT_EXCEEDED, "Sai thông tin đăng nhập quá nhiều lần, kết nối bị đóng.", "LOGIN"))
            conn.close_after_flush()
            logger.warning("%s (%s) sai đăng nhập %d lần -> ngắt", conn.conn_id, conn.ip, conn.login_fails)
        else:
            conn.send(_err(ERR_AUTH_FAILED, message, "LOGIN", remaining_tries=MAX_LOGIN_FAILS - conn.login_fails))

    def _handle_login(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        role = str(msg.get("role") or "student").strip().lower()
        password = msg.get("pass") if msg.get("pass") is not None else msg.get("password")
        if role in SUPERVISOR_ROLES:
            self._login_supervisor(conn, msg, password)
            return

        # Tuan tu hoa dang nhap thi sinh de tranh race condition.
        with self._student_login_lock:
            self._handle_login_serialized(conn, msg)

    def _handle_login_serialized(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        password = msg.get("pass") if msg.get("pass") is not None else msg.get("password")

        mssv = str(msg.get("mssv") or "").strip()
        session_id = str(msg.get("session_id") or "").strip()
        if not mssv or not session_id or not isinstance(password, str) or not password:
            conn.send(_err(ERR_BAD_FORMAT, "Thiếu MSSV, mã ca hoặc mật khẩu ca.", "LOGIN"))
            return
        if len(mssv) > 20 or not mssv.replace("_", "").isalnum() or len(session_id) > 32:
            conn.send(_err(ERR_BAD_FORMAT, "MSSV hoặc mã ca không đúng định dạng.", "LOGIN"))
            return
        if conn.role == "supervisor":
            conn.send(_err(ERR_OUT_OF_SEQUENCE, "Kết nối giám thị không thể đăng nhập thí sinh.", "LOGIN"))
            return

        ok, sess = self.db.verify_session_password(session_id, password)
        if not ok or sess is None:
            self._login_failed(conn, "Sai mã ca thi hoặc mật khẩu ca.")
            return
        student = self.db.get_student(mssv)
        if student is None:
            self._login_failed(conn, f"MSSV {mssv} không có trong danh sách dự thi.")
            return
        now = self.clock()
        # --- Kiem tra MSSV da co luot thi dang hoat dong ---
        session_status = str(sess.get("status") or "UNKNOWN").upper()

        # Khong cho dang nhap de len ket noi dang hoat dong trong ca thi.
        if session_status == "RUNNING":
            with self._lock:
                online_id = self._online.get((session_id, mssv))
                online_conn = self._conns.get(online_id) if online_id else None
                is_online = (
                    online_id != conn.conn_id
                    and online_conn is not None
                    and not online_conn.closed.is_set()
                )

            if is_online:
                conn.send(_err(
                    ERR_EXAM_STATE,
                    f"M\u00e3 sinh vi\u00ean {mssv} hi\u1ec7n \u0111ang c\u00f3 trong ph\u00f2ng thi ca {session_id}.",
                    "LOGIN",
                ))
                logger.warning(
                    "T\u1eeb ch\u1ed1i \u0111\u0103ng nh\u1eadp tr\u00f9ng \u0111ang ho\u1ea1t \u0111\u1ed9ng: %s/%s t\u1eeb %s",
                    session_id, mssv, conn.ip,
                )
                return
        if session_status != "RUNNING":
            existing_attempt = self.db.find_attempt(session_id, mssv)

            if (
                existing_attempt
                and str(existing_attempt.get("status") or "").upper() == ACTIVE_ATTEMPT_STATUS
            ):
                with self._lock:
                    online_id = self._online.get((session_id, mssv))
                    online_conn = self._conns.get(online_id) if online_id else None
                    is_online = (
                        online_conn is not None
                        and not online_conn.closed.is_set()
                    )

                if is_online:
                    message = (
                        f"M\u00e3 sinh vi\u00ean {mssv} hi\u1ec7n \u0111ang c\u00f3 trong ph\u00f2ng thi "
                        f"ca {session_id}."
                    )
                else:
                    message = (
                        f"M\u00e3 sinh vi\u00ean {mssv} \u0111ang trong qu\u00e1 tr\u00ecnh l\u00e0m b\u00e0i thi "
                        f"ca {session_id}, nh\u01b0ng hi\u1ec7n kh\u00f4ng c\u00f2n k\u1ebft n\u1ed1i v\u1edbi ph\u00f2ng thi."
                    )

                conn.send(_err(ERR_EXAM_STATE, message, "LOGIN"))
                return

        sched_ts = sess.get("scheduled_start")
        if sched_ts is not None and now < float(sched_ts):
            start_str = time.strftime("%H:%M %d/%m/%Y", time.localtime(float(sched_ts)))
            conn.send(_err(ERR_EXAM_STATE, f"Ca {session_id} chưa tới giờ bắt đầu ({start_str}).", "LOGIN"))
            return
        if str(sess.get("status")).upper() != "RUNNING":
            conn.send(_err(ERR_EXAM_STATE, f"Ca {session_id} đang ở trạng thái {sess.get('status')}, chưa thể vào thi.", "LOGIN"))
            return
        if not self._get_questions(session_id):
            conn.send(_err(ERR_EXAM_STATE, f"Ca {session_id} chưa có câu hỏi, vui lòng liên hệ giám thị.", "LOGIN"))
            return

        attempt, created = self.db.get_or_create_attempt(mssv, session_id, int(sess["duration_sec"]), now)
        if str(attempt["status"]).upper() != ACTIVE_ATTEMPT_STATUS:
            conn.send(_err(
                ERR_EXAM_LOCKED,
                f"Bạn đã kết thúc bài thi ({attempt['status']}), không thể đăng nhập làm tiếp.",
                "LOGIN",
                status=attempt["status"],
                score=attempt.get("score"),
                attempt_id=attempt["attempt_id"],
            ))
            return

        prev_ip = str(attempt.get("last_ip") or "").strip()
        lock_ip = bool(sess.get("lock_ip"))
        allow_ip_change = bool(attempt.get("allow_ip_change"))
        if lock_ip and not created and prev_ip and prev_ip != conn.ip and not allow_ip_change:
            logger.warning("Từ chối đổi máy %s/%s (%s -> %s) do lock_ip=1", session_id, mssv, prev_ip, conn.ip)
            self._notify_supervisors(
                "IP_BLOCKED",
                f"{mssv} thử đăng nhập từ máy {conn.ip} (khác máy {prev_ip}) — cần giám thị cho phép đổi máy.",
                session_id=session_id, mssv=mssv, old_ip=prev_ip, new_ip=conn.ip,
            )
            conn.send(_err(
                ERR_PERMISSION,
                f"Tài khoản {mssv} đã làm bài trên máy {prev_ip}. Hãy báo giám thị cho phép đổi máy.",
                "LOGIN",
            ))
            return

        self.db.update_attempt_ip(attempt["attempt_id"], conn.ip, clear_switch_flag=True)
        rt = self._get_runtime(attempt)
        conn.login_fails = 0

        # --- Chống trùng phiên: mỗi (ca, MSSV) chỉ 1 kết nối hoạt động ---
        with self._lock:
            key = (session_id, mssv)
            old_id = self._online.get(key)
            old = self._conns.get(old_id) if old_id and old_id != conn.conn_id else None
            if conn.role == "student" and conn.session_id and (conn.session_id, conn.user_id) != key:
                if self._online.get((conn.session_id, conn.user_id)) == conn.conn_id:
                    del self._online[(conn.session_id, conn.user_id)]
            conn.role = "student"
            conn.user_id = mssv
            conn.display_name = str(student.get("full_name") or mssv)
            conn.session_id = session_id
            conn.attempt_id = rt["attempt_id"]
            self._online[key] = conn.conn_id

        if old is not None:
            old.send(_msg(
                "SESSION_REPLACED",
                code=ERR_SESSION_REPLACED,
                reason=f"Tài khoản {mssv} vừa đăng nhập từ máy {conn.ip}. Phiên trên máy này đã bị thay thế.",
                message="Phiên làm bài đã bị thay thế bởi lần đăng nhập mới.",
                new_ip=conn.ip,
            ))
            old.close_after_flush()
            logger.warning("SESSION_REPLACED: %s/%s %s -> %s", session_id, mssv, old.ip, conn.ip)
            self._notify_supervisors(
                "SESSION_REPLACED",
                f"{mssv} đăng nhập trùng: phiên cũ ({old.ip}) bị thay bằng {conn.ip}",
                session_id=session_id, mssv=mssv, old_ip=old.ip, new_ip=conn.ip,
            )

        with self._room_lock:
            out = handle_join(
                self._room,
                conn.conn_id,
                mssv,
                conn.display_name,
                "student",
                session_id,
                attempt_status=str(attempt["status"]).upper(),
            )
        self._room_dispatch(out)

        with rt["lock"]:
            deadline = float(rt["deadline"])
            saved = {k: list(v) for k, v in rt["answers"].items()}
            seqs = dict(rt["seqs"])
            review = sorted(rt["review"])
        remaining = max(0, int(deadline - now))

        conn.send(_msg(
            "LOGIN_OK",
            ok=True,
            role="student",
            mssv=mssv,
            full_name=conn.display_name,
            session_id=session_id,
            session_title=sess.get("title", ""),
            attempt_id=rt["attempt_id"],
            new_attempt=created,
            seed=rt["seed"],
            server_time=now,
            deadline=deadline,
            remaining_sec=remaining,
            saved_answers=saved,
            saved_seqs=seqs,
        ))
        exam = build_student_exam(rt["attempt_id"], self._get_questions(session_id), rt["seed"], remaining, saved, review, seqs)
        exam.update(server_time=now, deadline=deadline, session_id=session_id)
        conn.send(exam)
        logger.info("LOGIN %s/%s từ %s (attempt=%s, còn %ds)", session_id, mssv, conn.ip, rt["attempt_id"], remaining)
        if created:
            self._notify_supervisors("LOGIN", f"{mssv} bắt đầu làm bài từ {conn.ip}", session_id=session_id, mssv=mssv)

    def _login_supervisor(self, conn: ClientConn, msg: dict[str, Any], password: Any) -> None:
        username = str(msg.get("username") or msg.get("user") or msg.get("mssv") or "").strip()
        if not username or not isinstance(password, str) or not password:
            conn.send(_err(ERR_BAD_FORMAT, "Thiếu tài khoản hoặc mật khẩu giám thị.", "LOGIN"))
            return
        if conn.role == "student":
            conn.send(_err(ERR_OUT_OF_SEQUENCE, "Kết nối thí sinh không thể chuyển sang giám thị.", "LOGIN"))
            return
        info = self.db.verify_supervisor(username, password)
        if info is None:
            self._login_failed(conn, "Sai tài khoản hoặc mật khẩu giám thị.")
            return
        conn.login_fails = 0
        with self._lock:
            conn.role = "supervisor"
            conn.user_id = username
            conn.display_name = str(info["full_name"])
        with self._room_lock:
            out = handle_join(self._room, conn.conn_id, username, conn.display_name, "supervisor", None)
        self._room_dispatch(out)
        conn.send(_msg(
            "LOGIN_OK",
            ok=True,
            role="supervisor",
            username=username,
            full_name=conn.display_name,
            server_time=self.clock(),
            sessions=self.db.list_sessions(),
            bank_count=self.db.count_bank_questions(),
            bank_breakdown=self.db.get_bank_chapter_level_counts(),
        ))
        logger.info("Giám thị %s đăng nhập từ %s", username, conn.ip)

    # ================================================================ trạng thái lượt thi
    def _get_runtime(self, attempt: dict[str, Any]) -> dict[str, Any]:
        aid = str(attempt["attempt_id"])
        with self._lock:
            rt = self._attempts.get(aid)
            if rt is not None:
                return rt
        saved, seqs, review = self.db.get_saved_answers(aid)
        new_rt = {
            "attempt_id": aid,
            "mssv": str(attempt["mssv"]),
            "session_id": str(attempt["session_id"]),
            "status": str(attempt["status"]),
            "seed": int(attempt.get("shuffle_seed") or 0),
            "end_time": float(attempt.get("end_time") or 0.0),
            "extra_sec": int(attempt.get("extra_sec") or 0),
            "deadline": attempt_deadline(attempt),
            "answers": saved,
            "seqs": seqs,
            "review": set(review),
            "final": False,
            "retry_at": 0.0,
            "lock": threading.RLock(),
        }
        with self._lock:
            return self._attempts.setdefault(aid, new_rt)

    def _get_questions(self, session_id: str) -> list[dict[str, Any]]:
        with self._lock:
            cached = self._questions.get(session_id)
        if cached is None:
            cached = self.db.get_session_questions_public(session_id)
            with self._lock:
                self._questions[session_id] = cached
        return cached

    def _time_payload(self, rt: dict[str, Any], reason: str, **extra: Any) -> dict[str, Any]:
        now = self.clock()
        remaining = max(0, int(float(rt["deadline"]) - now))
        return _msg(
            "TIME",
            attempt_id=rt["attempt_id"],
            server_time=now,
            deadline=rt["deadline"],
            remaining_sec=remaining,
            remaining=remaining,
            extra_sec=rt["extra_sec"],
            reason=reason,
            **extra,
        )

    def _send_time(self, conn: ClientConn, reason: str) -> None:
        with self._lock:
            rt = self._attempts.get(conn.attempt_id or "")
        if rt is None or rt["final"]:
            conn.send(_err(ERR_EXAM_LOCKED, "Lượt thi đã kết thúc.", "TIME"))
            return
        conn.send(self._time_payload(rt, reason))

    def _attach_student_review(self, result: dict[str, Any], attempt_id: str, session_id: str) -> dict[str, Any]:
        """Chỉ đính kèm đáp án/chi tiết chấm khi ca thi cho phép xem lại."""
        result = dict(result)
        # Chi tiết chấm nội bộ từ handle_submit không được gửi mặc định ra client.
        result.pop("details", None)
        try:
            session = self.db.get_session_info(session_id) or {}
            allowed = bool(session.get("review_enabled", 0))
            result["review_allowed"] = allowed
            if not allowed:
                result.pop("review", None)
                return result

            records = self.db.get_attempt_review_data(attempt_id, session_id)
            questions = [
                {
                    "qid": item["qid"],
                    "q_type": item["q_type"],
                    "correct": item["correct"],
                    "points": item["points"],
                    "weights": item["weights"],
                }
                for item in records
            ]
            saved = {item["qid"]: item["selected"] for item in records}
            graded = grade_attempt(questions, saved)
            grade_by_qid = {item["qid"]: item for item in graded.get("details", [])}

            review_items: list[dict[str, Any]] = []
            for item in records:
                detail = grade_by_qid.get(item["qid"], {})
                selected = set(item["selected"])
                raw_options = item.get("options") or {}
                if isinstance(raw_options, dict):
                    option_items = list(raw_options.items())
                elif isinstance(raw_options, list):
                    option_items = [(str(index + 1), value) for index, value in enumerate(raw_options)]
                else:
                    option_items = []

                option_details = []
                for key, label in option_items:
                    key_text = str(key)
                    is_selected = key_text in selected
                    is_correct = key_text in set(item["correct"])
                    weight = float((item.get("weights") or {}).get(key_text, 0.0))
                    option_details.append({
                        "key": key_text,
                        "text": str(label),
                        "selected": is_selected,
                        "correct": is_correct,
                        "points_delta": (
                            round(float(item["points"]) * weight, 4)
                            if is_selected and item.get("weights")
                            else 0.0
                        ),
                    })

                review_items.append({
                    "qid": item["qid"],
                    "content": item["content"],
                    "q_type": item["q_type"],
                    "options": option_details,
                    "selected": item["selected"],
                    "correct": item["correct"],
                    "earned": float(detail.get("earned", 0.0)),
                    "max_points": float(detail.get("max_points", item["points"])),
                    "is_correct": bool(detail.get("is_correct", False)),
                    "weights": item.get("weights") or {},
                })

            result["review"] = review_items
            return result
        except Exception:
            # Lỗi tạo phần xem lại không được làm mất phản hồi nộp bài/điểm đã lưu.
            logger.exception("Không thể tạo dữ liệu xem lại cho attempt=%s", attempt_id)
            result["review_allowed"] = False
            result.pop("review", None)
            return result

    def _finalize(self, rt: dict[str, Any], reason: str, note: str = "") -> dict[str, Any] | None:
        """Thu bài cưỡng chế (TIMEOUT/KICK) qua handle_force_submit của TV5, báo thí sinh & giám thị."""
        with rt["lock"]:
            if rt["final"]:
                return None
            res = handle_force_submit(self.db, rt["attempt_id"], reason, now_ts=self.clock())
            if not res.get("ok"):
                rt["retry_at"] = self.clock() + 5.0
                logger.error("Thu bài %s (%s) thất bại: %s", rt["attempt_id"], reason, res.get("message"))
                return res
            rt["final"] = True
            rt["status"] = res.get("status", reason)
        with self._lock:
            self._attempts.pop(rt["attempt_id"], None)
        if note:
            res = {**res, "message": note}
        res = self._attach_student_review(res, rt["attempt_id"], rt["session_id"])
        conn = self._conn_of_attempt(rt)
        if conn is not None:
            with self._room_lock:
                set_client_attempt_status(self._room, conn.conn_id, str(res.get("status") or reason))
            conn.send(res)
        label = "Hết giờ - tự thu bài" if reason == "TIMEOUT" else "Bị đình chỉ (KICK)"
        logger.info("%s: %s/%s điểm=%s", label, rt["session_id"], rt["mssv"], res.get("score"))
        self._notify_supervisors(
            reason, f"{rt['mssv']}: {label}, điểm {res.get('score')}",
            session_id=rt["session_id"], mssv=rt["mssv"], score=res.get("score"),
        )
        return res

    # ================================================================ SAVE / SUBMIT (ghép TV4, TV5)
    def _persist_answer(self, attempt_id: str, qid: Any, selected: list[str], review: bool, seq: int, ts: float) -> None:
        self.db.save_answer(attempt_id, qid, selected, review, seq, ts)

    def _handle_save(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        with self._lock:
            rt = self._attempts.get(conn.attempt_id or "")
        if rt is None or rt["final"]:
            conn.send(_err(ERR_EXAM_LOCKED, "Bài thi đã nộp hoặc đã hết giờ.", "SAVE"))
            return
        raw_qid = msg.get("qid")
        if raw_qid is not None and str(raw_qid).strip() != "":
            valid_qids = {int(q["qid"]) for q in self._get_questions(rt["session_id"])}
            try:
                qid_ok = int(raw_qid) in valid_qids
            except (TypeError, ValueError):
                qid_ok = False
            if not qid_ok:
                conn.send(_err(ERR_NOT_FOUND, f"Câu hỏi {raw_qid} không thuộc đề của ca.", "SAVE", qid=raw_qid))
                return
        with rt["lock"]:
            resp = handle_save_answer(rt, msg, self.clock(), persist_fn=self._persist_answer)
            timed_out = rt["status"] == "TIMEOUT" and not rt["final"]
        conn.send(resp)
        if timed_out:
            self._finalize(rt, "TIMEOUT")

    def _handle_submit(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        req_aid = str(msg.get("attempt_id") or "").strip()
        if req_aid and req_aid != conn.attempt_id:
            conn.send(_err(ERR_OUT_OF_SEQUENCE, "attempt_id không khớp phiên đăng nhập.", "SUBMIT"))
            return
        with self._lock:
            rt = self._attempts.get(conn.attempt_id or "")
        if rt is None:
            conn.send(_err(ERR_EXAM_LOCKED, "Bài thi đã được nộp hoặc thu trước đó.", "SUBMIT"))
            return
        with rt["lock"]:
            res = handle_submit(self.db, rt["attempt_id"], now_ts=self.clock())
            if res.get("ok"):
                rt["final"] = True
                rt["status"] = res.get("status", "SUBMITTED")
        if res.get("ok"):
            with self._lock:
                self._attempts.pop(rt["attempt_id"], None)
            with self._room_lock:
                set_client_attempt_status(self._room, conn.conn_id, str(res.get("status") or "SUBMITTED"))
            self._notify_supervisors(
                "SUBMITTED", f"{rt['mssv']} đã nộp bài, điểm {res.get('score')}",
                session_id=rt["session_id"], mssv=rt["mssv"], score=res.get("score"),
            )
            res = self._attach_student_review(res, rt["attempt_id"], rt["session_id"])
        conn.send(res)

    # ================================================================ GIÁM THỊ
    def _resolve_target(self, conn: ClientConn, msg: dict[str, Any]) -> tuple[dict[str, Any] | None, str]:
        aid = str(msg.get("attempt_id") or "").strip()
        if aid:
            att = self.db.get_attempt(aid)
            return att, aid
        mssv = str(msg.get("mssv") or "").strip()
        session_id = str(msg.get("session_id") or conn.monitor_session or "").strip()
        if not mssv or not session_id:
            return None, ""
        att = self.db.find_attempt(session_id, mssv)
        return att, f"{session_id}/{mssv}"

    def build_monitor(self, session_id: str) -> dict[str, Any]:
        now = self.clock()
        sess = self.db.get_session_info(session_id) or {}
        rows_out: list[dict[str, Any]] = []
        summary = {"total": 0, "online": 0, "in_progress": 0, "submitted": 0, "timeout": 0, "kicked": 0}
        for r in self.db.get_monitor_rows(session_id):
            with self._lock:
                cid = self._online.get((session_id, r["mssv"]))
                c = self._conns.get(cid) if cid else None
                rt = self._attempts.get(r["attempt_id"])
            status = str(r["status"]).upper()
            deadline = float(rt["deadline"]) if rt else attempt_deadline(r)
            remaining = max(0, int(deadline - now)) if status == ACTIVE_ATTEMPT_STATUS else 0
            rows_out.append({
                "attempt_id": r["attempt_id"],
                "mssv": r["mssv"],
                "full_name": r["full_name"],
                "status": status,
                "online": c is not None,
                "ip": c.ip if c else "",
                "answered": int(r["answered"]),
                "total": int(r["total"]),
                "remaining_sec": remaining,
                "deadline": deadline,
                "extra_sec": int(r["extra_sec"]),
                "score": r["score"],
                "reason": r["submit_reason"] or "",
            })
            summary["total"] += 1
            summary["online"] += 1 if c is not None else 0
            if status == ACTIVE_ATTEMPT_STATUS:
                summary["in_progress"] += 1
            elif status == "SUBMITTED":
                summary["submitted"] += 1
            elif status == "TIMEOUT":
                summary["timeout"] += 1
            elif status == "KICKED":
                summary["kicked"] += 1
        return _msg(
            "MONITOR_DATA",
            session_id=session_id,
            session_title=sess.get("title", ""),
            session_status=sess.get("status", ""),
            scheduled_start=sess.get("scheduled_start"),
            lock_ip=bool(sess.get("lock_ip")),
            server_time=now,
            summary=summary,
            rows=rows_out,
        )

    def _handle_monitor(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        session_id = str(msg.get("session_id") or "").strip()
        if not session_id or self.db.get_session_info(session_id) is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "MONITOR"))
            return
        if msg.get("subscribe", True):
            conn.monitor_session = session_id
        elif conn.monitor_session == session_id:
            conn.monitor_session = None
        conn.send(self.build_monitor(session_id))

    def _parse_extend_seconds(self, msg: dict[str, Any]) -> int | None:
        try:
            if msg.get("seconds") is not None:
                return int(msg["seconds"])
            if msg.get("minutes") is not None:
                return int(round(float(msg["minutes"]) * 60))
        except (TypeError, ValueError):
            return None
        return None

    def _handle_extend(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        seconds = self._parse_extend_seconds(msg)
        if seconds is None or seconds <= 0:
            conn.send(_err(ERR_BAD_FORMAT, "Thời gian gia hạn phải là số dương (minutes hoặc seconds).", "EXTEND"))
            return
        if seconds > MAX_EXTEND_SEC:
            conn.send(_err(ERR_LIMIT_EXCEEDED, f"Mỗi lần chỉ gia hạn tối đa {MAX_EXTEND_SEC // 60} phút.", "EXTEND"))
            return

        scope_all = bool(msg.get("all")) or str(msg.get("scope") or "").upper() == "SESSION"
        session_id = str(msg.get("session_id") or conn.monitor_session or "").strip()
        if scope_all:
            if not session_id or self.db.get_session_info(session_id) is None:
                conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "EXTEND"))
                return
            targets = self.db.list_active_attempts(session_id)
        else:
            att, label = self._resolve_target(conn, msg)
            if att is None:
                conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy lượt thi '{label or '?'}'.", "EXTEND"))
                return
            if str(att["status"]).upper() != ACTIVE_ATTEMPT_STATUS:
                conn.send(_err(ERR_EXAM_LOCKED, f"{att['mssv']} đã kết thúc bài ({att['status']}), không thể gia hạn.", "EXTEND"))
                return
            targets = [att]
            session_id = str(att["session_id"])

        done: list[str] = []
        failed: list[str] = []
        reason_text = str(msg.get("reason") or "").strip()
        for att in targets:
            rt = self._get_runtime(att)
            with rt["lock"]:
                updated = None if rt["final"] else self.db.add_extra_time(rt["attempt_id"], seconds)
                if updated is None:
                    failed.append(rt["mssv"])
                    continue
                rt["extra_sec"] = int(updated.get("extra_sec") or 0)
                rt["deadline"] = attempt_deadline(updated)
            done.append(rt["mssv"])
            student = self._conn_of_attempt(rt)
            if student is not None:
                student.send(self._time_payload(rt, "EXTEND", added_sec=seconds))
                note = f"Giám thị đã gia hạn thêm {seconds // 60} phút {seconds % 60} giây."
                student.send(_msg("NOTICE", message=note + (f" Lý do: {reason_text}" if reason_text else "")))

        logger.info("EXTEND bởi %s: +%ds cho %d lượt (%s)", conn.user_id, seconds, len(done), session_id)
        conn.send(_msg(
            "EXTENDED",
            ok=True,
            session_id=session_id,
            added_sec=seconds,
            count=len(done),
            targets=done,
            failed=failed,
            scope="SESSION" if scope_all else "STUDENT",
        ))
        self._notify_supervisors(
            "EXTEND", f"{conn.user_id} gia hạn +{seconds}s cho {len(done)} thí sinh",
            session_id=session_id, targets=done,
        )

    def _handle_kick(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        att, label = self._resolve_target(conn, msg)
        if att is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy lượt thi '{label or '?'}'.", "KICK"))
            return
        if str(att["status"]).upper() != ACTIVE_ATTEMPT_STATUS:
            conn.send(_err(ERR_EXAM_LOCKED, f"{att['mssv']} đã kết thúc bài ({att['status']}).", "KICK"))
            return
        reason_text = str(msg.get("reason") or "Vi phạm quy chế thi").strip()[:200]
        rt = self._get_runtime(att)
        student = self._conn_of_attempt(rt)
        if student is not None:
            student.send(_msg("NOTICE", message=f"Bạn đã bị giám thị đình chỉ thi. Lý do: {reason_text}"))
        res = self._finalize(rt, "KICK", note=f"Bị đình chỉ thi: {reason_text}")
        if res is None or not res.get("ok"):
            conn.send(_err(ERR_EXAM_LOCKED, f"Không thể KICK {att['mssv']} (đã nộp hoặc lỗi dữ liệu).", "KICK"))
            return
        if student is not None:
            student.close_after_flush()
        logger.warning("KICK bởi %s: %s/%s - %s", conn.user_id, rt["session_id"], rt["mssv"], reason_text)
        conn.send(_msg(
            "KICKED",
            ok=True,
            attempt_id=rt["attempt_id"],
            session_id=rt["session_id"],
            mssv=rt["mssv"],
            status=res.get("status"),
            score=res.get("score"),
            reason=reason_text,
            was_online=student is not None,
        ))

    def _handle_session_ctrl(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        session_id = str(msg.get("session_id") or "").strip()
        action = str(msg.get("action") or "").strip().upper()
        if action in {"LOCK_IP", "UNLOCK_IP"}:
            lock_flag = action == "LOCK_IP"
            info = self.db.set_session_lock_ip(session_id, lock_flag)
            if info is None:
                conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "SESSION_CTRL"))
                return
            conn.send(_msg(
                "SESSION_STATUS",
                ok=True,
                session_id=session_id,
                status=info.get("status"),
                lock_ip=bool(info.get("lock_ip")),
                collected=0,
            ))
            self._notify_supervisors(
                "SESSION_CTRL",
                f"{conn.user_id}: ca {session_id} -> {'Khóa IP theo máy' if lock_flag else 'Cho phép đổi máy tự do'}",
                session_id=session_id,
            )
            return

        status_map = {"OPEN": "RUNNING", "START": "RUNNING", "CLOSE": "CLOSED", "STOP": "CLOSED", "WAIT": "WAITING"}
        if action not in status_map:
            conn.send(_err(ERR_BAD_FORMAT, "action phải là OPEN, CLOSE, WAIT, LOCK_IP hoặc UNLOCK_IP.", "SESSION_CTRL"))
            return
        info = self.db.set_session_status(session_id, status_map[action])
        if info is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "SESSION_CTRL"))
            return
        collected = 0
        if status_map[action] == "CLOSED":
            for att in self.db.list_active_attempts(session_id):
                res = self._finalize(self._get_runtime(att), "TIMEOUT", note="Giám thị đã đóng ca thi, hệ thống tự thu bài.")
                collected += 1 if res and res.get("ok") else 0
        conn.send(_msg(
            "SESSION_STATUS",
            ok=True,
            session_id=session_id,
            status=info.get("status"),
            lock_ip=bool(info.get("lock_ip")),
            collected=collected,
        ))
        self._notify_supervisors("SESSION_CTRL", f"{conn.user_id}: ca {session_id} -> {info.get('status')}", session_id=session_id)

    def _handle_list_sessions(self, conn: ClientConn, _msg_in: dict[str, Any]) -> None:
        conn.send(_msg(
            "SESSIONS",
            ok=True,
            sessions=self.db.list_sessions(),
            bank_count=self.db.count_bank_questions(),
            bank_breakdown=self.db.get_bank_chapter_level_counts(),
            server_time=self.clock(),
        ))

    def _handle_set_review(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        session_id = str(msg.get("session_id") or "").strip()
        raw_enabled = msg.get("review_enabled")
        if not session_id:
            conn.send(_err(ERR_BAD_FORMAT, "Thiếu mã ca thi.", "SET_REVIEW"))
            return
        if not isinstance(raw_enabled, (bool, int)) or raw_enabled not in (0, 1, False, True):
            conn.send(_err(ERR_BAD_FORMAT, "Giá trị quyền xem lại không hợp lệ.", "SET_REVIEW"))
            return
        updated = self.db.set_session_review_enabled(session_id, bool(raw_enabled))
        if updated is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "SET_REVIEW"))
            return
        enabled = bool(updated.get("review_enabled", 0))
        conn.send(_msg(
            "SESSION_REVIEW_UPDATED",
            ok=True,
            session_id=session_id,
            review_enabled=enabled,
        ))
        self._notify_supervisors(
            "SET_REVIEW",
            f"{conn.user_id} {'bật' if enabled else 'tắt'} quyền xem lại bài cho ca {session_id}",
            session_id=session_id,
            review_enabled=enabled,
        )

    def _handle_results(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        conn.send(build_results_payload(self.db, str(msg.get("session_id") or "")))

    def _handle_export(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        session_id = str(msg.get("session_id") or "").strip()
        safe_sid = "".join(ch for ch in session_id if ch.isalnum() or ch in "-_") or "ca"
        out = self.export_dir / f"bao_cao_{safe_sid}_{time.strftime('%Y%m%d_%H%M%S')}.csv"
        res = export_full_report_csv(self.db, session_id, out)
        res.pop("csv_content", None)  # tránh vượt MAX_LINE; giám thị mở file trên máy Server
        conn.send(res)

    def _invalidate_questions(self, session_id: str) -> None:
        with self._lock:
            self._questions.pop(session_id, None)

    @staticmethod
    def _parse_scheduled_start(raw: Any) -> float | None:
        if raw is None or str(raw).strip() == "":
            return None
        if isinstance(raw, (int, float)):
            return float(raw)
        txt = str(raw).strip()
        try:
            return float(txt)
        except ValueError:
            pass
        for fmt in ("%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M", "%d/%m/%Y %H:%M"):
            try:
                return dt.datetime.strptime(txt, fmt).timestamp()
            except ValueError:
                continue
        raise ValueError("Giờ bắt đầu phải theo định dạng YYYY-MM-DD HH:MM hoặc timestamp.")

    def _handle_create_session(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        session_id = str(msg.get("session_id") or "").strip()
        title = str(msg.get("title") or "").strip()
        password = msg.get("pass") if msg.get("pass") is not None else msg.get("password")
        status = str(msg.get("status") or "WAITING").strip().upper()
        lock_ip = bool(msg.get("lock_ip", False))
        review_enabled = bool(msg.get("review_enabled", False))
        if not session_id or len(session_id) > 32 or not session_id.replace("_", "").replace("-", "").isalnum():
            conn.send(_err(ERR_BAD_FORMAT, "Mã ca thi không hợp lệ (chỉ gồm chữ, số, '-', '_').", "CREATE_SESSION"))
            return
        if session_id.upper() == BANK_SESSION_ID:
            conn.send(_err(ERR_BAD_FORMAT, "Mã 'BANK' dành riêng cho ngân hàng câu hỏi.", "CREATE_SESSION"))
            return
        if not title:
            conn.send(_err(ERR_BAD_FORMAT, "Tên ca thi không được để trống.", "CREATE_SESSION"))
            return
        if not isinstance(password, str) or not password:
            conn.send(_err(ERR_BAD_FORMAT, "Mật khẩu ca thi không được để trống.", "CREATE_SESSION"))
            return
        try:
            scheduled_start = self._parse_scheduled_start(msg.get("scheduled_start"))
        except ValueError as exc:
            conn.send(_err(ERR_BAD_FORMAT, str(exc), "CREATE_SESSION"))
            return
        try:
            if msg.get("duration_sec") is not None:
                duration_sec = int(msg["duration_sec"])
            elif msg.get("duration_min") is not None:
                duration_sec = int(round(float(msg["duration_min"]) * 60))
            else:
                duration_sec = 0
        except (TypeError, ValueError):
            duration_sec = 0
        if duration_sec <= 0:
            conn.send(_err(ERR_BAD_FORMAT, "Thời lượng ca thi phải > 0.", "CREATE_SESSION"))
            return
        is_new_session = self.db.get_session_info(session_id) is None
        try:
            self.db.create_session(
                session_id,
                title,
                password,
                duration_sec,
                status,
                scheduled_start=scheduled_start,
                lock_ip=lock_ip,
                review_enabled=review_enabled,
            )
        except ValueError as exc:
            conn.send(_err(ERR_BAD_FORMAT, str(exc), "CREATE_SESSION"))
            return
        if is_new_session:
            self.db.clear_question_bank()
        bank_count = self.db.count_bank_questions()
        bank_breakdown = self.db.get_bank_chapter_level_counts()
        logger.info(
            "Giám thị %s tạo/cập nhật ca %s (%ds, %s, lock_ip=%s, bank=%d)",
            conn.user_id, session_id, duration_sec, status, lock_ip, bank_count,
        )
        conn.send(_msg(
            "SESSION_CREATED",
            ok=True,
            session_id=session_id,
            title=title,
            duration_sec=duration_sec,
            scheduled_start=scheduled_start,
            lock_ip=lock_ip,
            review_enabled=review_enabled,
            status=status,
            sessions=self.db.list_sessions(),
            bank_count=bank_count,
            bank_breakdown=bank_breakdown,
        ))
        self._notify_supervisors(
            "CREATE_SESSION",
            f"{conn.user_id} tạo/cập nhật ca {session_id} ({status})",
            session_id=session_id,
            bank_count=bank_count,
        )

    def _safe_server_import_path(self, raw_path: str) -> Path:
        raw = Path(raw_path)
        if ".." in raw.parts:
            raise ValueError("Đường dẫn tệp không được chứa '..'.")
        resolved = (raw if raw.is_absolute() else (BASE_DIR / raw)).resolve()
        allowed_roots = (BASE_DIR.resolve(), DATA_DIR.resolve())
        if not any(resolved.is_relative_to(root) for root in allowed_roots):
            raise ValueError("Đường dẫn tệp trên Server chỉ được nằm trong thư mục dự án/data.")
        return resolved

    def _handle_import_questions(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        raw_sid = str(msg.get("session_id") or BANK_SESSION_ID).strip()
        session_id = BANK_SESSION_ID if not raw_sid or raw_sid.upper() == BANK_SESSION_ID else raw_sid
        if session_id != BANK_SESSION_ID and self.db.get_session_info(session_id) is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "IMPORT_QUESTIONS"))
            return

        if session_id == BANK_SESSION_ID and msg.get("clear_bank"):
            self.db.clear_question_bank()

        content = msg.get("content")
        file_path = str(msg.get("file_path") or "").strip()
        filename = str(msg.get("filename") or file_path or "").strip()

        try:
            if isinstance(content, str) and content.strip():
                ext = Path(filename).suffix.lower() if filename else str(msg.get("ext") or "").lower()
                warnings: list[str] = []
                if ext == ".gift":
                    report = parse_gift_with_report(content)
                    parsed = report["questions"]
                    warnings = list(report.get("skipped") or [])
                elif ext == ".csv":
                    parsed = parse_csv(content)
                else:
                    conn.send(_err(ERR_BAD_FORMAT, "Chỉ hỗ trợ định dạng .gift hoặc .csv.", "IMPORT_QUESTIONS"))
                    return
                if session_id == BANK_SESSION_ID:
                    inserted_ids = self.db.add_bank_questions(parsed)
                else:
                    inserted_ids = self.db.add_questions_batch(session_id, parsed)
                res = {
                    "total": len(parsed),
                    "imported": len(inserted_ids),
                    "failed": len(parsed) - len(inserted_ids),
                    "skipped": len(warnings),
                    "warnings": warnings,
                    "question_ids": inserted_ids,
                }
            elif file_path:
                safe_path = self._safe_server_import_path(file_path)
                res = import_questions(self.db, session_id, safe_path)
            else:
                conn.send(_err(ERR_BAD_FORMAT, "Thiếu nội dung hoặc đường dẫn tệp .gift/.csv.", "IMPORT_QUESTIONS"))
                return
        except (QuestionImportError, GiftParseError, CSVImportError) as exc:
            conn.send(_err(ERR_BAD_FORMAT, str(exc), "IMPORT_QUESTIONS"))
            return
        except ValueError as exc:
            conn.send(_err(ERR_PERMISSION, str(exc), "IMPORT_QUESTIONS"))
            return
        except Exception as exc:
            conn.send(_err(ERR_BAD_FORMAT, f"Lỗi import câu hỏi: {exc}", "IMPORT_QUESTIONS"))
            return

        if session_id != BANK_SESSION_ID:
            self._invalidate_questions(session_id)
        total_now = self.db.count_questions(session_id)
        summary = self.db.get_chapter_level_counts(session_id)
        bank_count = self.db.count_bank_questions()
        bank_breakdown = self.db.get_bank_chapter_level_counts()
        logger.info(
            "IMPORT_QUESTIONS bởi %s vào %s: +%d câu (bỏ qua %d, tổng %d)",
            conn.user_id, session_id, res["imported"], res.get("skipped", 0), total_now,
        )
        conn.send(_msg(
            "QUESTIONS_IMPORTED",
            ok=True,
            session_id=session_id,
            imported=res["imported"],
            total=res["total"],
            failed=res["failed"],
            skipped=res.get("skipped", 0),
            warnings=res.get("warnings") or [],
            question_count=total_now,
            breakdown=summary,
            bank_count=bank_count,
            bank_breakdown=bank_breakdown,
        ))
        self._notify_supervisors(
            "IMPORT_QUESTIONS",
            f"{conn.user_id} đã nhập {res['imported']} câu hỏi vào {session_id}",
            session_id=session_id,
        )

    def _handle_question_summary(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        raw_sid = str(msg.get("session_id") or conn.monitor_session or BANK_SESSION_ID).strip()
        session_id = BANK_SESSION_ID if raw_sid.upper() == BANK_SESSION_ID else raw_sid
        if session_id != BANK_SESSION_ID and (not session_id or self.db.get_session_info(session_id) is None):
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "QUESTION_SUMMARY"))
            return
        conn.send(_msg(
            "QUESTION_SUMMARY_DATA",
            ok=True,
            session_id=session_id,
            question_count=self.db.count_questions(session_id),
            attempt_count=0 if session_id == BANK_SESSION_ID else self.db.count_attempts(session_id),
            breakdown=self.db.get_chapter_level_counts(session_id),
            bank_count=self.db.count_bank_questions(),
            bank_breakdown=self.db.get_bank_chapter_level_counts(),
        ))

    def _handle_bank_summary(self, conn: ClientConn, _msg_in: dict[str, Any]) -> None:
        conn.send(_msg(
            "BANK_SUMMARY_DATA",
            ok=True,
            bank_count=self.db.count_bank_questions(),
            breakdown=self.db.get_bank_chapter_level_counts(),
        ))

    def _handle_generate_exam(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        target_sid = str(msg.get("session_id") or conn.monitor_session or "").strip()
        raw_source = str(msg.get("source_session_id") or BANK_SESSION_ID).strip()
        source_sid = BANK_SESSION_ID if not raw_source or raw_source.upper() == BANK_SESSION_ID else raw_source
        matrix = msg.get("matrix")
        if matrix is None and msg.get("count") is not None:
            try:
                cnt_val = int(msg["count"])
            except (TypeError, ValueError):
                cnt_val = 0
            if cnt_val > 0:
                matrix = {"*": {"*": cnt_val}}

        raw_seed = msg.get("seed")
        seed: int | None = None
        if raw_seed is not None and str(raw_seed).strip() != "":
            try:
                seed = int(raw_seed)
            except (TypeError, ValueError):
                conn.send(_err(ERR_BAD_FORMAT, "seed phải là số nguyên.", "GENERATE_EXAM"))
                return

        if not target_sid or target_sid == BANK_SESSION_ID or self.db.get_session_info(target_sid) is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi đích '{target_sid}'.", "GENERATE_EXAM"))
            return
        if source_sid != BANK_SESSION_ID and self.db.get_session_info(source_sid) is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca nguồn '{source_sid}'.", "GENERATE_EXAM"))
            return
        if self.db.count_attempts(target_sid) > 0:
            conn.send(_err(ERR_EXAM_LOCKED, f"Ca {target_sid} đã có thí sinh làm bài, không thể sinh lại đề.", "GENERATE_EXAM"))
            return
        if not isinstance(matrix, dict) or not matrix:
            conn.send(_err(ERR_BAD_FORMAT, "Ma trận đề thi (matrix) không hợp lệ.", "GENERATE_EXAM"))
            return

        try:
            generated = generate_exam_from_database(self.db, source_sid, matrix, seed=seed)
            self.db.replace_session_questions(target_sid, generated["questions"])
        except ExamGenerationError as exc:
            conn.send(_err(ERR_BAD_FORMAT, str(exc), "GENERATE_EXAM"))
            return
        except ValueError as exc:
            conn.send(_err(ERR_EXAM_LOCKED, str(exc), "GENERATE_EXAM"))
            return

        self._invalidate_questions(target_sid)
        total_now = self.db.count_questions(target_sid)
        logger.info("GENERATE_EXAM bởi %s: nguồn %s -> đích %s (%d câu)", conn.user_id, source_sid, target_sid, total_now)
        conn.send(_msg(
            "EXAM_GENERATED",
            ok=True,
            session_id=target_sid,
            source_session_id=source_sid,
            total=generated["total"],
            breakdown=generated["breakdown"],
            question_count=total_now,
        ))
        self._notify_supervisors(
            "GENERATE_EXAM",
            f"{conn.user_id} sinh đề {generated['total']} câu cho ca {target_sid} (từ {source_sid})",
            session_id=target_sid,
        )

    def _handle_allow_switch(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        session_id = str(msg.get("session_id") or conn.monitor_session or "").strip()
        if not session_id or self.db.get_session_info(session_id) is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy ca thi '{session_id}'.", "ALLOW_SWITCH"))
            return
        if msg.get("all"):
            updated = self.db.allow_session_ip_change(session_id)
            conn.send(_msg("SWITCH_ALLOWED", ok=True, session_id=session_id, count=updated, all=True))
            self._notify_supervisors("ALLOW_SWITCH", f"{conn.user_id} mở khóa đổi máy cho {updated} lượt ca {session_id}", session_id=session_id)
            return

        att, label = self._resolve_target(conn, msg)
        if att is None:
            conn.send(_err(ERR_NOT_FOUND, f"Không tìm thấy lượt thi '{label or '?'}'.", "ALLOW_SWITCH"))
            return
        updated_att = self.db.set_attempt_allow_ip_change(att["attempt_id"], True)
        if updated_att is None:
            conn.send(_err(ERR_EXAM_LOCKED, f"{att['mssv']} đã kết thúc bài, không thể cấp phép đổi máy.", "ALLOW_SWITCH"))
            return
        conn.send(_msg("SWITCH_ALLOWED", ok=True, session_id=att["session_id"], mssv=att["mssv"], attempt_id=att["attempt_id"], count=1))
        self._notify_supervisors("ALLOW_SWITCH", f"{conn.user_id} cho phép {att['mssv']} đăng nhập lại từ máy khác", session_id=att["session_id"], mssv=att["mssv"])

    def _handle_list_students(self, conn: ClientConn, _msg_in: dict[str, Any]) -> None:
        conn.send(_msg("STUDENTS_LIST", ok=True, students=self.db.list_students()))

    def _handle_import_students(self, conn: ClientConn, msg: dict[str, Any]) -> None:
        rows_to_add: list[tuple[str, str, str]] = []
        raw_list = msg.get("students")
        csv_text = msg.get("csv_content")

        if isinstance(raw_list, list):
            for item in raw_list:
                if isinstance(item, dict):
                    m = str(item.get("mssv") or "").strip()
                    n = str(item.get("full_name") or item.get("name") or "").strip()
                    c = str(item.get("class_name") or item.get("class") or "").strip()
                    if m:
                        rows_to_add.append((m, n or m, c))
        elif isinstance(csv_text, str) and csv_text.strip():
            lines = [ln.strip() for ln in csv_text.splitlines() if ln.strip()]
            first = lines[0].lower()
            if "mssv" in first and ("," in first or "|" in first):
                delim = "|" if "|" in lines[0] and "," not in lines[0] else ","
                reader = csv.DictReader(lines, delimiter=delim)
                for r in reader:
                    norm_r = {str(k or "").strip().lower(): str(v or "").strip() for k, v in r.items()}
                    m = norm_r.get("mssv", "")
                    n = norm_r.get("full_name") or norm_r.get("hoten") or norm_r.get("name") or ""
                    c = norm_r.get("class_name") or norm_r.get("lop") or norm_r.get("class") or ""
                    if m:
                        rows_to_add.append((m, n or m, c))
            else:
                for ln in lines:
                    delim = "|" if "|" in ln else ","
                    parts = [p.strip() for p in ln.split(delim)]
                    if parts and parts[0]:
                        m = parts[0]
                        n = parts[1] if len(parts) > 1 and parts[1] else m
                        c = parts[2] if len(parts) > 2 else ""
                        rows_to_add.append((m, n, c))

        if not rows_to_add:
            conn.send(_err(ERR_BAD_FORMAT, "Không có dữ liệu thí sinh hợp lệ (cần MSSV, Họ tên, Lớp).", "IMPORT_STUDENTS"))
            return
        count = self.db.import_students_rows(rows_to_add)
        conn.send(_msg("STUDENTS_IMPORTED", ok=True, imported=count, students=self.db.list_students()))
        self._notify_supervisors("IMPORT_STUDENTS", f"{conn.user_id} đã cập nhật {count} thí sinh.")

    # ================================================================ CHAT (ghép TV5)
    def _handle_chat(self, conn: ClientConn, mtype: str, msg: dict[str, Any]) -> None:
        text = msg.get("text") if msg.get("text") is not None else msg.get("message")
        target = msg.get("to") or msg.get("target") or msg.get("target_id")
        with self._room_lock:
            if mtype == "CHAT_PUBLIC":
                out = handle_chat_public(self._room, conn.conn_id, text, msg.get("msg_id"))
            elif mtype == "CHAT_PRIVATE":
                out = handle_chat_private(self._room, conn.conn_id, target, text, msg.get("msg_id"))
            else:
                out = handle_online_list(self._room, conn.conn_id)
        if mtype == "CHAT_PRIVATE" and conn.role == "student":
            for item in out:
                if item.payload.get("code") == ERR_PERMISSION:
                    logger.warning("CHAT_BLOCKED: %s/%s -> @%s", conn.session_id, conn.user_id, target)
                    self._notify_supervisors(
                        "CHAT_BLOCKED",
                        f"Đã chặn {conn.user_id} nhắn riêng tới @{target} khi đang làm bài.",
                        session_id=conn.session_id,
                        mssv=conn.user_id,
                        target=str(target or ""),
                    )
                    break
        self._room_dispatch(out, requester=conn.conn_id)

    def _room_dispatch(self, outbound: list[Any], requester: str | None = None) -> None:
        with self._lock:
            supervisor_ids = {c.conn_id for c in self._conns.values() if c.role == "supervisor"}
        for item in outbound:
            payload = item.payload
            ptype = get_msg_type(payload)
            recipients = list(item.recipients)
            if ptype in PRESENCE_EVENTS:
                # Danh sách online chỉ gửi giám thị (và người chủ động hỏi) để giảm tải O(n²) và giữ riêng tư.
                recipients = [r for r in recipients if r in supervisor_ids or r == requester]
            if ptype in ("CHAT_PUBLIC", "CHAT_PRIVATE"):
                payload = {**payload, "from": payload.get("sender_name"), "message": payload.get("text")}
            for cid in recipients:
                self._send_to(cid, payload)

    # ================================================================ NHỊP SERVER
    def _tick_loop(self) -> None:
        last_time_push = time.monotonic()
        last_monitor_push = 0.0
        while not self._stop.wait(TICK_INTERVAL):
            try:
                self._check_deadlines()
                mono = time.monotonic()
                if mono - last_time_push >= TIME_SYNC_INTERVAL:
                    last_time_push = mono
                    self._push_time_all()
                if mono - last_monitor_push >= MONITOR_PUSH_INTERVAL:
                    last_monitor_push = mono
                    self._check_scheduled_sessions()
                    self._push_monitors()
            except Exception:
                logger.exception("Lỗi trong luồng nhịp Server")

    def _check_scheduled_sessions(self) -> None:
        now = self.clock()
        for sess in self.db.list_sessions():
            sched = sess.get("scheduled_start")
            if sess.get("status") == "WAITING" and sched is not None and now >= float(sched):
                self.db.set_session_status(sess["session_id"], "RUNNING")
                self._notify_supervisors(
                    "SESSION_CTRL",
                    f"Ca {sess['session_id']} đã tự động mở theo lịch bắt đầu.",
                    session_id=sess["session_id"],
                )

    def _check_deadlines(self) -> None:
        now = self.clock()
        with self._lock:
            due = [
                rt for rt in self._attempts.values()
                if not rt["final"] and now > float(rt["deadline"]) and now >= float(rt["retry_at"])
            ]
        for rt in due:
            self._finalize(rt, "TIMEOUT")

    def _push_time_all(self) -> None:
        with self._lock:
            pairs = [
                (c, self._attempts.get(c.attempt_id or ""))
                for c in self._conns.values() if c.role == "student"
            ]
        for conn, rt in pairs:
            if rt is not None and not rt["final"]:
                conn.send(self._time_payload(rt, "SYNC"))

    def _push_monitors(self) -> None:
        cache: dict[str, dict[str, Any]] = {}
        for sup in self._supervisors():
            sid = sup.monitor_session
            if not sid:
                continue
            if sid not in cache:
                cache[sid] = self.build_monitor(sid)
            sup.send(cache[sid])


# ==================================================================== CLI
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="LTM17 Quiz Server lõi (TCP JSON Lines + UDP Discovery)")
    parser.add_argument("--host", default=DEFAULT_SERVER_HOST, help="Địa chỉ bind (mặc định 0.0.0.0)")
    parser.add_argument("--port", "--tcp-port", dest="port", type=int, default=TCP_PORT, help="Cổng TCP (9011)")
    parser.add_argument("--udp-port", type=int, default=UDP_DISCOVER_PORT, help="Cổng UDP DISCOVER (8011)")
    parser.add_argument("--no-udp", action="store_true", help="Tắt dịch vụ UDP Discovery")
    parser.add_argument("--loss", type=float, default=0.0, help="Tỷ lệ rớt gói DISCOVER giả lập")
    parser.add_argument("--reply-loss", type=float, default=0.0, help="Tỷ lệ rớt gói HERE giả lập")
    parser.add_argument("--advertise-host", default=None, help="IP quảng bá trong gói HERE")
    parser.add_argument("--db", default=str(DB_PATH), help="Đường dẫn SQLite (mặc định data/exam.db)")
    parser.add_argument("--max-clients", "--max-client", dest="max_clients", type=int, default=MAX_CLIENTS, help="Số kết nối tối đa")
    parser.add_argument("--init-demo", action="store_true", help="Tạo dữ liệu demo (CA01, CA02, admin/admin123)")
    parser.add_argument("--add-supervisor", nargs=2, metavar=("USER", "PASS"), help="Thêm/đổi mật khẩu giám thị rồi thoát")
    parser.add_argument(
        "--create-session", nargs=4, metavar=("SID", "TITLE", "PASS", "DURATION_SEC"),
        help="Tạo/cập nhật ca thi (trạng thái WAITING) rồi thoát",
    )
    parser.add_argument(
        "--import-questions", nargs=2, metavar=("SID", "FILE_PATH"),
        help="Nhập câu hỏi .gift/.csv vào ca thi rồi thoát",
    )
    parser.add_argument("-v", "--verbose", action="store_true", help="Ghi log chi tiết")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    db = ExamDatabase(args.db)

    if args.add_supervisor:
        db.add_supervisor(args.add_supervisor[0], args.add_supervisor[1])
        print(f"Đã lưu tài khoản giám thị '{args.add_supervisor[0]}' (mật khẩu băm PBKDF2).")
        return 0
    if args.create_session:
        sid, title, pwd, dur = args.create_session
        db.create_session(sid, title, pwd, int(dur), "WAITING")
        print(f"Đã tạo ca {sid} ({int(dur)} giây, trạng thái WAITING). Mở ca từ giao diện giám thị.")
        return 0
    if args.import_questions:
        sid, fpath = args.import_questions
        res = import_questions(db, sid, fpath)
        print(f"Đã nhập {res['imported']}/{res['total']} câu hỏi vào ca {sid}.")
        return 0
    if args.init_demo:
        db.seed_demo_data(DEFAULT_SUPERVISOR_USER, DEFAULT_SUPERVISOR_PASS)
        print("Đã tạo dữ liệu demo:")
        print("  - Ca CA01 (30 phút) & CA02 (2 phút), mật khẩu ca: 123456")
        print(f"  - Giám thị: {DEFAULT_SUPERVISOR_USER} / {DEFAULT_SUPERVISOR_PASS}")
        print("  - Thí sinh: 3120224100, 3120224037, 3120224116, 3120224161, 3120224177, SV001..SV100")

    srv = ExamServer(
        db,
        host=args.host,
        port=args.port,
        udp_port=None if args.no_udp else args.udp_port,
        udp_loss=args.loss,
        udp_reply_loss=args.reply_loss,
        advertise_host=args.advertise_host,
        max_clients=args.max_clients,
    )
    try:
        srv.start()
    except OSError as exc:
        print(f"Không mở được cổng TCP {args.port}: {exc}")
        return 1
    print(f"{SERVER_TITLE} đang chạy tại TCP {args.host}:{srv.port}. Nhấn Ctrl+C để dừng.")
    try:
        srv.wait()
    except KeyboardInterrupt:
        print("\nĐang dừng Server...")
    finally:
        srv.stop()
        db.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
# --- KẾT THÚC PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) ---
