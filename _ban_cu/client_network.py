"""Lớp mạng phía Client cho LTM17 (tách biệt khỏi giao diện Tkinter).

Kế thừa cách tách luồng mạng & hàng đợi từ Bài tập 7, bổ sung:
- UDP Broadcast DISCOVER/HERE trên cổng 8011 (thử lại tối đa 3 lần, timeout tăng dần).
- Nhập IP/host dự phòng thủ công khi không dò được qua broadcast.
- Kết nối TCP JSON Lines (create_connection) tới cổng 9011, heartbeat PING/PONG mỗi 10 giây.
- Reconnect lớp mạng có giới hạn khi đứt kết nối, QUIT và dọn tài nguyên 1 lần.
- Hỗ trợ cờ --selftest chạy kiểm thử lớp mạng không cần màn hình.

Lệnh chạy tham khảo:
    python client_network.py --host 127.0.0.1 --port 9011 --udp-port 8011 --selftest
"""

from __future__ import annotations

import argparse
import ipaddress
import logging
import queue
import socket
import sys
import threading
import time
import uuid
from typing import Any, Callable

from config import (
    CONNECT_TIMEOUT,
    DEFAULT_CLIENT_HOST,
    DISCOVER_BACKOFF,
    DISCOVER_MAX_RETRIES,
    DISCOVER_TIMEOUT,
    ERR_BAD_FORMAT,
    IO_TIMEOUT,
    PING_DEAD_TIMEOUT,
    PING_INTERVAL,
    RECONNECT_BASE_DELAY,
    RECONNECT_MAX_ATTEMPTS,
    RECONNECT_MAX_DELAY,
    TCP_PORT,
    UDP_DISCOVER_PORT,
)
from protocol import (
    LineBuffer,
    ProtocolError,
    build_error,
    get_msg_type,
    recv_dgram,
    recv_line,
    send_dgram,
    send_line,
)

logger = logging.getLogger("client_network")

EVT_DISCONNECTED = "_NET_DISCONNECTED"
EVT_RECONNECTED = "_NET_RECONNECTED"
EVT_RECONNECT_FAILED = "_NET_RECONNECT_FAILED"


def validate_host(host: str) -> str:
    """Kiểm tra tính hợp lệ của địa chỉ IPv4/IPv6 hoặc tên máy chủ."""
    cleaned = host.strip()
    if not cleaned:
        raise ValueError("Địa chỉ IP/host không được để trống")
    if any(ch.isspace() or ch in ("|", "/", "\\") for ch in cleaned):
        raise ValueError("Địa chỉ IP/host chứa ký tự không hợp lệ")
    try:
        ipaddress.ip_address(cleaned)
        return cleaned
    except ValueError:
        if len(cleaned) > 253 or cleaned.startswith(".") or cleaned.endswith("."):
            raise ValueError("Tên máy chủ không hợp lệ")
        return cleaned


def discover_server(
    udp_port: int = UDP_DISCOVER_PORT,
    max_retries: int = DISCOVER_MAX_RETRIES,
    base_timeout: float = DISCOVER_TIMEOUT,
    backoff: float = DISCOVER_BACKOFF,
    broadcast_addr: str = "<broadcast>",
) -> dict[str, Any] | None:
    """Gửi UDP Broadcast DISCOVER, chờ HERE và thử lại tối đa max_retries lần."""
    retries = max(1, int(max_retries))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)

        for attempt in range(1, retries + 1):
            req_id = uuid.uuid4().hex[:8]
            wait_sec = float(base_timeout) * (float(backoff) ** (attempt - 1))
            pkt = {
                "type": "DISCOVER",
                "cmd": "DISCOVER",
                "request_id": req_id,
                "ts": round(time.time(), 3),
            }

            try:
                send_dgram(sock, pkt, (broadcast_addr, int(udp_port)))
                logger.info(
                    "Gửi DISCOVER lần %d/%d (req_id=%s, timeout=%.2fs) tới %s:%d",
                    attempt,
                    retries,
                    req_id,
                    wait_sec,
                    broadcast_addr,
                    udp_port,
                )
            except (ProtocolError, OSError) as exc:
                logger.warning("Lỗi gửi DISCOVER lần %d: %s", attempt, exc)
                continue

            deadline = time.monotonic() + wait_sec
            while True:
                left = deadline - time.monotonic()
                if left <= 0:
                    break
                sock.settimeout(left)
                try:
                    reply, from_addr = recv_dgram(sock)
                except TimeoutError:
                    break
                except ProtocolError as exc:
                    logger.debug("Bỏ qua gói UDP phản hồi lỗi định dạng: %s", exc)
                    continue
                except OSError as exc:
                    logger.debug("Lỗi nhận phản hồi UDP: %s", exc)
                    break

                if get_msg_type(reply) != "HERE":
                    continue
                if str(reply.get("request_id", "")) != req_id:
                    continue

                srv_host = str(reply.get("host") or from_addr[0]).strip()
                srv_port = int(reply.get("tcp_port") or TCP_PORT)
                if srv_host:
                    info = {
                        "host": srv_host,
                        "tcp_port": srv_port,
                        "title": str(reply.get("title") or "LTM17 Server"),
                        "request_id": req_id,
                        "from_addr": from_addr,
                    }
                    logger.info("Tìm thấy Server qua UDP: %s:%d", srv_host, srv_port)
                    return info

    logger.warning("Không nhận được phản hồi HERE sau %d lần gửi DISCOVER.", retries)
    return None


def prompt_fallback_server(
    default_host: str = DEFAULT_CLIENT_HOST,
    default_port: int = TCP_PORT,
    input_func: Callable[[str], str] = input,
) -> tuple[str, int]:
    """Nhập IP/host và cổng TCP dự phòng khi không dò được qua UDP Broadcast."""
    while True:
        raw_host = input_func(f"Nhập IP dự phòng của Server [mặc định {default_host}]: ").strip()
        host_val = raw_host or default_host
        try:
            valid_host = validate_host(host_val)
        except ValueError as exc:
            print(f"Địa chỉ không hợp lệ: {exc}. Hãy nhập lại.")
            continue

        raw_port = input_func(f"Nhập cổng TCP [mặc định {default_port}]: ").strip()
        if not raw_port:
            return valid_host, default_port
        try:
            port_val = int(raw_port)
            if not (1 <= port_val <= 65535):
                raise ValueError("Cổng phải nằm trong khoảng 1..65535")
            return valid_host, port_val
        except ValueError as exc:
            print(f"Cổng không hợp lệ: {exc}. Hãy nhập lại.")


class ClientNetworkManager:
    """Quản lý TCP connect, luồng đọc/ghi, PING/PONG 10s, reconnect và QUIT."""

    def __init__(
        self,
        host: str = DEFAULT_CLIENT_HOST,
        port: int = TCP_PORT,
        ping_interval: float = PING_INTERVAL,
        ping_timeout: float = PING_DEAD_TIMEOUT,
        connect_timeout: float = CONNECT_TIMEOUT,
        auto_reconnect: bool = True,
        max_reconnect_attempts: int = RECONNECT_MAX_ATTEMPTS,
        on_reconnect_callback: Callable[[], list[dict[str, Any]] | None] | None = None,
    ) -> None:
        self.host = validate_host(host)
        self.port = int(port)
        self.ping_interval = float(ping_interval)
        self.ping_timeout = float(ping_timeout)
        self.connect_timeout = float(connect_timeout)
        self.auto_reconnect = bool(auto_reconnect)
        self.max_reconnect_attempts = int(max_reconnect_attempts)
        self.on_reconnect_callback = on_reconnect_callback

        self.incoming_queue: queue.Queue[dict[str, Any]] = queue.Queue()
        self._outgoing_queue: queue.Queue[dict[str, Any] | None] = queue.Queue()

        self._sock: socket.socket | None = None
        self._sock_lock = threading.Lock()
        self._state_lock = threading.Lock()

        self._stop_event = threading.Event()
        self._disconnect_event = threading.Event()
        self._closed_once = False
        self._quit_sent = False
        self._last_peer_seen = time.monotonic()
        self._ping_seq = 0

        self._reader_thread: threading.Thread | None = None
        self._writer_thread: threading.Thread | None = None
        self._ping_thread: threading.Thread | None = None
        self._reconnect_thread: threading.Thread | None = None

    @property
    def is_connected(self) -> bool:
        with self._sock_lock:
            return self._sock is not None and not self._stop_event.is_set()

    def connect(self, timeout: float | None = None) -> None:
        """Kết nối TCP tới (self.host, self.port)."""
        eff_timeout = self.connect_timeout if timeout is None else float(timeout)
        try:
            sock = socket.create_connection((self.host, self.port), timeout=eff_timeout)
            sock.settimeout(IO_TIMEOUT)
        except ConnectionRefusedError as exc:
            raise ConnectionRefusedError(
                f"Không thể kết nối tới Server {self.host}:{self.port} (bị từ chối kết nối)"
            ) from exc
        except TimeoutError as exc:
            raise TimeoutError(
                f"Hết thời gian chờ kết nối tới Server {self.host}:{self.port} ({eff_timeout:.1f}s)"
            ) from exc
        except OSError as exc:
            raise OSError(f"Lỗi mạng khi kết nối tới {self.host}:{self.port}: {exc}") from exc

        with self._sock_lock:
            self._sock = sock
        with self._state_lock:
            self._closed_once = False
            self._quit_sent = False
            self._last_peer_seen = time.monotonic()
        self._disconnect_event.clear()

    def start(self) -> None:
        """Khởi chạy các luồng nền đọc, ghi, nhịp tim PING/PONG và reconnect."""
        with self._sock_lock:
            if self._sock is None:
                raise RuntimeError("Cần gọi connect() trước khi start()")

        self._stop_event.clear()

        self._reader_thread = threading.Thread(target=self._reader_loop, name="tcp-reader", daemon=True)
        self._writer_thread = threading.Thread(target=self._writer_loop, name="tcp-writer", daemon=True)
        self._ping_thread = threading.Thread(target=self._ping_loop, name="tcp-ping", daemon=True)

        self._reader_thread.start()
        self._writer_thread.start()
        self._ping_thread.start()

        if self.auto_reconnect:
            self._reconnect_thread = threading.Thread(
                target=self._reconnect_loop, name="tcp-reconnect", daemon=True
            )
            self._reconnect_thread.start()

    def send_message(self, payload: dict[str, Any]) -> None:
        """Đưa gói tin JSON vào hàng đợi gửi đi."""
        if self._stop_event.is_set():
            return
        self._outgoing_queue.put(payload)

    def send_quit(self) -> None:
        """Gửi thông điệp QUIT một lần duy nhất."""
        with self._state_lock:
            if self._quit_sent:
                return
            self._quit_sent = True
        self._outgoing_queue.put({"type": "QUIT", "cmd": "QUIT", "ts": round(time.time(), 3)})

    def close(self, send_quit_first: bool = True) -> None:
        """Đóng kết nối và dọn tài nguyên đúng một lần (idempotent)."""
        with self._state_lock:
            if self._closed_once:
                return
            self._closed_once = True

        if send_quit_first and self.is_connected:
            try:
                self.send_quit()
                time.sleep(0.08)
            except Exception:
                pass

        self._stop_event.set()
        self._outgoing_queue.put(None)

        with self._sock_lock:
            sock = self._sock
            self._sock = None

        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

    def _get_socket(self) -> socket.socket | None:
        with self._sock_lock:
            return self._sock

    def _handle_link_down(self, reason: str) -> None:
        with self._sock_lock:
            sock = self._sock
            self._sock = None

        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        if not self._disconnect_event.is_set():
            self._disconnect_event.set()
            self.incoming_queue.put({"type": EVT_DISCONNECTED, "cmd": EVT_DISCONNECTED, "reason": reason})

    def _reader_loop(self) -> None:
        buf = LineBuffer()
        while not self._stop_event.is_set():
            sock = self._get_socket()
            if sock is None:
                if self._stop_event.wait(timeout=0.2):
                    break
                buf.clear()
                continue

            try:
                msg = recv_line(sock, buf)
            except TimeoutError:
                with self._state_lock:
                    elapsed = time.monotonic() - self._last_peer_seen
                if elapsed > self.ping_timeout:
                    logger.warning("Quá hạn nhịp tim/nhận dữ liệu từ Server (%.1fs)", elapsed)
                    self._handle_link_down("heartbeat_timeout")
                continue
            except ProtocolError as exc:
                logger.warning("Lỗi định dạng khung từ Server: %s", exc)
                self.incoming_queue.put(build_error(ERR_BAD_FORMAT, str(exc)))
                self._handle_link_down("protocol_error")
                continue
            except ConnectionResetError as exc:
                logger.warning("Kết nối bị Server đặt lại (RST): %s", exc)
                self._handle_link_down("connection_reset")
                continue
            except OSError as exc:
                if self._stop_event.is_set():
                    break
                logger.warning("Lỗi socket khi đọc: %s", exc)
                self._handle_link_down("os_error")
                continue

            if msg is None:
                self._handle_link_down("eof")
                continue

            with self._state_lock:
                self._last_peer_seen = time.monotonic()

            if get_msg_type(msg) == "PONG":
                logger.debug("Nhận PONG: %s", msg)
                continue

            self.incoming_queue.put(msg)

    def _writer_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                pkt = self._outgoing_queue.get(timeout=IO_TIMEOUT)
            except queue.Empty:
                continue

            if pkt is None:
                break

            sock = self._get_socket()
            if sock is None:
                continue

            try:
                send_line(sock, pkt)
                if get_msg_type(pkt) == "QUIT":
                    self._handle_link_down("quit_sent")
                    break
            except (ProtocolError, BrokenPipeError, ConnectionResetError, OSError) as exc:
                if self._stop_event.is_set():
                    break
                logger.warning("Lỗi khi gửi dữ liệu qua TCP: %s", exc)
                self._handle_link_down("write_error")

    def _ping_loop(self) -> None:
        last_sent = time.monotonic()
        while not self._stop_event.is_set():
            if self._stop_event.wait(timeout=0.5):
                break
            if not self.is_connected:
                continue
            now = time.monotonic()
            if now - last_sent >= self.ping_interval:
                with self._state_lock:
                    self._ping_seq += 1
                    seq = self._ping_seq
                self.send_message(
                    {
                        "type": "PING",
                        "cmd": "PING",
                        "seq": seq,
                        "ts": round(time.time(), 3),
                    }
                )
                last_sent = now

    def _reconnect_loop(self) -> None:
        while not self._stop_event.is_set():
            if not self._disconnect_event.wait(timeout=0.5):
                continue
            if self._stop_event.is_set():
                break
            with self._state_lock:
                if self._quit_sent:
                    break

            recovered = False
            for attempt in range(1, self.max_reconnect_attempts + 1):
                if self._stop_event.is_set():
                    return
                delay = min(RECONNECT_MAX_DELAY, RECONNECT_BASE_DELAY * (2 ** (attempt - 1)))
                logger.info(
                    "Thử kết nối lại (%d/%d) tới %s:%d sau %.1fs...",
                    attempt,
                    self.max_reconnect_attempts,
                    self.host,
                    self.port,
                    delay,
                )
                if self._stop_event.wait(timeout=delay):
                    return
                try:
                    self.connect(timeout=self.connect_timeout)
                    recovered = True
                    logger.info("Đã kết nối lại thành công tới %s:%d", self.host, self.port)
                    self.incoming_queue.put(
                        {
                            "type": EVT_RECONNECTED,
                            "cmd": EVT_RECONNECTED,
                            "attempt": attempt,
                        }
                    )
                    if self.on_reconnect_callback is not None:
                        retry_pkts = self.on_reconnect_callback() or []
                        for rpkt in retry_pkts:
                            self.send_message(rpkt)
                    break
                except OSError as exc:
                    logger.warning("Kết nối lại lần %d thất bại: %s", attempt, exc)

            if not recovered and not self._stop_event.is_set():
                self.incoming_queue.put(
                    {
                        "type": EVT_RECONNECT_FAILED,
                        "cmd": EVT_RECONNECT_FAILED,
                        "attempts": self.max_reconnect_attempts,
                    }
                )
                self._stop_event.set()
                break


def run_selftest(host: str, port: int, udp_port: int, timeout: float = 4.0) -> int:
    """Chạy kiểm thử lớp mạng không cần giao diện Tkinter (--selftest)."""
    print(f"[SELFTEST] Bắt đầu kiểm tra lớp mạng -> TCP {host}:{port}, UDP {udp_port}")
    found = discover_server(udp_port=udp_port, max_retries=2, base_timeout=0.4)
    target_host = host
    target_port = port
    if found:
        print(f"[SELFTEST] UDP Broadcast nhận HERE từ {found['host']}:{found['tcp_port']}")
        if host == DEFAULT_CLIENT_HOST:
            target_host = str(found["host"])
        if port == TCP_PORT:
            target_port = int(found["tcp_port"])
    else:
        print(f"[SELFTEST] Không nhận HERE qua UDP (nếu chưa bật UDP server), dùng {target_host}:{target_port}")

    mgr = ClientNetworkManager(
        host=target_host,
        port=target_port,
        ping_interval=PING_INTERVAL,
        auto_reconnect=False,
    )
    try:
        mgr.connect(timeout=min(timeout, CONNECT_TIMEOUT))
        mgr.start()
        print(f"[SELFTEST] Kết nối TCP thành công tới {target_host}:{target_port}")

        mgr.send_message({"type": "PING", "cmd": "PING", "seq": 1, "selftest": True})
        deadline = time.monotonic() + min(timeout, 2.0)
        received_any = False
        while time.monotonic() < deadline:
            try:
                evt = mgr.incoming_queue.get(timeout=0.1)
                print(f"[SELFTEST] Nhận sự kiện từ hàng đợi: {evt}")
                received_any = True
                break
            except queue.Empty:
                continue

        if not received_any:
            print("[SELFTEST] Chưa có phản hồi trong thời gian chờ ngắn (kênh TCP vẫn mở).")

        mgr.close(send_quit_first=True)
        print("[SELFTEST] Đóng kết nối và dọn tài nguyên sạch sẽ -> ĐẠT")
        return 0
    except (ConnectionRefusedError, TimeoutError, OSError, ProtocolError, ValueError) as exc:
        print(f"[SELFTEST] Lỗi: {exc}")
        mgr.close(send_quit_first=False)
        return 1


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="LTM17 Client Network Layer")
    parser.add_argument("--host", default=DEFAULT_CLIENT_HOST, help="Địa chỉ Server TCP (mặc định 127.0.0.1)")
    parser.add_argument("--port", type=int, default=TCP_PORT, help="Cổng Server TCP (mặc định 9011)")
    parser.add_argument("--udp-port", type=int, default=UDP_DISCOVER_PORT, help="Cổng UDP DISCOVER (mặc định 8011)")
    parser.add_argument("--no-discover", action="store_true", help="Bỏ qua bước dò UDP Broadcast khi khởi động")
    parser.add_argument("--selftest", action="store_true", help="Chạy kiểm thử lớp mạng không cần màn hình")
    return parser.parse_args()


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    args = parse_args()
    if args.selftest:
        return run_selftest(args.host, args.port, args.udp_port)

    target_host = validate_host(args.host)
    target_port = int(args.port)

    if not args.no_discover:
        info = discover_server(udp_port=args.udp_port)
        if info:
            target_host = str(info["host"])
            target_port = int(info["tcp_port"])
            print(f"Đã tìm thấy Server tại {target_host}:{target_port} ({info['title']})")
        else:
            print("Không tìm thấy Server tự động qua UDP Broadcast.")
            target_host, target_port = prompt_fallback_server(default_host=target_host, default_port=target_port)

    mgr = ClientNetworkManager(host=target_host, port=target_port, auto_reconnect=True)
    try:
        mgr.connect()
        mgr.start()
        print(f"Đã kết nối tới {target_host}:{target_port}. Gõ 'QUIT' hoặc nhấn Ctrl+C để thoát.")
        while True:
            raw = input("> ").strip()
            if not raw:
                continue
            if raw.upper() == "QUIT":
                mgr.close(send_quit_first=True)
                break
            mgr.send_message({"type": "RAW", "cmd": "RAW", "text": raw})
    except (ConnectionRefusedError, TimeoutError, OSError, ValueError) as exc:
        print(f"Lỗi mạng: {exc}")
        return 1
    except (EOFError, KeyboardInterrupt):
        print("\nĐang thoát...")
    finally:
        mgr.close(send_quit_first=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())