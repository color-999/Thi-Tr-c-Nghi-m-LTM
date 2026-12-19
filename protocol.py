"""Đóng khung JSON Lines qua TCP và gửi/nhận datagram JSON qua UDP.

Người thực hiện:
- [TV1 - Hồ Dương Thanh Việt - 3120224177]: Kế thừa nguyên tắc tách dòng bằng \\n
  từ Bài tập 3–7, chuẩn hóa sang JSON Lines UTF-8 cho LTM17; dùng collections.deque
  trong LineBuffer để không làm rơi các gói tin dính nhau trong cùng một lần recv().

Lệnh kiểm tra nhanh:
    python -c "import protocol; print('Protocol OK')"
"""

from __future__ import annotations

from collections import deque
import json
import socket
from typing import Any

from config import MAX_DGRAM, MAX_LINE, RECV_CHUNK


# --- BẮT ĐẦU PHẦN CỦA TV1: HỒ DƯƠNG THANH VIỆT (3120224177) ---
class ProtocolError(ValueError):
    """Ngoại lệ khi dữ liệu giao thức vượt giới hạn, sai UTF-8 hoặc sai định dạng JSON."""


def get_msg_type(msg: dict[str, Any]) -> str:
    """Chuẩn hóa tên loại thông điệp (hỗ trợ cả khóa `type` và `cmd`)."""
    val = msg.get("type")
    if val is None or str(val).strip() == "":
        val = msg.get("cmd")
    return str(val or "").strip().upper()


def build_error(code: str, message: str, **extra: Any) -> dict[str, Any]:
    """Tạo gói tin lỗi chuẩn không kèm traceback."""
    err: dict[str, Any] = {
        "type": "ERROR",
        "cmd": "ERROR",
        "code": code,
        "message": message,
    }
    err.update(extra)
    return err


def encode_line(payload: dict[str, Any]) -> bytes:
    """Chuyển dict thành một dòng JSON UTF-8 kết thúc bằng \\n, kiểm tra MAX_LINE."""
    if not isinstance(payload, dict):
        raise ProtocolError("Thông điệp phải là dict")
    try:
        raw_text = json.dumps(payload, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ProtocolError(f"Không thể mã hóa JSON: {exc}") from exc

    if "\n" in raw_text or "\r" in raw_text:
        raise ProtocolError("Dòng JSON không được chứa ký tự xuống dòng thô")

    data = (raw_text + "\n").encode("utf-8")
    if len(data) > MAX_LINE:
        raise ProtocolError(f"Thông điệp vượt quá MAX_LINE ({len(data)} > {MAX_LINE} byte)")
    return data


def decode_line(line_bytes: bytes) -> dict[str, Any]:
    """Giải mã UTF-8 và parse một dòng JSON (đã bỏ \\n), kiểm tra MAX_LINE."""
    if len(line_bytes) > MAX_LINE:
        raise ProtocolError(f"Dòng vượt quá MAX_LINE ({len(line_bytes)} > {MAX_LINE} byte)")
    cleaned = line_bytes.rstrip(b"\r")
    if not cleaned:
        raise ProtocolError("Dòng thông điệp rỗng")
    try:
        text = cleaned.decode("utf-8")
    except UnicodeDecodeError as exc:
        raise ProtocolError(f"Lỗi giải mã UTF-8: {exc}") from exc
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ProtocolError(f"JSON không hợp lệ: {exc}") from exc
    if not isinstance(obj, dict):
        raise ProtocolError("Thông điệp JSON phải là JSON object")
    return obj


def send_line(sock: socket.socket, payload: dict[str, Any]) -> None:
    """Gửi trọn vẹn một thông điệp JSON Lines qua socket TCP."""
    sock.sendall(encode_line(payload))


class LineBuffer:
    """Bộ đệm gom bytes từ luồng TCP và hàng đợi FIFO các dòng JSON hoàn chỉnh."""

    def __init__(self, max_line: int = MAX_LINE) -> None:
        self.max_line = max_line
        self._buf = bytearray()
        self._ready: deque[dict[str, Any]] = deque()

    def feed(self, chunk: bytes) -> list[dict[str, Any]]:
        """Nạp chunk bytes mới, xếp vào hàng đợi nội bộ và trả về danh sách gói mới tách được."""
        if chunk:
            self._buf.extend(chunk)

        newly_parsed: list[dict[str, Any]] = []
        while True:
            nl_idx = self._buf.find(b"\n")
            if nl_idx == -1:
                if len(self._buf) > self.max_line:
                    self._buf.clear()
                    raise ProtocolError(f"Dòng chưa kết thúc vượt quá {self.max_line} byte")
                break

            line_raw = bytes(self._buf[:nl_idx])
            del self._buf[: nl_idx + 1]

            if len(line_raw) > self.max_line:
                raise ProtocolError(f"Dòng vượt quá {self.max_line} byte")
            if not line_raw.strip(b"\r \t"):
                continue
            obj = decode_line(line_raw)
            self._ready.append(obj)
            newly_parsed.append(obj)

        return newly_parsed

    def pop_message(self) -> dict[str, Any] | None:
        """Lấy lần lượt từng thông điệp JSON theo đúng thứ tự nhận được."""
        if self._ready:
            return self._ready.popleft()
        return None

    def clear(self) -> None:
        self._buf.clear()
        self._ready.clear()


def recv_line(sock: socket.socket, buf: LineBuffer) -> dict[str, Any] | None:
    """Đọc từ socket TCP tới khi có 1 thông điệp JSON hợp lệ; trả None khi EOF."""
    while True:
        queued = buf.pop_message()
        if queued is not None:
            return queued
        chunk = sock.recv(RECV_CHUNK)
        if not chunk:
            return None
        buf.feed(chunk)


def send_dgram(sock: socket.socket, payload: dict[str, Any], addr: tuple[str, int] | None = None) -> None:
    """Gửi datagram JSON UTF-8 qua UDP, kiểm tra MAX_DGRAM trước khi gửi."""
    if not isinstance(payload, dict):
        raise ProtocolError("Datagram phải là dict")
    try:
        raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ProtocolError(f"Lỗi tuần tự hóa datagram JSON: {exc}") from exc

    if len(raw) > MAX_DGRAM:
        raise ProtocolError(f"Datagram vượt quá MAX_DGRAM ({len(raw)} > {MAX_DGRAM} byte)")

    if addr is None:
        sock.send(raw)
    else:
        sock.sendto(raw, addr)


def recv_dgram(sock: socket.socket, max_dgram: int = MAX_DGRAM) -> tuple[dict[str, Any], tuple[str, int]]:
    """Nhận một datagram UDP; phát hiện gói bị cắt (> max_dgram) hoặc lỗi UTF-8/JSON."""
    data, addr = sock.recvfrom(max_dgram + 1)
    if len(data) > max_dgram:
        raise ProtocolError(f"Datagram từ {addr} bị cắt hoặc vượt quá {max_dgram} byte")
    try:
        text = data.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        raise ProtocolError(f"Datagram từ {addr} lỗi UTF-8: {exc}") from exc
    try:
        obj = json.loads(text)
    except json.JSONDecodeError as exc:
        raise ProtocolError(f"Datagram từ {addr} JSON không hợp lệ: {exc}") from exc
    if not isinstance(obj, dict):
        raise ProtocolError(f"Datagram từ {addr} không phải JSON object")
    return obj, addr
# --- KẾT THÚC PHẦN CỦA TV1: HỒ DƯƠNG THANH VIỆT (3120224177) ---