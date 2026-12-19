"""Dịch vụ UDP Broadcast khám phá Server (DISCOVER -> HERE) trên cổng 8011.

Lệnh chạy tham khảo:
    python server_udp.py --host 0.0.0.0 --port 8011 --tcp-port 9011 --loss 0.2
"""

from __future__ import annotations

import argparse
import logging
import random
import signal
import socket
import threading
import time
from typing import Any, Callable

from config import (
    DEFAULT_SERVER_HOST,
    IO_TIMEOUT,
    MAX_DGRAM,
    SERVER_TITLE,
    TCP_PORT,
    UDP_DISCOVER_PORT,
)
from protocol import ProtocolError, get_msg_type, recv_dgram, send_dgram

logger = logging.getLogger("udp_discover")


def get_lan_ip(fallback: str = "127.0.0.1") -> str:
    """Lấy địa chỉ IP LAN của máy qua kết nối UDP logic tới 8.8.8.8 (không phát gói)."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
            probe.connect(("8.8.8.8", 80))
            ip = probe.getsockname()[0]
            if ip and not ip.startswith("0.0.0.0"):
                return ip
    except OSError:
        pass
    return fallback


class UdpDiscoveryServer:
    """Lắng nghe DISCOVER qua UDP Broadcast và phản hồi HERE kèm địa chỉ/cổng TCP."""

    def __init__(
        self,
        host: str = DEFAULT_SERVER_HOST,
        port: int = UDP_DISCOVER_PORT,
        tcp_port: int = TCP_PORT,
        title: str = SERVER_TITLE,
        loss_rate: float = 0.0,
        reply_loss_rate: float = 0.0,
        advertise_host: str | None = None,
        info_provider: Callable[[], dict[str, Any]] | None = None,
    ) -> None:
        self.host = host
        self.port = int(port)
        self.tcp_port = int(tcp_port)
        self.title = title
        self.loss_rate = max(0.0, min(1.0, float(loss_rate)))
        self.reply_loss_rate = max(0.0, min(1.0, float(reply_loss_rate)))
        self.advertise_host = advertise_host
        self.info_provider = info_provider

        self._stop_event = threading.Event()
        self._sock: socket.socket | None = None
        self._thread: threading.Thread | None = None

    def resolve_ip(self) -> str:
        if self.advertise_host:
            return self.advertise_host
        if self.host not in ("", "0.0.0.0"):
            return self.host
        return get_lan_ip(fallback="127.0.0.1")

    def build_here(self, request_id: str) -> dict[str, Any]:
        pkt: dict[str, Any] = {
            "type": "HERE",
            "cmd": "HERE",
            "request_id": request_id,
            "host": self.resolve_ip(),
            "tcp_port": self.tcp_port,
            "title": self.title,
            "ts": round(time.time(), 3),
        }
        if self.info_provider is not None:
            extra = self.info_provider()
            if isinstance(extra, dict):
                pkt.update(extra)
        return pkt

    def handle_packet(self, pkt: dict[str, Any], addr: tuple[str, int]) -> dict[str, Any] | None:
        if get_msg_type(pkt) != "DISCOVER":
            return None
        req_id = str(pkt.get("request_id", "")).strip()
        return self.build_here(req_id)

    def serve_forever(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.settimeout(IO_TIMEOUT)
        sock.bind((self.host, self.port))
        self._sock = sock

        logger.info(
            "UDP Discovery lắng nghe tại %s:%d -> TCP %d (loss=%.2f, reply_loss=%.2f)",
            self.host,
            self.port,
            self.tcp_port,
            self.loss_rate,
            self.reply_loss_rate,
        )

        try:
            while not self._stop_event.is_set():
                try:
                    pkt, addr = recv_dgram(sock, MAX_DGRAM)
                except TimeoutError:
                    continue
                except ProtocolError as exc:
                    logger.warning("Bỏ qua datagram lỗi định dạng: %s", exc)
                    continue
                except OSError as exc:
                    if self._stop_event.is_set():
                        break
                    logger.warning("Lỗi mạng khi nhận UDP: %s", exc)
                    continue

                if self.loss_rate > 0.0 and random.random() < self.loss_rate:
                    logger.info(
                        "[MẤT] Rớt gói DISCOVER từ %s:%d (req_id=%s)",
                        addr[0],
                        addr[1],
                        pkt.get("request_id"),
                    )
                    continue

                reply = self.handle_packet(pkt, addr)
                if reply is None:
                    continue

                if self.reply_loss_rate > 0.0 and random.random() < self.reply_loss_rate:
                    logger.info(
                        "[MẤT-PHẢN-HỒI] Rớt gói HERE tới %s:%d (req_id=%s)",
                        addr[0],
                        addr[1],
                        pkt.get("request_id"),
                    )
                    continue

                try:
                    send_dgram(sock, reply, addr)
                    logger.info(
                        "Gửi HERE tới %s:%d -> %s:%d (req_id=%s)",
                        addr[0],
                        addr[1],
                        reply["host"],
                        reply["tcp_port"],
                        reply.get("request_id"),
                    )
                except (ProtocolError, OSError) as exc:
                    logger.warning("Lỗi gửi HERE tới %s:%d: %s", addr[0], addr[1], exc)
        finally:
            self._stop_event.set()
            try:
                sock.close()
            except OSError:
                pass
            self._sock = None
            logger.info("UDP Discovery đã dừng.")

    def start_background(self, name: str = "udp-discover") -> threading.Thread:
        self._stop_event.clear()
        th = threading.Thread(target=self.serve_forever, name=name, daemon=True)
        th.start()
        self._thread = th
        return th

    def stop(self) -> None:
        self._stop_event.set()
        if self._sock is not None:
            try:
                self._sock.close()
            except OSError:
                pass
        if self._thread is not None and self._thread.is_alive() and threading.current_thread() is not self._thread:
            self._thread.join(timeout=2.0)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="UDP Broadcast Discovery Server (8011)")
    parser.add_argument("--host", default=DEFAULT_SERVER_HOST, help="Địa chỉ bind UDP (mặc định 0.0.0.0)")
    parser.add_argument("--port", type=int, default=UDP_DISCOVER_PORT, help="Cổng UDP (mặc định 8011)")
    parser.add_argument("--tcp-port", type=int, default=TCP_PORT, help="Cổng TCP của Server (mặc định 9011)")
    parser.add_argument("--title", default=SERVER_TITLE, help="Tên hiển thị của Server")
    parser.add_argument("--advertise-host", default=None, help="IP quảng bá tùy chọn trong gói HERE")
    parser.add_argument("--loss", type=float, default=0.0, help="Tỷ lệ rớt gói nhận [0.0..1.0]")
    parser.add_argument("--reply-loss", type=float, default=0.0, help="Tỷ lệ rớt gói phản hồi [0.0..1.0]")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    args = parse_args()
    srv = UdpDiscoveryServer(
        host=args.host,
        port=args.port,
        tcp_port=args.tcp_port,
        title=args.title,
        loss_rate=args.loss,
        reply_loss_rate=args.reply_loss,
        advertise_host=args.advertise_host,
    )

    def _on_stop(_signum: int, _frame: object) -> None:
        logger.info("Nhận tín hiệu dừng UDP Discovery...")
        srv.stop()

    signal.signal(signal.SIGINT, _on_stop)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, _on_stop)

    srv.serve_forever()


if __name__ == "__main__":
    main()