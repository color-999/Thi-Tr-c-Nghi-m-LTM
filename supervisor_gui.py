"""Giao diện Giám thị LTM17 (Hệ thống Thi trắc nghiệm phòng máy - Nhóm 11).

Người thực hiện:
- [TV3 - Ngô Nguyên Ngọc - 3120224100 - Nhóm trưởng]:
  * Đăng nhập Giám thị (PBKDF2-HMAC qua Server), dò Server LAN (UDP Broadcast 8011)
    hoặc nhập IP/Port thủ công, tự động đăng nhập lại & khôi phục MONITOR khi reconnect.
  * Giám sát ca thi trực tiếp (MONITOR_DATA cập nhật mỗi 2s + đếm ngược mượt trên UI).
  * Gia hạn giờ (EXTEND cho 1 thí sinh đang chọn hoặc cả ca thi, giới hạn MAX_EXTEND_SEC).
  * Đình chỉ thi & thu bài (KICK kèm lý do, xác nhận trước khi thực hiện).
  * Điều khiển ca thi (SESSION_CTRL: OPEN / WAIT / CLOSE), xem bảng điểm (RESULTS)
    và xuất báo cáo CSV trên Server (EXPORT).
  * Nhật ký sự kiện trực tiếp (SESSION_REPLACED, LOGIN, SUBMITTED, TIMEOUT, KICK, EXTEND)
    và khung Chat phòng thi (CHAT_PUBLIC / CHAT_PRIVATE).
  * Hỗ trợ cờ --selftest để kiểm thử tự động không cần cửa sổ đồ họa.
  - [TV2 - Lê Minh Quân]:
  * Tích hợp chức năng nhập ngân hàng câu hỏi từ file GIFT/CSV.
  * Hỗ trợ tạo đề thi theo ma trận chương và mức độ câu hỏi.

Lệnh chạy giao diện:
    python supervisor_gui.py --host 127.0.0.1 --port 9011 --udp-port 8011
Lệnh kiểm thử không cần màn hình:
    python supervisor_gui.py --host 127.0.0.1 --port 9011 --udp-port 8011 --selftest
"""

from __future__ import annotations

import argparse
import json
import queue
import sys
import threading
import time
import tkinter as tk
from pathlib import Path
from tkinter import filedialog, messagebox, scrolledtext, ttk
from typing import Any

from client_network import (
    EVT_DISCONNECTED,
    EVT_RECONNECT_FAILED,
    EVT_RECONNECTED,
    ClientNetworkManager,
    discover_server,
    validate_host,
)
from config import (
    DEFAULT_CLIENT_HOST,
    DEFAULT_SUPERVISOR_PASS,
    DEFAULT_SUPERVISOR_USER,
    MAX_EXTEND_SEC,
    TCP_PORT,
    UDP_DISCOVER_PORT,
    UI_POLL_MS,
)
from protocol import get_msg_type

# --- BẮT ĐẦU PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) - Giao diện Giám thị ---
THEME = {
    "bg_main": "#F1F5F9",       # Xám xanh nhạt dịu mắt
    "bg_card": "#FFFFFF",       # Thẻ trắng sạch
    "bg_topbar": "#1E293B",     # Thanh tiêu đề xanh than đậm
    "bg_panel": "#F8FAFC",      # Khung phụ
    "accent": "#2563EB",        # Xanh dương chủ đạo
    "accent_hover": "#1D4ED8",  # Xanh dương đậm
    "accent_soft": "#DBEAFE",   # Xanh dương nhạt
    "text_dark": "#0F172A",     # Chữ chính
    "text_muted": "#475569",    # Chữ phụ
    "text_light": "#F8FAFC",    # Chữ trên nền tối
    "success": "#15803D",       # Xanh lá
    "warning": "#B45309",       # Cam cảnh báo
    "danger": "#B91C1C",        # Đỏ nguy hiểm
    "border": "#CBD5E1",        # Viền xám nhạt
    "row_online": "#ECFDF5",    # Thí sinh đang làm & online
    "row_offline": "#FFFBEB",   # Thí sinh đang làm nhưng mất kết nối
    "row_done": "#EFF6FF",      # Đã nộp bài
    "row_timeout": "#FEF3C7",   # Hết giờ
    "row_kicked": "#FEE2E2",    # Bị đình chỉ (KICK)
}


def format_mmss(seconds: int) -> str:
    sec = max(0, int(seconds))
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    if h > 0:
        return f"{h:02d}:{m:02d}:{s:02d}"
    return f"{m:02d}:{s:02d}"


class SupervisorWindow:
    """Giao diện Giám thị Tkinter (luồng UI chỉ đọc Queue qua root.after)."""

    def __init__(
        self,
        root: tk.Tk,
        default_host: str,
        default_port: int,
        udp_port: int,
        default_user: str = DEFAULT_SUPERVISOR_USER,
    ) -> None:
        self.root = root
        self.default_host = default_host
        self.default_port = default_port
        self.udp_port = udp_port
        self.default_user = default_user

        self.root.title("LTM17 — Bảng Điều Khiển Giám Thị (Nhóm 11)")
        self.root.geometry("680x720+0+0")
        self.root.minsize(560, 520)
        self.root.configure(bg=THEME["bg_main"])
        self.root.protocol("WM_DELETE_WINDOW", self.quit_app)

        self.net: ClientNetworkManager | None = None
        self._discover_queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._closing = False

        # Trạng thái phiên giám thị
        self.username = ""
        self.full_name = ""
        self._password = ""
        self.sessions: list[dict[str, Any]] = []
        self.active_session_id = ""
        self._matrix_dialog_target = ""
        self._pending_create_exam_count = 0
        self._pending_create_exam_session = ""
        self._manual_list_refresh = False
        self._manual_monitor_refresh = False
        self._bank_count = 0
        self._bank_breakdown: list[dict[str, Any]] = []
        self._students_win: tk.Toplevel | None = None
        self._students_tree: ttk.Treeview | None = None
        self._monitor_rows: list[dict[str, Any]] = []
        self._last_monitor_at = 0.0
        self._server_time_base = 0.0
        self._server_mono_base = 0.0
        self._tree_items: dict[str, dict[str, Any]] = {}

        self.frame_login = tk.Frame(self.root, bg=THEME["bg_main"], padx=24, pady=24)
        self.frame_dash = tk.Frame(self.root, bg=THEME["bg_main"], padx=10, pady=8)

        self._build_login_ui()
        self._build_dashboard_ui()
        self._show_screen(self.frame_login)

        self.root.after(UI_POLL_MS, self._poll_queues)
        self.root.after(1000, self._tick_ui_clock)

    def _show_screen(self, target: tk.Frame) -> None:
        for fr in (self.frame_login, self.frame_dash):
            fr.pack_forget()
        target.pack(fill="both", expand=True)

    # ------------------------------------------------------------------
    # MÀN HÌNH 1: ĐĂNG NHẬP GIÁM THỊ
    # ------------------------------------------------------------------
    def _build_login_ui(self) -> None:
        card = tk.Frame(
            self.frame_login,
            bg=THEME["bg_card"],
            padx=28,
            pady=24,
            highlightbackground=THEME["accent"],
            highlightthickness=2,
        )
        card.place(relx=0.5, rely=0.47, anchor="center")

        tk.Frame(card, bg=THEME["accent"], height=6).grid(
            row=0, column=0, columnspan=3, sticky="ew", pady=(0, 14)
        )
        tk.Label(
            card,
            text="ĐĂNG NHẬP GIÁM THỊ LTM17",
            bg=THEME["bg_card"],
            fg=THEME["accent"],
            font=("Segoe UI", 15, "bold"),
        ).grid(row=1, column=0, columnspan=3, pady=(0, 4))
        tk.Label(
            card,
            text="Giám sát ca thi • Gia hạn giờ • Đình chỉ thi (KICK) • Nhóm 11",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 9, "italic"),
        ).grid(row=2, column=0, columnspan=3, pady=(0, 14))

        lbl_opts = {"bg": THEME["bg_card"], "fg": THEME["text_dark"], "font": ("Segoe UI", 10, "bold")}
        ent_opts = {
            "bg": "#FFFFFF",
            "fg": THEME["text_dark"],
            "font": ("Segoe UI", 10),
            "relief": "flat",
            "highlightbackground": THEME["border"],
            "highlightthickness": 1,
            "highlightcolor": THEME["accent"],
        }

        tk.Label(card, text="Địa chỉ Server (IP):", **lbl_opts).grid(row=3, column=0, sticky="w", pady=6)
        self.var_host = tk.StringVar(value=self.default_host)
        tk.Entry(card, textvariable=self.var_host, width=25, **ent_opts).grid(row=3, column=1, padx=8, pady=6, ipady=4)

        self.btn_discover = tk.Button(
            card,
            text="Dò Server LAN",
            bg=THEME["accent_soft"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=10,
            pady=4,
            cursor="hand2",
            command=self._on_discover_click,
        )
        self.btn_discover.grid(row=3, column=2, padx=4, pady=6)

        tk.Label(card, text="Cổng TCP:", **lbl_opts).grid(row=4, column=0, sticky="w", pady=6)
        self.var_port = tk.StringVar(value=str(self.default_port))
        tk.Entry(card, textvariable=self.var_port, width=25, **ent_opts).grid(row=4, column=1, padx=8, pady=6, ipady=4)

        tk.Label(card, text="Tài khoản giám thị:", **lbl_opts).grid(row=5, column=0, sticky="w", pady=6)
        self.var_user = tk.StringVar(value=self.default_user)
        tk.Entry(card, textvariable=self.var_user, width=25, **ent_opts).grid(row=5, column=1, padx=8, pady=6, ipady=4)

        tk.Label(card, text="Mật khẩu:", **lbl_opts).grid(row=6, column=0, sticky="w", pady=6)
        self.var_pass = tk.StringVar()
        ent_pass = tk.Entry(card, textvariable=self.var_pass, width=25, show="●", **ent_opts)
        ent_pass.grid(row=6, column=1, padx=8, pady=6, ipady=4)
        ent_pass.bind("<Return>", lambda _e: self._on_login_click())

        self.lbl_login_status = tk.Label(
            card,
            text="Sẵn sàng kết nối tới Server.",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 9, "italic"),
        )
        self.lbl_login_status.grid(row=7, column=0, columnspan=3, pady=(10, 6))

        self.btn_login = tk.Button(
            card,
            text="ĐĂNG NHẬP GIÁM THỊ ➜",
            width=26,
            bg=THEME["accent"],
            fg="#FFFFFF",
            activebackground=THEME["accent_hover"],
            activeforeground="#FFFFFF",
            font=("Segoe UI", 11, "bold"),
            relief="flat",
            pady=8,
            cursor="hand2",
            command=self._on_login_click,
        )
        self.btn_login.grid(row=8, column=0, columnspan=3, pady=(6, 0))

    def _on_discover_click(self) -> None:
        self.btn_discover.config(state="disabled")
        self.lbl_login_status.config(
            text=f"Đang phát UDP Broadcast tìm Server trên cổng {self.udp_port}...", fg=THEME["accent"]
        )

        def worker() -> None:
            found = discover_server(udp_port=self.udp_port, max_retries=3, base_timeout=0.8)
            self._discover_queue.put(found)

        threading.Thread(target=worker, name="udp-discover-sup", daemon=True).start()

    def _on_discover_done(self, found: dict[str, Any] | None) -> None:
        self.btn_discover.config(state="normal")
        if found:
            self.var_host.set(str(found["host"]))
            self.var_port.set(str(found["tcp_port"]))
            self.lbl_login_status.config(
                text=f"Tìm thấy Server: {found['host']}:{found['tcp_port']} ({found.get('title', '')})",
                fg=THEME["success"],
            )
        else:
            self.lbl_login_status.config(
                text="Không tìm thấy Server qua LAN. Hãy nhập IP thủ công.", fg=THEME["danger"]
            )

    def _build_reconnect_packets(self) -> list[dict[str, Any]]:
        pkts: list[dict[str, Any]] = []
        if self.username and self._password:
            pkts.append(
                {
                    "type": "LOGIN",
                    "cmd": "LOGIN",
                    "role": "supervisor",
                    "username": self.username,
                    "pass": self._password,
                }
            )
        if self.active_session_id:
            pkts.append(
                {
                    "type": "MONITOR",
                    "cmd": "MONITOR",
                    "session_id": self.active_session_id,
                    "subscribe": True,
                }
            )
        return pkts

    def _on_login_click(self) -> None:
        try:
            host = validate_host(self.var_host.get())
            port = int(self.var_port.get().strip())
        except Exception as exc:
            self.lbl_login_status.config(text=f"Địa chỉ hoặc cổng không hợp lệ: {exc}", fg=THEME["danger"])
            return

        username = self.var_user.get().strip()
        password = self.var_pass.get()
        if not username or not password:
            self.lbl_login_status.config(text="Vui lòng nhập đầy đủ tài khoản và mật khẩu.", fg=THEME["danger"])
            return

        if self.net is not None:
            self.net.close(send_quit_first=False)
            self.net = None

        self.username = username
        self._password = password
        self.lbl_login_status.config(text=f"Đang kết nối TCP tới {host}:{port}...", fg=THEME["accent"])
        self.btn_login.config(state="disabled")
        self.root.update_idletasks()

        try:
            net = ClientNetworkManager(
                host=host,
                port=port,
                auto_reconnect=True,
                on_reconnect_callback=self._build_reconnect_packets,
            )
            net.connect()
            net.start()
            self.net = net
            net.send_message(
                {
                    "type": "LOGIN",
                    "cmd": "LOGIN",
                    "role": "supervisor",
                    "username": username,
                    "pass": password,
                }
            )
        except Exception as exc:
            self.btn_login.config(state="normal")
            self.lbl_login_status.config(text=f"Lỗi kết nối: {exc}", fg=THEME["danger"])
            return
        self.btn_login.config(state="normal")

    # ------------------------------------------------------------------
    # MÀN HÌNH 2: BẢNG GIÁM SÁT TRỰC TIẾP
    # ------------------------------------------------------------------
    def _build_dashboard_ui(self) -> None:
        # Thanh trên cùng
        topbar = tk.Frame(self.frame_dash, bg=THEME["bg_topbar"], padx=14, pady=9)
        topbar.pack(fill="x", pady=(0, 8))

        self.lbl_sup_info = tk.Label(
            topbar,
            text="Giám thị: ---",
            bg=THEME["bg_topbar"],
            fg=THEME["text_light"],
            font=("Segoe UI", 11, "bold"),
        )
        self.lbl_sup_info.pack(side="left")

        self.lbl_conn_state = tk.Label(
            topbar,
            text="● Đã kết nối",
            bg=THEME["bg_topbar"],
            fg="#4ADE80",
            font=("Segoe UI", 10, "bold"),
            padx=16,
        )
        self.lbl_conn_state.pack(side="left")

        tk.Button(
            topbar,
            text="Thoát (QUIT)",
            bg=THEME["danger"],
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=10,
            pady=4,
            cursor="hand2",
            command=self.quit_app,
        ).pack(side="right")

        self.lbl_server_clock = tk.Label(
            topbar,
            text="Giờ Server: --:--:--",
            bg=THEME["bg_topbar"],
            fg="#FDE047",
            font=("Consolas", 11, "bold"),
            padx=14,
        )
        self.lbl_server_clock.pack(side="right")

        # Thanh chọn ca & điều khiển ca
        ctrl_bar = tk.Frame(
            self.frame_dash,
            bg=THEME["bg_card"],
            padx=12,
            pady=8,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        ctrl_bar.pack(fill="x", pady=(0, 8))

        tk.Label(
            ctrl_bar, text="Ca thi:", bg=THEME["bg_card"], fg=THEME["text_dark"], font=("Segoe UI", 10, "bold")
        ).pack(side="left")

        self.var_session = tk.StringVar()
        self.cbo_session = ttk.Combobox(ctrl_bar, textvariable=self.var_session, width=32, state="readonly")
        self.cbo_session.pack(side="left", padx=(6, 8))
        self.cbo_session.bind("<<ComboboxSelected>>", lambda _e: self._on_select_session())

        self.lbl_session_status = tk.Label(
            ctrl_bar,
            text="Trạng thái: ---",
            bg=THEME["bg_card"],
            fg=THEME["accent"],
            font=("Segoe UI", 10, "bold"),
            padx=8,
        )
        self.lbl_session_status.pack(side="left")

        btn_specs = [
            ("Làm mới DS ca", THEME["accent_soft"], THEME["accent_hover"], self._cmd_list_sessions),
            ("Theo dõi (MONITOR)", THEME["accent"], "#FFFFFF", self._cmd_monitor),
            ("Quyền xem lại bài", "#0D9488", "#FFFFFF", self._cmd_toggle_review),
            ("Mở ca (OPEN)", "#16A34A", "#FFFFFF", lambda: self._cmd_session_ctrl("OPEN")),
            ("Tạm chờ (WAIT)", "#D97706", "#FFFFFF", lambda: self._cmd_session_ctrl("WAIT")),
            ("Đóng ca (CLOSE)", "#DC2626", "#FFFFFF", lambda: self._cmd_session_ctrl("CLOSE")),
        ]
        for label, bg, fg, cmd in btn_specs:
            tk.Button(
                ctrl_bar,
                text=label,
                bg=bg,
                fg=fg,
                font=("Segoe UI", 9, "bold"),
                relief="flat",
                padx=9,
                pady=4,
                cursor="hand2",
                command=cmd,
            ).pack(side="left", padx=3)

        # Thanh quản lý ca & ngân hàng câu hỏi (TV2 + TV3)
        bank_bar = tk.Frame(
            self.frame_dash,
            bg=THEME["bg_card"],
            padx=12,
            pady=6,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        bank_bar.pack(fill="x", pady=(0, 8))

        tk.Label(
            bank_bar,
            text="Kho & Ca thi:",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 9, "bold"),
        ).pack(side="left", padx=(0, 8))

        bank_btns = [
            ("+ Tạo / Sửa ca thi", "#0284C7", "#FFFFFF", self._open_create_session_dialog),
            ("Nhập câu hỏi vào Kho (.gift/.csv)", "#7C3AED", "#FFFFFF", self._cmd_import_questions),
            ("Sinh đề theo ma trận", "#0D9488", "#FFFFFF", self._open_generate_matrix_dialog),
            ("DS Thí sinh", "#475569", "#FFFFFF", self._open_students_dialog),
        ]
        for label, bg, fg, cmd in bank_btns:
            tk.Button(
                bank_bar,
                text=label,
                bg=bg,
                fg=fg,
                font=("Segoe UI", 9, "bold"),
                relief="flat",
                padx=9,
                pady=4,
                cursor="hand2",
                command=cmd,
            ).pack(side="left", padx=3)

        self.lbl_bank_count = tk.Label(
            bank_bar,
            text="Kho (BANK): 0 câu",
            bg=THEME["bg_card"],
            fg="#7C3AED",
            font=("Segoe UI", 9, "bold"),
            padx=8,
        )
        self.lbl_bank_count.pack(side="right")

        self.lbl_question_count = tk.Label(
            bank_bar,
            text="Đề ca: -",
            bg=THEME["bg_card"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 9, "bold"),
            padx=8,
        )
        self.lbl_question_count.pack(side="right")

        # Thanh thống kê nhanh + bộ lọc
        summary_bar = tk.Frame(self.frame_dash, bg=THEME["bg_main"])
        summary_bar.pack(fill="x", pady=(0, 6))

        self.lbl_summary = tk.Label(
            summary_bar,
            text="Tổng: 0 | Online: 0 | Đang làm: 0 | Đã nộp: 0 | Hết giờ: 0 | KICK: 0",
            bg=THEME["bg_main"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 10, "bold"),
        )
        self.lbl_summary.pack(side="left")

        tk.Label(
            summary_bar, text="Lọc MSSV/Tên:", bg=THEME["bg_main"], fg=THEME["text_muted"], font=("Segoe UI", 9)
        ).pack(side="right", padx=(6, 4))
        self.var_filter = tk.StringVar()
        self.var_filter.trace_add("write", lambda *_a: self._render_monitor_table())
        tk.Entry(summary_bar, textvariable=self.var_filter, width=20, font=("Segoe UI", 9)).pack(
            side="right", padx=(0, 4)
        )

        # Thân chính: Trái = Bảng MONITOR + Thanh lệnh EXTEND/KICK/EXPORT | Phải = Sự kiện & Chat
        body = tk.Frame(self.frame_dash, bg=THEME["bg_main"])
        body.pack(fill="both", expand=True)

        left_col = tk.Frame(body, bg=THEME["bg_main"])
        left_col.pack(side="left", fill="both", expand=True, padx=(0, 8))

        # Bảng MONITOR (Treeview)
        table_wrap = tk.Frame(
            left_col, bg=THEME["bg_card"], highlightbackground=THEME["border"], highlightthickness=1
        )
        table_wrap.pack(fill="both", expand=True, pady=(0, 8))

        cols = ("mssv", "full_name", "status", "online", "ip", "progress", "remaining", "extra", "score", "reason")
        self.tree = ttk.Treeview(table_wrap, columns=cols, show="headings", selectmode="browse")
        headings = [
            ("mssv", "MSSV", 95),
            ("full_name", "Họ và tên", 160),
            ("status", "Trạng thái", 95),
            ("online", "Mạng", 68),
            ("ip", "IP", 105),
            ("progress", "Tiến độ", 65),
            ("remaining", "Còn lại", 72),
            ("extra", "Cộng giờ", 72),
            ("score", "Điểm", 55),
            ("reason", "Ghi chú / Lý do", 150),
        ]
        for key, title, w in headings:
            self.tree.heading(key, text=title)
            self.tree.column(key, width=w, anchor="center" if key not in ("full_name", "reason") else "w")

        vsb = ttk.Scrollbar(table_wrap, orient="vertical", command=self.tree.yview)
        self.tree.configure(yscrollcommand=vsb.set)
        self.tree.pack(side="left", fill="both", expand=True)
        vsb.pack(side="right", fill="y")

        self.tree.tag_configure("online", background=THEME["row_online"])
        self.tree.tag_configure("offline", background=THEME["row_offline"])
        self.tree.tag_configure("done", background=THEME["row_done"])
        self.tree.tag_configure("timeout", background=THEME["row_timeout"])
        self.tree.tag_configure("kicked", background=THEME["row_kicked"])

        # Thanh thao tác EXTEND / KICK / RESULTS / EXPORT
        action_bar = tk.Frame(
            left_col,
            bg=THEME["bg_card"],
            padx=10,
            pady=8,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        action_bar.pack(fill="x")

        tk.Label(
            action_bar, text="Gia hạn (phút):", bg=THEME["bg_card"], fg=THEME["text_dark"], font=("Segoe UI", 9, "bold")
        ).grid(row=0, column=0, sticky="w")
        self.var_extend_min = tk.StringVar(value="5")
        tk.Entry(action_bar, textvariable=self.var_extend_min, width=6, font=("Segoe UI", 9)).grid(
            row=0, column=1, padx=4
        )

        self.var_extend_all = tk.BooleanVar(value=False)
        tk.Checkbutton(
            action_bar,
            text="Cả ca",
            variable=self.var_extend_all,
            bg=THEME["bg_card"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 9),
        ).grid(row=0, column=2, padx=4)

        tk.Label(
            action_bar, text="Lý do:", bg=THEME["bg_card"], fg=THEME["text_dark"], font=("Segoe UI", 9, "bold")
        ).grid(row=0, column=3, padx=(8, 2))
        self.var_reason = tk.StringVar()
        tk.Entry(action_bar, textvariable=self.var_reason, width=22, font=("Segoe UI", 9)).grid(
            row=0, column=4, padx=4
        )

        tk.Button(
            action_bar,
            text="Gia hạn (EXTEND)",
            bg=THEME["accent"],
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=10,
            pady=4,
            cursor="hand2",
            command=self._cmd_extend,
        ).grid(row=0, column=5, padx=4)

        tk.Button(
            action_bar,
            text="Đình chỉ (KICK)",
            bg=THEME["danger"],
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=10,
            pady=4,
            cursor="hand2",
            command=self._cmd_kick,
        ).grid(row=0, column=6, padx=4)

        tk.Button(
            action_bar,
            text="Bảng điểm",
            bg="#0F766E",
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=9,
            pady=4,
            cursor="hand2",
            command=self._cmd_results,
        ).grid(row=0, column=7, padx=4)

        tk.Button(
            action_bar,
            text="Xuất CSV",
            bg="#334155",
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=9,
            pady=4,
            cursor="hand2",
            command=self._cmd_export,
        ).grid(row=0, column=8, padx=4)

        tk.Button(
            action_bar,
            text="Cho phép đổi máy",
            bg="#EA580C",
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=9,
            pady=4,
            cursor="hand2",
            command=self._cmd_allow_switch,
        ).grid(row=0, column=9, padx=4)

        # Cột phải: Nhật ký sự kiện & Chat phòng thi
        right_col = tk.Frame(
            body,
            bg=THEME["bg_card"],
            width=330,
            padx=10,
            pady=10,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        right_col.pack(side="right", fill="y")
        right_col.pack_propagate(False)

        tk.Label(
            right_col,
            text="Nhật ký sự kiện & Chat",
            bg=THEME["bg_card"],
            fg=THEME["accent"],
            font=("Segoe UI", 10, "bold"),
        ).pack(anchor="w", pady=(0, 6))

        self.txt_events = scrolledtext.ScrolledText(
            right_col,
            wrap="word",
            state="disabled",
            bg=THEME["bg_panel"],
            fg=THEME["text_dark"],
            font=("Consolas", 9),
            relief="flat",
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        self.txt_events.pack(fill="both", expand=True, pady=(0, 8))

        chat_mode_row = tk.Frame(right_col, bg=THEME["bg_card"])
        chat_mode_row.pack(fill="x", pady=(0, 4))
        self.var_chat_private = tk.BooleanVar(value=False)
        tk.Checkbutton(
            chat_mode_row,
            text="Nhắn riêng MSSV đang chọn (bỏ chọn = Thông báo chung)",
            variable=self.var_chat_private,
            bg=THEME["bg_card"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 8),
        ).pack(side="left")

        chat_row = tk.Frame(right_col, bg=THEME["bg_card"])
        chat_row.pack(fill="x")
        self.var_chat = tk.StringVar()
        ent_chat = tk.Entry(chat_row, textvariable=self.var_chat, font=("Segoe UI", 9))
        ent_chat.pack(side="left", fill="x", expand=True, ipady=3)
        ent_chat.bind("<Return>", lambda _e: self._cmd_send_chat())

        tk.Button(
            chat_row,
            text="Gửi",
            bg=THEME["accent"],
            fg="#FFFFFF",
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            padx=10,
            pady=3,
            cursor="hand2",
            command=self._cmd_send_chat,
        ).pack(side="right", padx=(4, 0))

    # ------------------------------------------------------------------
    # LỆNH GỬI LÊN SERVER
    # ------------------------------------------------------------------
    def _send(self, payload: dict[str, Any]) -> bool:
        if self.net is None or not self.net.is_connected:
            messagebox.showwarning("Chưa kết nối", "Chưa có kết nối tới Server.")
            return False
        self.net.send_message(payload)
        return True

    def _selected_row(self) -> dict[str, Any] | None:
        sel = self.tree.selection()
        if not sel:
            return None
        return self._tree_items.get(sel[0])

    def _selected_session_id(self) -> str:
        raw = self.var_session.get().strip()
        if not raw:
            return self.active_session_id
        return raw.split(" — ", 1)[0].strip()

    def _on_select_session(self) -> None:
        sid = self._selected_session_id()
        if sid:
            self.active_session_id = sid
            self._update_session_status_label()
            self._cmd_monitor()

    def _update_session_status_label(self) -> None:
        sid = self.active_session_id
        status = "---"
        q_count = "-"
        lock_ip = False
        review_enabled = False
        for s in self.sessions:
            if s.get("session_id") == sid:
                status = str(s.get("status") or "---")
                q_count = str(s.get("question_count", "-"))
                lock_ip = bool(s.get("lock_ip"))
                review_enabled = bool(s.get("review_enabled", 0))
                break
        color = THEME["success"] if status == "RUNNING" else THEME["warning"] if status == "WAITING" else THEME["danger"]
        ip_tag = " [Khóa IP]" if lock_ip else ""
        review_tag = " [Cho xem lại]" if review_enabled else " [Ẩn đáp án]"
        self.lbl_session_status.config(text=f"Trạng thái: {status}{ip_tag}{review_tag}", fg=color)
        if hasattr(self, "lbl_question_count"):
            self.lbl_question_count.config(text=f"Đề ca ({sid or '-'}): {q_count} câu")

    def _update_bank_count_label(self, count: Any = None) -> None:
        if count is not None:
            try:
                self._bank_count = int(count)
            except (TypeError, ValueError):
                pass
        if hasattr(self, "lbl_bank_count"):
            self.lbl_bank_count.config(text=f"Kho (BANK): {self._bank_count} câu")

    def _cmd_toggle_review(self) -> None:
        sid = self._selected_session_id()
        if not sid:
            messagebox.showinfo("Chọn ca thi", "Vui lòng chọn ca thi cần cấu hình.")
            return
        current = False
        for item in self.sessions:
            if str(item.get("session_id")) == sid:
                current = bool(item.get("review_enabled", 0))
                break
        desired = not current
        action = "BẬT" if desired else "TẮT"
        explanation = (
            "Thí sinh sẽ được xem lại câu hỏi, đáp án đã chọn, đáp án đúng/sai và điểm từng câu."
            if desired
            else "Thí sinh chỉ xem được điểm tổng; đáp án và chi tiết từng câu sẽ không được gửi."
        )
        if not messagebox.askyesno(
            f"{action} quyền xem lại bài",
            f"{action} quyền xem lại cho ca {sid}?\\n\\n{explanation}",
        ):
            return
        self._send({
            "type": "SET_REVIEW",
            "cmd": "SET_REVIEW",
            "session_id": sid,
            "review_enabled": desired,
        })

    def _cmd_list_sessions(self) -> None:
        if self._send({"type": "LIST_SESSIONS", "cmd": "LIST_SESSIONS"}):
            self._manual_list_refresh = True

    def _cmd_monitor(self) -> None:
        sid = self._selected_session_id()
        if not sid:
            messagebox.showinfo("Chọn ca thi", "Vui lòng chọn một ca thi để theo dõi.")
            return
        self.active_session_id = sid
        if not self._send({"type": "MONITOR", "cmd": "MONITOR", "session_id": sid, "subscribe": True}):
            return
        self._manual_monitor_refresh = True
        self._send({"type": "QUESTION_SUMMARY", "cmd": "QUESTION_SUMMARY", "session_id": sid})

    def _cmd_allow_switch(self) -> None:
        sid = self._selected_session_id()
        if not sid:
            messagebox.showinfo("Chọn ca thi", "Vui lòng chọn một ca thi.")
            return
        row = self._selected_row()
        if row is None:
            if not messagebox.askyesno(
                "Cho phép đổi máy cả ca",
                f"Chưa chọn thí sinh nào. Cho phép TẤT CẢ thí sinh đang thi ở ca {sid} đăng nhập lại từ máy khác?",
            ):
                return
            self._send({"type": "ALLOW_SWITCH", "cmd": "ALLOW_SWITCH", "session_id": sid, "all": True})
            return
        self._send({
            "type": "ALLOW_SWITCH",
            "cmd": "ALLOW_SWITCH",
            "session_id": sid,
            "attempt_id": row["attempt_id"],
            "mssv": row["mssv"],
        })

    def _cmd_session_ctrl(self, action: str) -> None:
        sid = self._selected_session_id()
        if not sid:
            messagebox.showinfo("Chọn ca thi", "Vui lòng chọn một ca thi.")
            return
        if action == "CLOSE":
            if not messagebox.askyesno(
                "Xác nhận đóng ca",
                f"Đóng ca {sid} sẽ tự động thu bài toàn bộ thí sinh đang làm. Tiếp tục?",
            ):
                return
        self._send({"type": "SESSION_CTRL", "cmd": "SESSION_CTRL", "session_id": sid, "action": action})

    def _cmd_extend(self) -> None:
        sid = self._selected_session_id()
        if not sid:
            messagebox.showinfo("Chọn ca thi", "Vui lòng chọn một ca thi.")
            return
        try:
            minutes = float(self.var_extend_min.get().strip())
            seconds = int(round(minutes * 60))
        except ValueError:
            messagebox.showerror("Sai định dạng", "Số phút gia hạn phải là số hợp lệ.")
            return
        if seconds <= 0 or seconds > MAX_EXTEND_SEC:
            messagebox.showerror(
                "Ngoài giới hạn", f"Thời gian gia hạn phải > 0 và tối đa {MAX_EXTEND_SEC // 60} phút."
            )
            return

        reason = self.var_reason.get().strip()
        if self.var_extend_all.get():
            if not messagebox.askyesno("Xác nhận gia hạn cả ca", f"Gia hạn +{seconds}s cho toàn bộ thí sinh ca {sid}?"):
                return
            self._send(
                {
                    "type": "EXTEND",
                    "cmd": "EXTEND",
                    "session_id": sid,
                    "all": True,
                    "seconds": seconds,
                    "reason": reason,
                }
            )
            return

        row = self._selected_row()
        if row is None:
            messagebox.showinfo("Chọn thí sinh", "Hãy chọn một thí sinh trong bảng hoặc tích 'Cả ca'.")
            return
        self._send(
            {
                "type": "EXTEND",
                "cmd": "EXTEND",
                "session_id": sid,
                "attempt_id": row["attempt_id"],
                "mssv": row["mssv"],
                "seconds": seconds,
                "reason": reason,
            }
        )

    def _cmd_kick(self) -> None:
        row = self._selected_row()
        if row is None:
            messagebox.showinfo("Chọn thí sinh", "Hãy chọn thí sinh cần đình chỉ thi trong bảng.")
            return
        reason = self.var_reason.get().strip() or "Vi phạm quy chế thi"
        if not messagebox.askyesno(
            "Xác nhận đình chỉ (KICK)",
            f"Đình chỉ thi & thu bài ngay của {row['mssv']} ({row['full_name']})?\nLý do: {reason}",
        ):
            return
        self._send(
            {
                "type": "KICK",
                "cmd": "KICK",
                "session_id": self.active_session_id,
                "attempt_id": row["attempt_id"],
                "mssv": row["mssv"],
                "reason": reason,
            }
        )

    def _cmd_results(self) -> None:
        sid = self._selected_session_id()
        if sid:
            self._send({"type": "RESULTS", "cmd": "RESULTS", "session_id": sid})

    def _cmd_export(self) -> None:
        sid = self._selected_session_id()
        if sid:
            self._send({"type": "EXPORT", "cmd": "EXPORT", "session_id": sid})

    def _open_create_session_dialog(self) -> None:
        win = tk.Toplevel(self.root)
        win.title("Tạo / Cập nhật ca thi")
        win.geometry("500x500")
        win.resizable(False, False)
        win.transient(self.root)

        pad = {"padx": 10, "pady": 6}
        tk.Label(win, text="Mã ca thi (VD: CA03):", font=("Segoe UI", 9, "bold")).grid(row=0, column=0, sticky="w", **pad)
        v_sid = tk.StringVar(value="CA03")
        tk.Entry(win, textvariable=v_sid, width=30).grid(row=0, column=1, **pad)

        tk.Label(win, text="Tên ca thi:", font=("Segoe UI", 9, "bold")).grid(row=1, column=0, sticky="w", **pad)
        v_title = tk.StringVar(value="Ca thi mới")
        tk.Entry(win, textvariable=v_title, width=30).grid(row=1, column=1, **pad)

        tk.Label(win, text="Mật khẩu ca:", font=("Segoe UI", 9, "bold")).grid(row=2, column=0, sticky="w", **pad)
        v_pass = tk.StringVar(value="123456")
        tk.Entry(win, textvariable=v_pass, width=30).grid(row=2, column=1, **pad)

        tk.Label(win, text="Thời lượng (phút):", font=("Segoe UI", 9, "bold")).grid(row=3, column=0, sticky="w", **pad)
        v_min = tk.StringVar(value="30")
        tk.Entry(win, textvariable=v_min, width=30).grid(row=3, column=1, **pad)

        tk.Label(win, text="Giờ bắt đầu (tùy chọn):", font=("Segoe UI", 9, "bold")).grid(row=4, column=0, sticky="w", **pad)
        v_start = tk.StringVar(value="")
        tk.Entry(win, textvariable=v_start, width=30).grid(row=4, column=1, **pad)
        tk.Label(win, text="Định dạng YYYY-MM-DD HH:MM (để trống = mở ngay)", font=("Segoe UI", 8, "italic"), fg=THEME["text_muted"]).grid(
            row=5, column=0, columnspan=2, sticky="w", padx=10
        )

        tk.Label(win, text="Trạng thái ban đầu:", font=("Segoe UI", 9, "bold")).grid(row=6, column=0, sticky="w", **pad)
        v_status = tk.StringVar(value="WAITING")
        ttk.Combobox(win, textvariable=v_status, values=("WAITING", "RUNNING"), state="readonly", width=27).grid(
            row=6, column=1, **pad
        )

        tk.Label(win, text="Số câu hỏi cho ca (0 = chưa sinh đề):", font=("Segoe UI", 9, "bold")).grid(
            row=7, column=0, sticky="w", **pad
        )
        v_question_count = tk.StringVar(value="0")
        tk.Entry(win, textvariable=v_question_count, width=30).grid(row=7, column=1, **pad)

        v_lock_ip = tk.BooleanVar(value=False)
        tk.Checkbutton(
            win,
            text="Khóa 1 máy/IP (muốn đổi máy phải được giám thị duyệt)",
            variable=v_lock_ip,
            font=("Segoe UI", 9),
        ).grid(row=8, column=0, columnspan=2, sticky="w", padx=10, pady=4)

        v_review_enabled = tk.BooleanVar(value=False)
        tk.Checkbutton(
            win,
            text="Cho phép thí sinh xem lại bài sau khi nộp (đáp án đúng/sai và điểm từng câu)",
            variable=v_review_enabled,
            font=("Segoe UI", 9),
            wraplength=460,
            justify="left",
        ).grid(row=9, column=0, columnspan=2, sticky="w", padx=10, pady=5)

        def submit() -> None:
            sid = v_sid.get().strip()
            title = v_title.get().strip()
            pwd = v_pass.get()
            sched_txt = v_start.get().strip()
            try:
                mins = float(v_min.get().strip())
                dur_sec = int(round(mins * 60))
            except ValueError:
                messagebox.showerror("Sai định dạng", "Thời lượng (phút) phải là số.", parent=win)
                return
            if not sid or not title or not pwd or dur_sec <= 0:
                messagebox.showerror("Thiếu thông tin", "Vui lòng nhập đầy đủ thông tin hợp lệ.", parent=win)
                return
            try:
                requested_count = int(v_question_count.get().strip() or "0")
            except ValueError:
                messagebox.showerror("Sai số câu", "Số câu hỏi phải là số nguyên không âm.", parent=win)
                return
            if requested_count < 0:
                messagebox.showerror("Sai số câu", "Số câu hỏi không được âm.", parent=win)
                return
            payload: dict[str, Any] = {
                "type": "CREATE_SESSION",
                "cmd": "CREATE_SESSION",
                "session_id": sid,
                "title": title,
                "pass": pwd,
                "duration_sec": dur_sec,
                "status": v_status.get(),
                "lock_ip": bool(v_lock_ip.get()),
                "review_enabled": bool(v_review_enabled.get()),
            }
            if sched_txt:
                payload["scheduled_start"] = sched_txt
            if self._send(payload):
                self.active_session_id = sid
                self._pending_create_exam_count = requested_count
                self._pending_create_exam_session = sid
                win.destroy()

        tk.Button(
            win,
            text="Lưu ca thi",
            bg=THEME["accent"],
            fg="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief="flat",
            padx=16,
            pady=6,
            cursor="hand2",
            command=submit,
        ).grid(row=10, column=0, columnspan=2, pady=12)

    def _cmd_import_questions(self) -> None:
        path_str = filedialog.askopenfilename(
            title="Chọn file .gift hoặc .csv để nhập vào Kho Ngân hàng câu hỏi (BANK)",
            filetypes=[("Ngân hàng câu hỏi", "*.gift *.csv"), ("GIFT", "*.gift"), ("CSV", "*.csv")],
        )
        if not path_str:
            return
        path = Path(path_str)
        try:
            raw = path.read_text(encoding="utf-8-sig")
        except (OSError, UnicodeError) as exc:
            messagebox.showerror("Lỗi đọc tệp", f"Không đọc được tệp {path.name}: {exc}")
            return

        payload: dict[str, Any] = {
            "type": "IMPORT_QUESTIONS",
            "cmd": "IMPORT_QUESTIONS",
            "session_id": "BANK",
            "filename": path.name,
        }
        if len(raw.encode("utf-8")) <= 52000:
            payload["content"] = raw
        else:
            payload["file_path"] = str(path)
        self._send(payload)

    def _open_generate_matrix_dialog(self) -> None:
        sid = self._selected_session_id()
        if not sid:
            messagebox.showinfo("Chọn ca thi", "Vui lòng chọn ca thi đích trước khi sinh đề.")
            return
        self._matrix_dialog_target = sid
        self._send({"type": "QUESTION_SUMMARY", "cmd": "QUESTION_SUMMARY", "session_id": "BANK"})

    def _show_generate_matrix_popup(self, msg: dict[str, Any]) -> None:
        target_sid = getattr(self, "_matrix_dialog_target", "") or self._selected_session_id()
        src_default = str(msg.get("session_id") or "BANK")
        breakdown = msg.get("breakdown") or []

        sample_matrix: dict[str, dict[str, int]] = {}
        summary_lines = []
        total_avail = 0
        for item in breakdown:
            ch = str(item.get("chapter") or "")
            lv = str(item.get("level") or "")
            cnt = int(item.get("count") or 0)
            total_avail += cnt
            summary_lines.append(f"• Chương='{ch or '(trống)'}' | Mức độ='{lv or '(trống)'}' : {cnt} câu")
            if ch and lv:
                sample_matrix.setdefault(ch, {})[lv] = min(cnt, 1)

        if not sample_matrix:
            sample_matrix = {"*": {"*": min(total_avail, 5)}} if total_avail > 0 else {"Chương 1": {"Dễ": 1}}

        win = tk.Toplevel(self.root)
        win.title(f"Sinh đề theo ma trận (TV2) — Ca đích: {target_sid}")
        win.geometry("640x480")
        win.transient(self.root)

        top = tk.Frame(win, padx=12, pady=8)
        top.pack(fill="x")
        session_ids = [s["session_id"] for s in self.sessions] or [target_sid]
        src_choices = ["BANK"]

        tk.Label(top, text="Nguồn câu hỏi:", font=("Segoe UI", 9, "bold")).grid(row=0, column=0, sticky="w", pady=4)
        v_src = tk.StringVar(value="BANK")
        cbo_src = ttk.Combobox(top, textvariable=v_src, values=src_choices, state="readonly", width=16)
        cbo_src.grid(row=0, column=1, padx=6, pady=4, sticky="w")

        tk.Label(top, text="Ca đích:", font=("Segoe UI", 9, "bold")).grid(row=0, column=2, sticky="w", padx=(12, 0), pady=4)
        v_dst = tk.StringVar(value=target_sid)
        ttk.Combobox(top, textvariable=v_dst, values=session_ids, state="readonly", width=16).grid(
            row=0, column=3, padx=6, pady=4, sticky="w"
        )

        tk.Label(top, text="Số câu hỏi (0 = dùng ma trận):", font=("Segoe UI", 9, "bold")).grid(row=1, column=0, sticky="w", pady=4)
        v_count = tk.StringVar(value="0")
        tk.Entry(top, textvariable=v_count, width=18).grid(row=1, column=1, padx=6, pady=4, sticky="w")

        tk.Label(top, text="Seed (tùy chọn):", font=("Segoe UI", 9, "bold")).grid(row=2, column=0, sticky="w", pady=4)
        v_seed = tk.StringVar()
        tk.Entry(top, textvariable=v_seed, width=18).grid(row=2, column=1, padx=6, pady=4, sticky="w")

        tk.Button(
            top,
            text="Xem ngân hàng nguồn",
            bg=THEME["accent_soft"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 8, "bold"),
            relief="flat",
            padx=8,
            pady=3,
            command=lambda: (
                setattr(self, "_matrix_dialog_target", v_dst.get().strip()),
                win.destroy(),
                self._send({"type": "QUESTION_SUMMARY", "cmd": "QUESTION_SUMMARY", "session_id": v_src.get()}),
            ),
        ).grid(row=2, column=2, columnspan=2, sticky="w", padx=12)

        tk.Label(
            win,
            text=f"Thống kê câu hỏi hiện có của nguồn '{src_default}' (tổng {msg.get('question_count', 0)} câu, {msg.get('attempt_count', 0)} lượt thi):",
            font=("Segoe UI", 9, "bold"),
            padx=12,
        ).pack(anchor="w")

        info_box = scrolledtext.ScrolledText(win, height=6, font=("Consolas", 9), bg=THEME["bg_panel"])
        info_box.pack(fill="x", padx=12, pady=(2, 8))
        info_box.insert("end", "\n".join(summary_lines) if summary_lines else "(Nguồn này chưa có câu hỏi nào)")
        info_box.config(state="disabled")

        tk.Label(win, text='Ma trận đề thi (JSON {"Chương": {"Mức độ": số_câu}} hoặc {"*": {"*": số_câu}}):', font=("Segoe UI", 9, "bold"), padx=12).pack(
            anchor="w"
        )
        txt_matrix = scrolledtext.ScrolledText(win, height=8, font=("Consolas", 10))
        txt_matrix.pack(fill="both", expand=True, padx=12, pady=(2, 8))
        txt_matrix.insert("end", json.dumps(sample_matrix, ensure_ascii=False, indent=2))

        def submit() -> None:
            try:
                matrix = json.loads(txt_matrix.get("1.0", "end").strip())
            except json.JSONDecodeError as exc:
                messagebox.showerror("JSON không hợp lệ", f"Lỗi cú pháp JSON ma trận: {exc}", parent=win)
                return
            seed_str = v_seed.get().strip()
            try:
                requested_count = int(v_count.get().strip() or "0")
            except ValueError:
                messagebox.showerror("Sai số câu", "Số câu hỏi phải là số nguyên không âm.", parent=win)
                return
            if requested_count < 0:
                messagebox.showerror("Sai số câu", "Số câu hỏi không được âm.", parent=win)
                return
            if requested_count > 0:
                matrix = {"*": {"*": requested_count}}
            payload: dict[str, Any] = {
                "type": "GENERATE_EXAM",
                "cmd": "GENERATE_EXAM",
                "session_id": v_dst.get().strip(),
                "source_session_id": v_src.get().strip() or target_sid,
                "matrix": matrix,
            }
            if seed_str:
                try:
                    payload["seed"] = int(seed_str)
                except ValueError:
                    messagebox.showerror("Sai seed", "Seed phải là số nguyên.", parent=win)
                    return
            if self._send(payload):
                win.destroy()

        tk.Button(
            win,
            text="Sinh đề theo ma trận",
            bg="#0D9488",
            fg="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief="flat",
            padx=16,
            pady=6,
            cursor="hand2",
            command=submit,
        ).pack(pady=(0, 10))

    def _open_students_dialog(self) -> None:
        if self._students_win is not None and self._students_win.winfo_exists():
            self._students_win.lift()
            self._send({"type": "LIST_STUDENTS", "cmd": "LIST_STUDENTS"})
            return

        win = tk.Toplevel(self.root)
        win.title("Quản lý danh sách thí sinh")
        win.geometry("620x460")
        win.transient(self.root)
        self._students_win = win

        add_bar = tk.Frame(win, padx=10, pady=8)
        add_bar.pack(fill="x")
        v_m = tk.StringVar()
        v_n = tk.StringVar()
        v_c = tk.StringVar()

        tk.Label(add_bar, text="MSSV:").grid(row=0, column=0, sticky="w")
        tk.Entry(add_bar, textvariable=v_m, width=14).grid(row=0, column=1, padx=4)
        tk.Label(add_bar, text="Họ tên:").grid(row=0, column=2, sticky="w")
        tk.Entry(add_bar, textvariable=v_n, width=20).grid(row=0, column=3, padx=4)
        tk.Label(add_bar, text="Lớp:").grid(row=0, column=4, sticky="w")
        tk.Entry(add_bar, textvariable=v_c, width=10).grid(row=0, column=5, padx=4)

        def add_one() -> None:
            m = v_m.get().strip()
            if not m:
                messagebox.showwarning("Thiếu MSSV", "Vui lòng nhập MSSV.", parent=win)
                return
            self._send({
                "type": "IMPORT_STUDENTS",
                "cmd": "IMPORT_STUDENTS",
                "students": [{"mssv": m, "full_name": v_n.get().strip() or m, "class_name": v_c.get().strip()}],
            })
            v_m.set("")
            v_n.set("")
            v_c.set("")

        def import_csv() -> None:
            p = filedialog.askopenfilename(
                title="Chọn tệp CSV danh sách thí sinh (mssv,full_name,class_name)",
                filetypes=[("CSV", "*.csv"), ("Text", "*.txt")],
                parent=win,
            )
            if not p:
                return
            try:
                raw = Path(p).read_text(encoding="utf-8-sig")
            except (OSError, UnicodeError) as exc:
                messagebox.showerror("Lỗi đọc tệp", str(exc), parent=win)
                return
            self._send({"type": "IMPORT_STUDENTS", "cmd": "IMPORT_STUDENTS", "csv_content": raw})

        tk.Button(add_bar, text="Thêm SV", bg=THEME["accent"], fg="#FFFFFF", relief="flat", padx=8, command=add_one).grid(
            row=0, column=6, padx=4
        )
        tk.Button(add_bar, text="Nhập CSV", bg="#7C3AED", fg="#FFFFFF", relief="flat", padx=8, command=import_csv).grid(
            row=0, column=7, padx=4
        )

        tree = ttk.Treeview(win, columns=("mssv", "full_name", "class_name"), show="headings")
        tree.heading("mssv", text="MSSV")
        tree.heading("full_name", text="Họ và tên")
        tree.heading("class_name", text="Lớp")
        tree.column("mssv", width=130, anchor="center")
        tree.column("full_name", width=300, anchor="w")
        tree.column("class_name", width=130, anchor="center")
        tree.pack(fill="both", expand=True, padx=10, pady=(0, 10))
        self._students_tree = tree

        self._send({"type": "LIST_STUDENTS", "cmd": "LIST_STUDENTS"})

    def _populate_students_tree(self, students: list[dict[str, Any]]) -> None:
        if self._students_tree is None or not self._students_tree.winfo_exists():
            return
        for iid in self._students_tree.get_children():
            self._students_tree.delete(iid)
        for st in students:
            self._students_tree.insert("", "end", values=(st.get("mssv", ""), st.get("full_name", ""), st.get("class_name", "")))

    def _cmd_send_chat(self) -> None:
        text = self.var_chat.get().strip()
        if not text:
            return
        if self.var_chat_private.get():
            row = self._selected_row()
            if row is None:
                messagebox.showinfo("Chọn thí sinh", "Hãy chọn một thí sinh trong bảng để nhắn riêng.")
                return
            self._send({"type": "CHAT_PRIVATE", "cmd": "CHAT_PRIVATE", "to": row["mssv"], "text": text})
            self._log_event(f"[Riêng -> {row['mssv']}] {text}")
        else:
            self._send({"type": "CHAT_PUBLIC", "cmd": "CHAT_PUBLIC", "text": text})
        self.var_chat.set("")

    # ------------------------------------------------------------------
    # CẬP NHẬT GIAO DIỆN TỪ HÀNG ĐỢI & ĐỒNG HỒ
    # ------------------------------------------------------------------
    def _log_event(self, text: str) -> None:
        ts = time.strftime("%H:%M:%S")
        self.txt_events.config(state="normal")
        self.txt_events.insert("end", f"[{ts}] {text}\n")
        self.txt_events.see("end")
        self.txt_events.config(state="disabled")

    def _poll_queues(self) -> None:
        if self._closing:
            return
        try:
            try:
                while True:
                    found = self._discover_queue.get_nowait()
                    self._on_discover_done(found)
            except queue.Empty:
                pass

            if self.net is not None:
                try:
                    while True:
                        msg = self.net.incoming_queue.get_nowait()
                        self._handle_server_message(msg)
                except queue.Empty:
                    pass
        except Exception as exc:
            self._log_event(f"[Lỗi xử lý UI] {exc}")
        finally:
            if not self._closing:
                self.root.after(UI_POLL_MS, self._poll_queues)

    def _tick_ui_clock(self) -> None:
        if self._closing:
            return
        if self._server_time_base > 0:
            approx_srv = self._server_time_base + (time.monotonic() - self._server_mono_base)
            self.lbl_server_clock.config(text=f"Giờ Server: {time.strftime('%H:%M:%S', time.localtime(approx_srv))}")
            # Cập nhật đếm ngược mượt giữa các gói MONITOR_DATA (2 giây/lần)
            elapsed = int(time.monotonic() - self._last_monitor_at) if self._last_monitor_at else 0
            for iid, row in self._tree_items.items():
                if str(row.get("status")) == "IN_PROGRESS":
                    rem = max(0, int(row.get("remaining_sec", 0)) - elapsed)
                    self.tree.set(iid, "remaining", format_mmss(rem))
        self.root.after(1000, self._tick_ui_clock)

    def _sync_server_clock(self, srv_ts: Any) -> None:
        if srv_ts is None:
            return
        try:
            self._server_time_base = float(srv_ts)
            self._server_mono_base = time.monotonic()
        except (TypeError, ValueError):
            pass

    def _update_sessions_combo(self, sessions: list[dict[str, Any]]) -> None:
        self.sessions = list(sessions)
        values = [f"{s['session_id']} — {s.get('title', '')} ({s.get('status', '')})" for s in self.sessions]
        self.cbo_session["values"] = values
        if not values:
            self.var_session.set("")
            self._update_session_status_label()
            return
        selected_idx = 0
        if self.active_session_id:
            for idx, s in enumerate(self.sessions):
                if s["session_id"] == self.active_session_id:
                    selected_idx = idx
                    break
            else:
                self.active_session_id = str(self.sessions[0]["session_id"])
        else:
            self.active_session_id = str(self.sessions[0]["session_id"])
        self.cbo_session.current(selected_idx)
        self.var_session.set(values[selected_idx])
        self._update_session_status_label()

    def _render_monitor_table(self) -> None:
        selected_aid = (self._selected_row() or {}).get("attempt_id")
        flt = self.var_filter.get().strip().lower()
        for iid in self.tree.get_children():
            self.tree.delete(iid)
        self._tree_items.clear()

        elapsed = int(time.monotonic() - self._last_monitor_at) if self._last_monitor_at else 0
        for row in self._monitor_rows:
            mssv = str(row.get("mssv", ""))
            name = str(row.get("full_name", ""))
            if flt and flt not in mssv.lower() and flt not in name.lower():
                continue
            status = str(row.get("status", ""))
            online = bool(row.get("online"))
            rem = max(0, int(row.get("remaining_sec", 0)) - elapsed) if status == "IN_PROGRESS" else 0
            extra = int(row.get("extra_sec", 0))
            score = row.get("score")
            score_str = f"{score:.2f}" if isinstance(score, (int, float)) else "-"
            tag = (
                "kicked"
                if status == "KICKED"
                else "timeout"
                if status == "TIMEOUT"
                else "done"
                if status == "SUBMITTED"
                else "online"
                if online
                else "offline"
            )
            iid = self.tree.insert(
                "",
                "end",
                values=(
                    mssv,
                    name,
                    status,
                    "Online" if online else "Offline",
                    row.get("ip") or "-",
                    f"{row.get('answered', 0)}/{row.get('total', 0)}",
                    format_mmss(rem) if status == "IN_PROGRESS" else "-",
                    f"+{extra}s" if extra else "-",
                    score_str,
                    row.get("reason") or "",
                ),
                tags=(tag,),
            )
            self._tree_items[iid] = row
            if selected_aid and row.get("attempt_id") == selected_aid:
                self.tree.selection_set(iid)

    def _show_results_popup(self, msg: dict[str, Any]) -> None:
        win = tk.Toplevel(self.root)
        win.title(f"Kết quả & Thống kê câu hỏi — Ca {msg.get('session_id', '')}")
        win.geometry("820x540")
        txt = scrolledtext.ScrolledText(win, wrap="word", font=("Consolas", 10))
        txt.pack(fill="both", expand=True, padx=10, pady=10)
        summary = msg.get("summary") or msg.get("stats") or {}
        title = msg.get("session_title") or msg.get("title") or ""
        total_students = summary.get("total_students", summary.get("total_attempts", 0))
        submitted_count = summary.get("submitted_count", 0)
        avg_score = summary.get("avg_score", 0)
        max_score = summary.get("max_score", 0)
        min_score = summary.get("min_score", 0)

        lines = [
            f"CA THI: {msg.get('session_id', '')} — {title} ({msg.get('session_status', '')})",
            f"Tổng thí sinh: {total_students} | Đã hoàn thành: {submitted_count} | "
            f"Điểm TB: {avg_score} | Cao nhất: {max_score} | Thấp nhất: {min_score}",
            "=" * 84,
            "1. BẢNG ĐIỂM THÍ SINH",
            f"{'MSSV':<13} {'Họ tên':<22} {'Trạng thái':<11} {'Điểm':<8} {'Giờ nộp':<20} {'Ghi chú'}",
            "-" * 84,
        ]
        for r in msg.get("scoreboard") or msg.get("results") or []:
            score_val = r.get("score")
            score_txt = f"{score_val:.2f}" if isinstance(score_val, (int, float)) else str(score_val or "-")
            lines.append(
                f"{str(r.get('mssv', '')):<13} {str(r.get('full_name', ''))[:21]:<22} "
                f"{str(r.get('status', '')):<11} {score_txt:<8} "
                f"{str(r.get('completed_at') or '-'):<20} {str(r.get('submit_reason') or '')}"
            )

        q_stats = msg.get("question_stats") or []
        lines.extend([
            "",
            "=" * 84,
            "2. THỐNG KÊ TỪNG CÂU HỎI",
            f"{'QID':<6} {'Chương / Mức':<22} {'Đúng':<7} {'Sai':<7} {'Bỏ':<7} {'Tỉ lệ đúng':<11} {'Nội dung'}",
            "-" * 84,
        ])
        for q in q_stats:
            ch_lv = f"{q.get('chapter') or '-'}/{q.get('level') or '-'}"
            lines.append(
                f"{str(q.get('qid', '')):<6} {ch_lv[:21]:<22} "
                f"{str(q.get('correct_count', 0)):<7} {str(q.get('wrong_count', 0)):<7} "
                f"{str(q.get('blank_count', 0)):<7} {str(q.get('correct_rate', 0)) + '%':<11} "
                f"{str(q.get('content', ''))[:45]}"
            )
        txt.insert("end", "\n".join(lines))
        txt.config(state="disabled")

    def _handle_server_message(self, msg: dict[str, Any]) -> None:
        mtype = get_msg_type(msg)
        self._sync_server_clock(msg.get("server_time"))

        if mtype == "LOGIN_OK":
            self.full_name = str(msg.get("full_name") or self.username)
            self.lbl_sup_info.config(text=f"Giám thị: {self.full_name} ({self.username})")
            self.lbl_conn_state.config(text="● Đã kết nối", fg="#4ADE80")
            self._update_bank_count_label(msg.get("bank_count", msg.get("question_count")))
            self._update_sessions_combo(msg.get("sessions") or [])
            self._show_screen(self.frame_dash)
            self._log_event(f"Đăng nhập giám thị '{self.username}' thành công.")
            if self.active_session_id:
                self._cmd_monitor()
            return

        if mtype == "SESSIONS":
            sessions_list = msg.get("sessions") or []
            self._update_sessions_combo(sessions_list)
            self._update_bank_count_label(msg.get("bank_count"))
            if self._manual_list_refresh:
                self._manual_list_refresh = False
                self._log_event(
                    f"Đã làm mới DS ca ({len(sessions_list)} ca; Kho BANK: {self._bank_count} câu)."
                )
            return

        if mtype == "MONITOR_DATA":
            sid = str(msg.get("session_id") or "")
            if sid != self.active_session_id and self.active_session_id:
                return
            self._monitor_rows = list(msg.get("rows") or [])
            self._last_monitor_at = time.monotonic()
            session_status = str(msg.get("session_status") or "").strip().upper()
            if session_status or "lock_ip" in msg:
                for item in self.sessions:
                    if item.get("session_id") == sid:
                        if session_status:
                            item["status"] = session_status
                        if "lock_ip" in msg:
                            item["lock_ip"] = bool(msg["lock_ip"])
                self._update_session_status_label()
            s = msg.get("summary") or {}
            self.lbl_summary.config(
                text=(
                    f"Tổng: {s.get('total', 0)} | Online: {s.get('online', 0)} | "
                    f"Đang làm: {s.get('in_progress', 0)} | Đã nộp: {s.get('submitted', 0)} | "
                    f"Hết giờ: {s.get('timeout', 0)} | KICK: {s.get('kicked', 0)}"
                )
            )
            self._render_monitor_table()
            if self._manual_monitor_refresh:
                self._manual_monitor_refresh = False
                self._log_event(
                    f"Đang theo dõi ca {sid} (Trạng thái: {session_status or 'N/A'}, {len(self._monitor_rows)} thí sinh)."
                )
            return

        if mtype == "SESSION_STATUS":
            self._log_event(
                f"Ca {msg.get('session_id')} -> {msg.get('status')} (đã thu {msg.get('collected', 0)} bài)"
            )
            self._cmd_list_sessions()
            self._cmd_monitor()
            return

        if mtype == "EXTENDED":
            self._log_event(
                f"Đã gia hạn +{msg.get('added_sec')}s cho {msg.get('count')} thí sinh "
                f"({', '.join(msg.get('targets') or [])})."
            )
            self._cmd_monitor()
            return

        if mtype == "KICKED":
            self._log_event(
                f"Đã KICK {msg.get('mssv')} (điểm thu: {msg.get('score')}, lý do: {msg.get('reason')})."
            )
            self._cmd_monitor()
            return

        if mtype == "RESULTS":
            self._show_results_popup(msg)
            return

        if mtype in ("EXPORTED", "EXPORT"):
            path = msg.get("file_path") or msg.get("path") or ""
            self._log_event(f"Xuất CSV thành công trên Server: {path}")
            messagebox.showinfo("Xuất báo cáo CSV", f"Đã xuất file báo cáo trên máy Server:\n{path}")
            return

        if mtype == "SESSION_REVIEW_UPDATED":
            sid = str(msg.get("session_id") or "")
            enabled = bool(msg.get("review_enabled", False))
            for item in self.sessions:
                if str(item.get("session_id")) == sid:
                    item["review_enabled"] = enabled
            self._update_session_status_label()
            messagebox.showinfo(
                "Đã cập nhật quyền xem lại",
                f"Ca {sid}: {'ĐÃ BẬT' if enabled else 'ĐÃ TẮT'} quyền xem lại bài.",
            )
            return

        if mtype == "SESSION_CREATED":
            self._update_sessions_combo(msg.get("sessions") or [])
            if "bank_count" in msg:
                self._update_bank_count_label(msg.get("bank_count"))
            created_sid = str(msg.get("session_id") or "")
            self._log_event(
                f"Đã tạo/cập nhật ca {created_sid} ({msg.get('status')}); Kho (BANK): {self._bank_count} câu."
            )
            self._send({"type": "QUESTION_SUMMARY", "cmd": "QUESTION_SUMMARY", "session_id": created_sid})
            self._send({"type": "QUESTION_SUMMARY", "cmd": "QUESTION_SUMMARY", "session_id": "BANK"})
            self._cmd_monitor()
            if self._bank_count == 0 and messagebox.askyesno(
                "Nạp ngân hàng câu hỏi mới",
                f"Đã tạo ca {created_sid} và giải phóng Kho (BANK) về 0 câu.\n"
                "Bạn có muốn chọn tệp (.gift / .csv) để nhập ngân hàng câu hỏi ngay không?",
            ):
                self._cmd_import_questions()
            else:
                self._pending_create_exam_count = 0
                self._pending_create_exam_session = ""
            return

        if mtype == "QUESTIONS_IMPORTED":
            self._update_bank_count_label(msg.get("bank_count"))
            skipped_n = int(msg.get("skipped") or 0)
            warnings_list = msg.get("warnings") or []
            self._log_event(
                f"Đã nhập +{msg.get('imported')} câu vào {msg.get('session_id')} "
                f"(bỏ qua {skipped_n} câu không hỗ trợ; tổng {msg.get('question_count')} câu)."
            )
            for w in warnings_list:
                self._log_event(f"  ⚠ {w}")
            self._cmd_list_sessions()
            detail = (
                f"Đã nhập {msg.get('imported')}/{msg.get('total')} câu vào {msg.get('session_id')}.\n"
                f"Tổng số câu hiện có: {msg.get('question_count')}"
            )
            if warnings_list:
                detail += f"\n\nĐã bỏ qua {skipped_n} câu không hỗ trợ:\n• " + "\n• ".join(str(w) for w in warnings_list[:5])
            messagebox.showinfo("Nhập câu hỏi thành công", detail)
            if self._pending_create_exam_count > 0 and self._pending_create_exam_session:
                target_sid = self._pending_create_exam_session
                requested_count = self._pending_create_exam_count
                self._pending_create_exam_count = 0
                self._pending_create_exam_session = ""
                self._send({
                    "type": "GENERATE_EXAM",
                    "cmd": "GENERATE_EXAM",
                    "session_id": target_sid,
                    "source_session_id": "BANK",
                    "matrix": {"*": {"*": requested_count}},
                })
            return

        if mtype == "QUESTION_SUMMARY_DATA":
            sid_sum = str(msg.get("session_id") or "")
            if sid_sum == "BANK":
                self._update_bank_count_label(msg.get("question_count"))
                if self._matrix_dialog_target:
                    self._show_generate_matrix_popup(msg)
                return
            if sid_sum and sid_sum != "BANK":
                for item in self.sessions:
                    if item.get("session_id") == sid_sum:
                        item["question_count"] = int(msg.get("question_count") or 0)
                if sid_sum == self.active_session_id:
                    self._update_session_status_label()
            return

        if mtype == "SWITCH_ALLOWED":
            target = "cả ca" if msg.get("all") else msg.get("mssv")
            self._log_event(f"Đã cấp phép đổi máy cho {target} (ca {msg.get('session_id')}).")
            return

        if mtype == "STUDENTS_LIST":
            self._populate_students_tree(msg.get("students") or [])
            return

        if mtype == "STUDENTS_IMPORTED":
            students = msg.get("students") or []
            self._populate_students_tree(students)
            self._log_event(f"Đã cập nhật {msg.get('imported', 0)} thí sinh vào danh sách.")
            messagebox.showinfo("Danh sách thí sinh", f"Đã thêm/cập nhật {msg.get('imported', 0)} thí sinh.")
            return

        if mtype == "EXAM_GENERATED":
            self._matrix_dialog_target = ""
            self._log_event(
                f"Đã sinh đề {msg.get('total')} câu cho ca {msg.get('session_id')} "
                f"(nguồn {msg.get('source_session_id')})."
            )
            self._cmd_list_sessions()
            self._cmd_monitor()
            messagebox.showinfo(
                "Sinh đề thành công",
                f"Đã sinh {msg.get('total')} câu hỏi cho ca {msg.get('session_id')} theo ma trận.",
            )
            return

        if mtype == "EVENT":
            self._log_event(f"[{msg.get('event', 'EVENT')}] {msg.get('message', '')}")
            return

        if mtype in ("CHAT_PUBLIC", "CHAT_PRIVATE"):
            if msg.get("delivered"):
                return
            sender = msg.get("from") or msg.get("sender_name") or "User"
            sender_id = str(msg.get("sender_id") or "").strip()
            sender_role = str(msg.get("sender_role") or "").lower()
            scope = str(msg.get("scope") or "").upper()
            body = msg.get("message") or msg.get("text") or ""
            if scope == "SUPERVISOR_SUPPORT":
                who = f"{sender_id} ({sender})" if sender_id else sender
                self._log_event(f"[Hỗ trợ - {who}] {body}")
            elif mtype == "CHAT_PRIVATE":
                who = f"{sender_id} ({sender})" if sender_id and sender_role == "student" else sender
                self._log_event(f"[Riêng - {who}] {body}")
            else:
                self._log_event(f"[Phòng thi] {sender}: {body}")
            return

        if mtype == "NOTICE":
            self._log_event(f"[THÔNG BÁO] {msg.get('message', '')}")
            return

        if mtype == EVT_DISCONNECTED:
            self.lbl_conn_state.config(text="● Đang nối lại...", fg="#FACC15")
            self._log_event("Mất kết nối tới Server, đang thử nối lại...")
            return

        if mtype == EVT_RECONNECTED:
            self.lbl_conn_state.config(text="● Đã nối lại", fg="#4ADE80")
            self._log_event("Đã kết nối lại Server, đang khôi phục phiên giám thị...")
            return

        if mtype == EVT_RECONNECT_FAILED:
            self.lbl_conn_state.config(text="● Mất kết nối", fg="#F87171")
            messagebox.showerror("Mất kết nối", "Không thể nối lại Server. Vui lòng đăng nhập lại.")
            return

        if mtype in ("ERROR", "ERR"):
            code = msg.get("code", "")
            text = msg.get("message") or "Có lỗi xảy ra"
            if msg.get("ref_cmd") == "LOGIN":
                self.lbl_login_status.config(text=f"[{code}] {text}", fg=THEME["danger"])
            else:
                self._log_event(f"[LỖI {code}] {text}")
                messagebox.showwarning(f"Lỗi {code}", str(text))

    def quit_app(self) -> None:
        if self._closing:
            return
        self._closing = True
        if self.net is not None:
            self.net.close(send_quit_first=True)
            self.net = None
        self.root.destroy()


def run_supervisor_selftest() -> int:
    """Kiểm thử tự động luồng Giám thị không cần mở cửa sổ GUI."""
    import logging
    import tempfile
    from pathlib import Path
    from db_manager import ExamDatabase
    from server_core import ExamServer

    def _wait_type(target_type: str, timeout: float = 3.0) -> dict[str, Any]:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            pkt = net.incoming_queue.get(timeout=max(0.1, deadline - time.monotonic()))
            if get_msg_type(pkt) == target_type:
                return pkt
        raise AssertionError(f"Không nhận được {target_type} trong {timeout}s")

    print("[SELFTEST] Bắt đầu kiểm thử Supervisor GUI + Server TV3...")
    net_logger = logging.getLogger("client_network")
    prev_level = net_logger.level
    net_logger.setLevel(logging.ERROR)  # Tạm ẩn cảnh báo WinError 10038 khi Winsock đóng luồng đọc
    try:
        with tempfile.TemporaryDirectory() as tmpdir:
            db = ExamDatabase(Path(tmpdir) / "selftest.db")
            db.seed_demo_data(DEFAULT_SUPERVISOR_USER, DEFAULT_SUPERVISOR_PASS)
            srv = ExamServer(db, host="127.0.0.1", port=0, udp_port=None)
            srv.start()
            try:
                net = ClientNetworkManager(host="127.0.0.1", port=srv.port, auto_reconnect=False)
                net.connect()
                net.start()
                try:
                    net.send_message(
                        {
                            "type": "LOGIN",
                            "cmd": "LOGIN",
                            "role": "supervisor",
                            "username": DEFAULT_SUPERVISOR_USER,
                            "pass": DEFAULT_SUPERVISOR_PASS,
                        }
                    )
                    login_ok = _wait_type("LOGIN_OK")
                    assert login_ok.get("role") == "supervisor"

                    net.send_message({"type": "MONITOR", "cmd": "MONITOR", "session_id": "CA01", "subscribe": True})
                    mon = _wait_type("MONITOR_DATA")
                    assert mon.get("session_id") == "CA01"

                    net.send_message({"type": "LIST_SESSIONS", "cmd": "LIST_SESSIONS"})
                    sess = _wait_type("SESSIONS")
                    assert len(sess.get("sessions", [])) >= 2

                    net.send_quit()
                    _wait_type("_NET_DISCONNECTED")
                finally:
                    net.close(send_quit_first=False)
            finally:
                srv.stop()
                db.close()
    finally:
        net_logger.setLevel(prev_level)

    assert format_mmss(125) == "02:05"
    assert format_mmss(3661) == "01:01:01"
    print("[SELFTEST] Supervisor GUI + TV3 backend OK!")
    return 0
def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="LTM17 - Giao diện Giám thị (TV3 - Ngô Nguyên Ngọc)")
    parser.add_argument("--host", default=DEFAULT_CLIENT_HOST, help="Địa chỉ Server (mặc định 127.0.0.1)")
    parser.add_argument("--port", type=int, default=TCP_PORT, help="Cổng TCP Server (mặc định 9011)")
    parser.add_argument("--udp-port", type=int, default=UDP_DISCOVER_PORT, help="Cổng UDP Broadcast (8011)")
    parser.add_argument("--user", default=DEFAULT_SUPERVISOR_USER, help="Tài khoản giám thị gợi ý")
    parser.add_argument("--selftest", action="store_true", help="Chạy kiểm thử không cần màn hình")
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.selftest:
        return run_supervisor_selftest()
    root = tk.Tk()
    SupervisorWindow(root, args.host, args.port, args.udp_port, default_user=args.user)
    root.mainloop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
# --- KẾT THÚC PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) ---