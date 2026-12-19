"""Giao diện thí sinh LTM17 (Hệ thống Thi trắc nghiệm phòng máy - Nhóm 11).

Người thực hiện:
- [TV4 - Đinh Thị Mỹ Duyên - 3120224037]: Kế thừa kiến trúc đa luồng + Queue +
  root.after(50, ...), khung chat phòng thi và cờ --selftest từ gui_chat_client.py
  (Bài tập 7); xây dựng 3 màn hình thi giao diện Vàng Pastel có điểm nhấn, hiệu ứng
  chọn đáp án, lưới điều hướng, đánh dấu xem lại, đồng hồ đếm ngược, tự lưu ngoại tuyến
  qua ClientNetworkManager.save_queue và khôi phục giao diện khi mất mạng.

Lệnh chạy giao diện:
    python student_gui.py --host 127.0.0.1 --port 9011 --udp-port 8011
Lệnh kiểm thử không cần màn hình:
    python student_gui.py --host 127.0.0.1 --port 9011 --udp-port 8011 --selftest
"""

from __future__ import annotations

import argparse
import json
import queue
import sys
import threading
import tkinter as tk
from tkinter import messagebox, ttk
from typing import Any

from client_network import (
    EVT_DISCONNECTED,
    EVT_RECONNECT_FAILED,
    EVT_RECONNECTED,
    ClientNetworkManager,
    discover_server,
    run_selftest,
    validate_host,
)
from config import DEFAULT_CLIENT_HOST, TCP_PORT, UDP_DISCOVER_PORT, UI_POLL_MS
from protocol import get_msg_type

# --- BẮT ĐẦU PHẦN CỦA TV4: ĐINH THỊ MỸ DUYÊN (3120224037) ---
# ==============================================================================
# BẢNG MÀU VÀNG PASTEL CHỦ ĐẠO & ĐIỂM NHẤN
# ==============================================================================
THEME = {
    "bg_main": "#FFFDF2",          # Nền chính vàng kem pastel siêu dịu mắt
    "bg_card": "#FFF8DC",          # Nền thẻ / khung câu hỏi (Cornsilk pastel)
    "bg_topbar": "#FEF3C7",        # Thanh tiêu đề trên cùng (Amber 100)
    "bg_input": "#FFFFFF",         # Ô nhập liệu trắng sạch
    "accent": "#F59E0B",           # Điểm nhấn vàng cam hổ phách (Amber 500)
    "accent_hover": "#D97706",     # Điểm nhấn đậm khi hover / tiêu đề
    "accent_soft": "#FDE68A",      # Điểm nhấn phụ (Amber 200)
    "opt_normal": "#FFFBEB",       # Thẻ đáp án chưa chọn
    "opt_hover": "#FEF3C7",        # Thẻ đáp án khi di chuột qua
    "opt_selected": "#FDE047",     # Thẻ đáp án ĐƯỢC CHỌN (vàng chanh nổi bật)
    "opt_flash": "#BEF264",        # Hiệu ứng nháy xanh chanh khi vừa chọn / SAVED
    "nav_empty": "#FFFFFF",        # Ô lưới câu hỏi: chưa làm
    "nav_done": "#BBF7D0",         # Ô lưới câu hỏi: đã làm (xanh mint pastel)
    "nav_review": "#FDBA74",       # Ô lưới câu hỏi: đánh dấu xem lại (cam đào pastel)
    "text_dark": "#3F2E18",        # Chữ nâu trầm ấm (độ tương phản cao trên nền vàng)
    "text_muted": "#786246",       # Chữ phụ nâu nhạt
    "success": "#15803D",          # Xanh lá trạng thái đã lưu
    "danger": "#B91C1C",           # Đỏ cảnh báo / đồng hồ gấp
    "border": "#E7D59B",           # Viền vàng cát nhẹ
}


class CuaSoThi:
    """Giao diện thí sinh Tkinter (kế thừa từ CuaSoChat Bài tập 7, chủ đề Vàng Pastel)."""

    def __init__(self, root: tk.Tk, default_host: str, default_port: int, udp_port: int) -> None:
        self.root = root
        self.default_host = default_host
        self.default_port = default_port
        self.udp_port = udp_port

        self.root.title("LTM17 — Phòng Thi Trắc Nghiệm Trực Tuyến (Nhóm 11)")
        self.root.geometry("680x720+685+0")
        self.root.minsize(560, 520)
        self.root.configure(bg=THEME["bg_main"])
        self.root.protocol("WM_DELETE_WINDOW", self.thoat)

        self.mang: ClientNetworkManager | None = None
        self._discover_queue: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self._da_thoat = False

        # Trạng thái bài thi
        self.mssv = ""
        self.session_id = ""
        self._attempt_id = ""
        self.questions: list[dict[str, Any]] = []
        self.answers: dict[str, list[str]] = {}
        self.review_set: set[str] = set()
        self.current_idx = 0
        self.remaining_sec = 0
        self._exam_locked = False
        self._timer_running = False
        self._nav_buttons: list[tk.Button] = []
        self._option_cards: list[dict[str, Any]] = []

        self.frame_login = tk.Frame(self.root, bg=THEME["bg_main"], padx=24, pady=24)
        self.frame_exam = tk.Frame(self.root, bg=THEME["bg_main"], padx=12, pady=10)
        self.frame_result = tk.Frame(self.root, bg=THEME["bg_main"], padx=24, pady=24)

        self._build_login_ui()
        self._build_exam_ui()
        self._build_result_ui()
        self._show_screen(self.frame_login)

        # Vòng lặp chính duy nhất trên luồng UI để nhận cả kết quả UDP Discover lẫn sự kiện TCP
        self.root.after(UI_POLL_MS, self.nhan)

    def _show_screen(self, target: tk.Frame) -> None:
        for fr in (self.frame_login, self.frame_exam, self.frame_result):
            fr.pack_forget()
        target.pack(fill="both", expand=True)

    # ------------------------------------------------------------------
    # MÀN HÌNH 1: ĐĂNG NHẬP & DÒ SERVER (UDP BROADCAST 8011)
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
        card.place(relx=0.5, rely=0.46, anchor="center")

        banner = tk.Frame(card, bg=THEME["accent"], height=6)
        banner.grid(row=0, column=0, columnspan=3, sticky="ew", pady=(0, 14))

        tk.Label(
            card,
            text="✦ ĐĂNG NHẬP PHÒNG THI LTM17 ✦",
            bg=THEME["bg_card"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 14, "bold"),
        ).grid(row=1, column=0, columnspan=3, pady=(0, 4))

        tk.Label(
            card,
            text="Nhóm 11 • Mạng LAN Phòng Máy (TCP 9011 / UDP 8011)",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 9, "italic"),
        ).grid(row=2, column=0, columnspan=3, pady=(0, 14))

        lbl_opts = {"bg": THEME["bg_card"], "fg": THEME["text_dark"], "font": ("Segoe UI", 10, "bold")}
        ent_opts = {
            "bg": THEME["bg_input"],
            "fg": THEME["text_dark"],
            "font": ("Segoe UI", 10),
            "relief": "flat",
            "highlightbackground": THEME["border"],
            "highlightthickness": 1,
            "highlightcolor": THEME["accent"],
        }

        tk.Label(card, text="Địa chỉ Server (IP):", **lbl_opts).grid(row=3, column=0, sticky="w", pady=6)
        self.var_host = tk.StringVar(value=self.default_host)
        tk.Entry(card, textvariable=self.var_host, width=24, **ent_opts).grid(row=3, column=1, padx=8, pady=6, ipady=4)

        self.btn_discover = tk.Button(
            card,
            text="🔍 Dò Server LAN",
            bg=THEME["accent_soft"],
            fg=THEME["text_dark"],
            activebackground=THEME["accent"],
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
        tk.Entry(card, textvariable=self.var_port, width=24, **ent_opts).grid(row=4, column=1, padx=8, pady=6, ipady=4)

        tk.Label(card, text="Mã số sinh viên (MSSV):", **lbl_opts).grid(row=5, column=0, sticky="w", pady=6)
        self.var_mssv = tk.StringVar()
        tk.Entry(card, textvariable=self.var_mssv, width=24, **ent_opts).grid(row=5, column=1, padx=8, pady=6, ipady=4)

        tk.Label(card, text="Mã ca thi:", **lbl_opts).grid(row=6, column=0, sticky="w", pady=6)
        self.var_session = tk.StringVar(value="CA01")
        tk.Entry(card, textvariable=self.var_session, width=24, **ent_opts).grid(
            row=6, column=1, padx=8, pady=6, ipady=4
        )

        tk.Label(card, text="Mật khẩu ca thi:", **lbl_opts).grid(row=7, column=0, sticky="w", pady=6)
        self.var_pass = tk.StringVar()
        ent_pass = tk.Entry(card, textvariable=self.var_pass, width=24, show="●", **ent_opts)
        ent_pass.grid(row=7, column=1, padx=8, pady=6, ipady=4)
        ent_pass.bind("<Return>", lambda _e: self._on_login_click())

        self.lbl_login_status = tk.Label(
            card,
            text="Sẵn sàng kết nối tới phòng thi.",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 9, "italic"),
        )
        self.lbl_login_status.grid(row=8, column=0, columnspan=3, pady=(10, 6))

        self.btn_login = tk.Button(
            card,
            text="VÀO PHÒNG THI ➜",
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
        self.btn_login.grid(row=9, column=0, columnspan=3, pady=(6, 0))

    def _on_discover_click(self) -> None:
        self.btn_discover.config(state="disabled")
        self.lbl_login_status.config(
            text=f"Đang phát UDP Broadcast tìm Server trên cổng {self.udp_port}...", fg=THEME["accent_hover"]
        )

        def worker() -> None:
            found = discover_server(udp_port=self.udp_port, max_retries=3, base_timeout=0.8)
            self._discover_queue.put(found)

        threading.Thread(target=worker, name="udp-discover-ui", daemon=True).start()

    def _on_discover_done(self, found: dict[str, Any] | None) -> None:
        self.btn_discover.config(state="normal")
        if found:
            self.var_host.set(str(found["host"]))
            self.var_port.set(str(found["tcp_port"]))
            self.lbl_login_status.config(
                text=f"✔ Tìm thấy Server: {found['host']}:{found['tcp_port']} ({found.get('title', '')})",
                fg=THEME["success"],
            )
        else:
            self.lbl_login_status.config(
                text="✘ Không tìm thấy Server tự động qua LAN. Hãy nhập IP thủ công.",
                fg=THEME["danger"],
            )

    def _on_login_click(self) -> None:
        try:
            host = validate_host(self.var_host.get())
            port = int(self.var_port.get().strip())
            if not (1 <= port <= 65535):
                raise ValueError("Cổng TCP phải nằm trong khoảng 1..65535")
        except ValueError as exc:
            messagebox.showerror("Lỗi địa chỉ mạng", str(exc))
            return

        mssv = self.var_mssv.get().strip()
        session_id = self.var_session.get().strip()
        password = self.var_pass.get().strip()
        if not mssv or not session_id or not password:
            messagebox.showwarning("Thiếu thông tin", "Vui lòng nhập đầy đủ MSSV, Mã ca và Mật khẩu ca.")
            return

        if self.mang is not None:
            self.mang.close(send_quit_first=False)

        self.mssv = mssv
        self.session_id = session_id

        try:
            self.mang = ClientNetworkManager(host=host, port=port, auto_reconnect=True)
            self.mang.save_queue.set_login_credentials(mssv, session_id, password)
            self.mang.connect()
            self.mang.start()
        except Exception as exc:
            messagebox.showerror("Lỗi kết nối", str(exc))
            return

        self.lbl_login_status.config(text="Đang xác thực thí sinh...", fg=THEME["accent_hover"])
        self.mang.send_message(self.mang.save_queue.get_login_packet())

    # ------------------------------------------------------------------
    # MÀN HÌNH 2: PHÒNG THI CHÍNH (VÀNG PASTEL + HIỆU ỨNG CHỌN ĐÁP ÁN)
    # ------------------------------------------------------------------
    def _build_exam_ui(self) -> None:
        top_bar = tk.Frame(
            self.frame_exam,
            bg=THEME["bg_topbar"],
            padx=14,
            pady=10,
            highlightbackground=THEME["accent"],
            highlightthickness=1,
        )
        top_bar.pack(fill="x", pady=(0, 10))

        self.lbl_student_info = tk.Label(
            top_bar,
            text="🎓 MSSV: --- | Ca: ---",
            bg=THEME["bg_topbar"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 10, "bold"),
        )
        self.lbl_student_info.pack(side="left")

        self.lbl_save_status = tk.Label(
            top_bar,
            text="● Đã lưu tất cả",
            bg=THEME["bg_topbar"],
            fg=THEME["success"],
            font=("Segoe UI", 10, "bold"),
        )
        self.lbl_save_status.pack(side="left", padx=28)

        timer_badge = tk.Frame(top_bar, bg=THEME["accent"], padx=12, pady=3)
        timer_badge.pack(side="right")
        self.lbl_timer = tk.Label(
            timer_badge,
            text="⏱ 00:00",
            bg=THEME["accent"],
            fg="#FFFFFF",
            font=("Segoe UI", 12, "bold"),
        )
        self.lbl_timer.pack()

        body = tk.Frame(self.frame_exam, bg=THEME["bg_main"])
        body.pack(fill="both", expand=True)

        left_pane = tk.Frame(
            body,
            bg=THEME["bg_card"],
            padx=18,
            pady=14,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        left_pane.pack(side="left", fill="both", expand=True, padx=(0, 10))

        q_top = tk.Frame(left_pane, bg=THEME["bg_card"])
        q_top.pack(fill="x")

        self.lbl_q_header = tk.Label(
            q_top,
            text="Câu 1",
            bg=THEME["bg_card"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 12, "bold"),
            anchor="w",
        )
        self.lbl_q_header.pack(side="left")

        self.lbl_select_hint = tk.Label(
            q_top,
            text="✨ Chọn một phương án bên dưới",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 9, "italic"),
        )
        self.lbl_select_hint.pack(side="right")

        q_text_wrap = tk.Frame(left_pane, bg=THEME["bg_card"])
        q_text_wrap.pack(fill="x", pady=(8, 10))

        self.txt_q_content = tk.Text(
            q_text_wrap,
            height=5,
            wrap="word",
            state="disabled",
            bg="#FFFDF7",
            fg=THEME["text_dark"],
            font=("Segoe UI", 11),
            relief="flat",
            padx=10,
            pady=8,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        q_scroll = ttk.Scrollbar(q_text_wrap, orient="vertical", command=self.txt_q_content.yview)
        self.txt_q_content.configure(yscrollcommand=q_scroll.set)
        self.txt_q_content.pack(side="left", fill="both", expand=True)
        q_scroll.pack(side="right", fill="y")

        opts_outer = tk.Frame(left_pane, bg=THEME["bg_card"])
        opts_outer.pack(fill="both", expand=True)

        self.options_canvas = tk.Canvas(
            opts_outer, bg=THEME["bg_card"], highlightthickness=0, bd=0
        )
        opts_scroll = ttk.Scrollbar(opts_outer, orient="vertical", command=self.options_canvas.yview)
        self.options_container = tk.Frame(self.options_canvas, bg=THEME["bg_card"])
        self._opts_win_id = self.options_canvas.create_window(
            (0, 0), window=self.options_container, anchor="nw"
        )
        self.options_canvas.configure(yscrollcommand=opts_scroll.set)
        self.options_canvas.pack(side="left", fill="both", expand=True)
        opts_scroll.pack(side="right", fill="y")

        def _sync_options_layout(_event: Any = None) -> None:
            self.options_canvas.configure(scrollregion=self.options_canvas.bbox("all"))
            canvas_w = max(320, self.options_canvas.winfo_width() - 4)
            self.options_canvas.itemconfigure(self._opts_win_id, width=canvas_w)
            wrap_w = max(240, canvas_w - 88)
            for card_info in self._option_cards:
                lbl = card_info.get("text")
                if lbl is not None and lbl.winfo_exists():
                    lbl.config(wraplength=wrap_w)

        self.options_container.bind("<Configure>", _sync_options_layout)
        self.options_canvas.bind("<Configure>", _sync_options_layout)

        nav_bar = tk.Frame(left_pane, bg=THEME["bg_card"])
        nav_bar.pack(fill="x", pady=(12, 0))

        btn_nav_style = {
            "bg": THEME["accent_soft"],
            "fg": THEME["text_dark"],
            "activebackground": THEME["accent"],
            "font": ("Segoe UI", 10, "bold"),
            "relief": "flat",
            "padx": 12,
            "pady": 5,
            "cursor": "hand2",
        }
        tk.Button(nav_bar, text="◀ Câu trước", command=self._prev_question, **btn_nav_style).pack(side="left")

        self.var_review = tk.BooleanVar(value=False)
        self.chk_review = tk.Checkbutton(
            nav_bar,
            text="🚩 Đánh dấu xem lại câu này",
            variable=self.var_review,
            bg=THEME["bg_card"],
            fg=THEME["accent_hover"],
            selectcolor=THEME["accent_soft"],
            activebackground=THEME["bg_card"],
            font=("Segoe UI", 10, "bold"),
            cursor="hand2",
            command=self._on_toggle_review,
        )
        self.chk_review.pack(side="left", padx=22)

        tk.Button(nav_bar, text="Câu sau ▶", command=self._next_question, **btn_nav_style).pack(side="right")

        right_pane = tk.Frame(body, width=340, bg=THEME["bg_main"])
        right_pane.pack(side="right", fill="y")
        right_pane.pack_propagate(False)

        grid_box = tk.Frame(
            right_pane,
            bg=THEME["bg_card"],
            padx=10,
            pady=10,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        grid_box.pack(fill="x")

        tk.Label(
            grid_box,
            text="📋 BẢNG ĐIỀU HƯỚNG CÂU HỎI",
            bg=THEME["bg_card"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 10, "bold"),
        ).pack(anchor="w", pady=(0, 6))

        self.grid_frame = tk.Frame(grid_box, bg=THEME["bg_card"])
        self.grid_frame.pack(fill="x")

        legend = tk.Label(
            grid_box,
            text="🟢 Đã làm   🟠 Xem lại   ⚪ Chưa làm",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 8, "bold"),
        )
        legend.pack(pady=(8, 6))

        self.btn_submit = tk.Button(
            grid_box,
            text="✔ NỘP BÀI THI",
            bg="#D97706",
            fg="#FFFFFF",
            activebackground="#B45309",
            activeforeground="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief="flat",
            pady=7,
            cursor="hand2",
            command=self._on_submit,
        )
        self.btn_submit.pack(fill="x", pady=(2, 0))

        # Khung chat phòng thi (kế thừa từ CuaSoChat Bài tập 7)
        chat_box = tk.Frame(
            right_pane,
            bg=THEME["bg_card"],
            padx=8,
            pady=8,
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        chat_box.pack(fill="both", expand=True, pady=(10, 0))

        tk.Label(
            chat_box,
            text="💬 HỖ TRỢ GIÁM THỊ & THÔNG BÁO",
            bg=THEME["bg_card"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 9, "bold"),
        ).pack(anchor="w")

        tk.Label(
            chat_box,
            text="🔒 Đang làm bài: tin nhắn chỉ gửi riêng tới Giám thị coi thi",
            bg=THEME["bg_card"],
            fg=THEME["text_muted"],
            font=("Segoe UI", 8, "italic"),
        ).pack(anchor="w", pady=(0, 4))

        self.o_tin = tk.Text(
            chat_box,
            height=9,
            wrap="word",
            state="disabled",
            bg="#FFFDF7",
            fg=THEME["text_dark"],
            font=("Segoe UI", 9),
            relief="flat",
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        self.o_tin.pack(fill="both", expand=True, pady=(0, 6))

        khung_nhap = tk.Frame(chat_box, bg=THEME["bg_card"])
        khung_nhap.pack(fill="x")

        self.o_nhap = tk.Entry(
            khung_nhap,
            bg=THEME["bg_input"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 9),
            relief="flat",
            highlightbackground=THEME["border"],
            highlightthickness=1,
        )
        self.o_nhap.pack(side="left", fill="x", expand=True, padx=(0, 5), ipady=3)
        self.o_nhap.bind("<Return>", self.khi_enter)

        self.nut_gui = tk.Button(
            khung_nhap,
            text="Gửi",
            width=6,
            bg=THEME["accent"],
            fg="#FFFFFF",
            activebackground=THEME["accent_hover"],
            font=("Segoe UI", 9, "bold"),
            relief="flat",
            cursor="hand2",
            command=self.khi_enter,
        )
        self.nut_gui.pack(side="right")

    # ------------------------------------------------------------------
    # MÀN HÌNH 3: KẾT QUẢ BÀI THI
    # ------------------------------------------------------------------
    def _build_result_ui(self) -> None:
        box = tk.Frame(
            self.frame_result,
            bg=THEME["bg_card"],
            padx=34,
            pady=28,
            highlightbackground=THEME["accent"],
            highlightthickness=2,
        )
        box.place(relx=0.5, rely=0.45, anchor="center")

        self.lbl_result_title = tk.Label(
            box,
            text="🎉 ĐÃ HOÀN THÀNH BÀI THI",
            bg=THEME["bg_card"],
            fg=THEME["accent_hover"],
            font=("Segoe UI", 15, "bold"),
        )
        self.lbl_result_title.pack(pady=(0, 12))

        self.lbl_result_detail = tk.Label(
            box,
            text="",
            bg=THEME["bg_card"],
            fg=THEME["text_dark"],
            font=("Segoe UI", 11),
            justify="left",
        )
        self.lbl_result_detail.pack(pady=8)

        btn_row = tk.Frame(box, bg=THEME["bg_card"])
        btn_row.pack(pady=(14, 0))

        self.btn_review_result = tk.Button(
            btn_row,
            text="📘 Xem kết quả",
            width=16,
            bg="#0D9488",
            fg="#FFFFFF",
            activebackground="#0F766E",
            activeforeground="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief="flat",
            pady=7,
            cursor="hand2",
            command=self._show_review_popup,
        )
        self.btn_review_result.pack(side="left", padx=(0, 10))
        self.btn_review_result.pack_forget()
        self.review_payload: list[dict[str, Any]] | None = None

        tk.Button(
            btn_row,
            text="🏠 Quay về trang chủ",
            width=18,
            bg=THEME["accent_soft"],
            fg=THEME["text_dark"],
            activebackground=THEME["accent"],
            activeforeground="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief="flat",
            pady=7,
            cursor="hand2",
            command=self._ve_trang_chu,
        ).pack(side="left", padx=(0, 10))

        tk.Button(
            btn_row,
            text="Thoát ứng dụng",
            width=18,
            bg=THEME["accent"],
            fg="#FFFFFF",
            activebackground=THEME["accent_hover"],
            activeforeground="#FFFFFF",
            font=("Segoe UI", 10, "bold"),
            relief="flat",
            pady=7,
            cursor="hand2",
            command=self.thoat,
        ).pack(side="left")

    def _show_review_popup(self) -> None:
        """Hiển thị kết quả từng câu dưới dạng thẻ trực quan, dễ theo dõi."""
        if not self.review_payload:
            messagebox.showinfo("Xem kết quả", "Không có dữ liệu kết quả chi tiết.")
            return

        win = tk.Toplevel(self.root)
        win.title("Xem kết quả bài thi")
        win.geometry("960x720")
        win.minsize(760, 540)
        win.transient(self.root)
        win.configure(bg=THEME["bg_main"])

        header = tk.Frame(win, bg=THEME["bg_topbar"], padx=20, pady=14,
                          highlightbackground=THEME["border"], highlightthickness=1)
        header.pack(fill="x", padx=14, pady=(14, 8))
        tk.Label(header, text="KẾT QUẢ CHI TIẾT BÀI THI", bg=THEME["bg_topbar"],
                 fg=THEME["accent_hover"], font=("Segoe UI", 15, "bold")).pack(anchor="w")
        tk.Label(header, text="✓ Đáp án đúng   ✗ Đáp án sai   ★ Đáp án đúng bạn chưa chọn",
                 bg=THEME["bg_topbar"], fg=THEME["text_muted"],
                 font=("Segoe UI", 9)).pack(anchor="w", pady=(5, 0))

        body = tk.Frame(win, bg=THEME["bg_main"])
        body.pack(fill="both", expand=True, padx=14, pady=(0, 8))
        canvas = tk.Canvas(body, bg=THEME["bg_main"], highlightthickness=0)
        scrollbar = ttk.Scrollbar(body, orient="vertical", command=canvas.yview)
        content = tk.Frame(canvas, bg=THEME["bg_main"])
        window_id = canvas.create_window((0, 0), window=content, anchor="nw")
        canvas.configure(yscrollcommand=scrollbar.set)
        scrollbar.pack(side="right", fill="y")
        canvas.pack(side="left", fill="both", expand=True)

        def sync_scroll(_event: Any = None) -> None:
            canvas.configure(scrollregion=canvas.bbox("all"))
            canvas.itemconfigure(window_id, width=canvas.winfo_width())
        content.bind("<Configure>", sync_scroll)
        canvas.bind("<Configure>", sync_scroll)

        for index, question in enumerate(self.review_payload, start=1):
            earned = float(question.get("earned", 0.0))
            maximum = float(question.get("max_points", 0.0))
            is_correct_question = bool(question.get("is_correct"))
            status_color = THEME["success"] if is_correct_question else THEME["danger"]
            card = tk.Frame(content, bg=THEME["bg_card"], padx=16, pady=13,
                            highlightbackground=THEME["border"], highlightthickness=1)
            card.pack(fill="x", padx=3, pady=6)

            title_row = tk.Frame(card, bg=THEME["bg_card"])
            title_row.pack(fill="x", pady=(0, 8))
            tk.Label(title_row, text=f"CÂU {index}  ·  MÃ {question.get('qid', '---')}",
                     bg=THEME["bg_card"], fg=THEME["accent_hover"],
                     font=("Segoe UI", 11, "bold")).pack(side="left")
            tk.Label(title_row, text=f"{earned:.2f} / {maximum:.2f} điểm",
                     bg=THEME["bg_card"], fg=status_color,
                     font=("Segoe UI", 10, "bold")).pack(side="right")

            tk.Label(card, text=str(question.get("content", "")), bg=THEME["bg_card"],
                     fg=THEME["text_dark"], font=("Segoe UI", 10, "bold"),
                     justify="left", anchor="w", wraplength=850).pack(fill="x", pady=(0, 9))

            selected = {str(x) for x in question.get("selected", [])}
            correct = {str(x) for x in question.get("correct", [])}
            options = question.get("options", [])
            if not selected:
                tk.Label(card, text="Bạn chưa chọn đáp án nào.", bg=THEME["bg_card"],
                         fg=THEME["text_muted"], font=("Segoe UI", 9, "italic")).pack(anchor="w", pady=3)

            for option in options:
                key = str(option.get("key", ""))
                chosen = bool(option.get("selected")) or key in selected
                is_correct = bool(option.get("correct")) or key in correct
                if chosen and is_correct:
                    label, bg, fg = "✓  ĐÃ CHỌN – ĐÚNG", "#F0FDF4", "#166534"
                elif chosen:
                    label, bg, fg = "✗  ĐÃ CHỌN – SAI", "#FEF2F2", "#991B1B"
                elif is_correct:
                    label, bg, fg = "★  ĐÁP ÁN ĐÚNG – BẠN CHƯA CHỌN", "#EFF6FF", "#1D4ED8"
                else:
                    label, bg, fg = "○  Không chọn", "#FFFFFF", THEME["text_muted"]

                option_box = tk.Frame(card, bg=bg, padx=10, pady=7,
                                      highlightbackground=THEME["border"], highlightthickness=1)
                option_box.pack(fill="x", pady=3)
                option_text = f"{key}. {option.get('text', '')}"
                tk.Label(option_box, text=option_text, bg=bg, fg=THEME["text_dark"],
                         font=("Segoe UI", 9), justify="left", anchor="w",
                         wraplength=820).pack(fill="x", anchor="w")
                tk.Label(option_box, text=label, bg=bg, fg=fg,
                         font=("Segoe UI", 8, "bold")).pack(anchor="w", pady=(3, 0))

            conclusion = "ĐÚNG HOÀN TOÀN" if is_correct_question else "CHƯA ĐÚNG HOÀN TOÀN"
            tk.Label(card, text=f"Kết luận: {conclusion}     ·     Điểm câu: {earned:.2f}/{maximum:.2f}",
                     bg=THEME["bg_card"], fg=status_color,
                     font=("Segoe UI", 9, "bold")).pack(anchor="w", pady=(9, 0))

        tk.Button(win, text="Đóng", command=win.destroy, bg=THEME["accent"],
                  fg="#FFFFFF", activebackground=THEME["accent_hover"],
                  relief="flat", font=("Segoe UI", 10, "bold"),
                  padx=28, pady=7, cursor="hand2").pack(pady=(0, 12))

    def _ve_trang_chu(self) -> None:
        """Đưa giao diện về màn hình đăng nhập và dọn trạng thái lượt thi vừa kết thúc."""
        self._timer_running = False
        self._exam_locked = False
        if self.mang is not None:
            self.mang.close(send_quit_first=False)
            self.mang = None

        self.mssv = ""
        self.session_id = ""
        self._attempt_id = ""
        self.questions.clear()
        self.answers.clear()
        self.review_set.clear()
        self.current_idx = 0
        self.remaining_sec = 0

        for w in self.grid_frame.winfo_children():
            w.destroy()
        self._nav_buttons.clear()
        for w in self.options_container.winfo_children():
            w.destroy()
        self._option_cards.clear()

        self.var_review.set(False)
        self.chk_review.config(state="normal")
        self.lbl_student_info.config(text="🎓 MSSV: --- | Ca: ---")
        self.lbl_save_status.config(text="● Đã lưu tất cả", fg=THEME["success"])
        self._update_timer_label()

        if self.o_tin.winfo_exists():
            self.o_tin.config(state="normal")
            self.o_tin.delete("1.0", "end")
            self.o_tin.config(state="disabled")

        self.var_pass.set("")
        self.lbl_login_status.config(
            text="Đã quay về màn hình đăng nhập. Sẵn sàng kết nối tới phòng thi.",
            fg=THEME["text_muted"],
        )
        self._show_screen(self.frame_login)

    # ------------------------------------------------------------------
    # VÒNG LẶP ĐỌC HÀNG ĐỢI MẠNG (Kế thừa nhan() + root.after(50))
    # ------------------------------------------------------------------
    def nhan(self) -> None:
        """Cứ 50 ms ở luồng chính: rút hết sự kiện từ hàng đợi UDP & TCP rồi cập nhật UI."""
        if self._da_thoat:
            return
        try:
            try:
                while True:
                    found = self._discover_queue.get_nowait()
                    self._on_discover_done(found)
            except queue.Empty:
                pass

            try:
                while self.mang is not None:
                    msg = self.mang.incoming_queue.get_nowait()
                    self._handle_server_message(msg)
            except queue.Empty:
                pass
        except Exception as exc:
            self.hien(f"[Lỗi xử lý UI] {exc}")
        finally:
            if not self._da_thoat:
                self.root.after(UI_POLL_MS, self.nhan)

    def _refresh_sync_label(self) -> None:
        if self.mang is None:
            return
        pending = self.mang.save_queue.pending_count()
        if pending == 0:
            self.lbl_save_status.config(text="● Đã lưu tất cả", fg=THEME["success"])
        elif self.mang.is_connected:
            self.lbl_save_status.config(text=f"⏳ Đang đồng bộ ({pending} mục)...", fg=THEME["accent_hover"])
        else:
            self.lbl_save_status.config(
                text=f"⚠ Mất kết nối — Lưu tạm ({pending} mục chờ)", fg=THEME["danger"]
            )

    def _handle_server_message(self, msg: dict[str, Any]) -> None:
        mtype = get_msg_type(msg)

        if mtype == "LOGIN_OK":
            self.lbl_login_status.config(text="✔ Đăng nhập thành công, đang tải đề...", fg=THEME["success"])
            return

        if mtype == "EXAM":
            self._load_exam_data(msg)
            return

        if mtype == "SAVED":
            self._refresh_sync_label()
            return

        if mtype == "TIME":
            rem = msg.get("remaining_sec", msg.get("remaining"))
            if rem is not None:
                try:
                    self.remaining_sec = max(0, int(rem))
                except (TypeError, ValueError):
                    pass
                if self.remaining_sec > 0 and self.frame_exam.winfo_manager() == "pack":
                    was_locked = self._exam_locked
                    self._exam_locked = False
                    self.chk_review.config(state="normal")
                    if was_locked:
                        self._refresh_sync_label()
                        self._render_question(self.current_idx)
                    if not self._timer_running:
                        self._timer_running = True
                        self.root.after(1000, self._tick_timer)
                self._update_timer_label()
            return

        if mtype in ("SUBMITTED", "FORCE_SUBMIT"):
            self._timer_running = False
            self._exam_locked = True
            if self.mang is not None:
                self.mang.close(send_quit_first=(mtype == "SUBMITTED"))
                self.mang = None
            reason = str(msg.get("reason") or "SUBMIT")
            score = msg.get("score", "---")
            review_allowed = bool(msg.get("review_allowed", False))
            self.review_payload = msg.get("review") if review_allowed else None
            self.btn_review_result.pack_forget()
            self.lbl_result_title.config(
                text="🎉 ĐÃ HOÀN THÀNH BÀI THI" if reason == "SUBMIT" else f"⏰ THU BÀI TỰ ĐỘNG ({reason})"
            )
            result_text = f"• MSSV: {self.mssv}\n• Mã ca: {self.session_id}\n• Điểm tổng: {score}"
            if review_allowed:
                result_text += f"\n• Số câu đúng hoàn toàn: {msg.get('correct', '---')}"
                if self.review_payload:
                    children = self.btn_review_result.master.winfo_children()
                    self.btn_review_result.pack(side="left", padx=(0, 10), before=children[1])
            else:
                result_text += "\nGiám thị không cho phép xem lại chi tiết bài thi."
            self.lbl_result_detail.config(text=result_text)
            self._show_screen(self.frame_result)
            return

        if mtype == "SESSION_REPLACED":
            self._timer_running = False
            if self.mang is not None:
                self.mang.close(send_quit_first=False)
                self.mang = None
            reason_txt = msg.get("reason", "Tài khoản đã đăng nhập ở thiết bị khác.")
            self.lbl_login_status.config(text=f"[E004] {reason_txt}", fg=THEME["danger"])
            messagebox.showwarning("Phiên bị thay thế", reason_txt)
            self._show_screen(self.frame_login)
            return

        if mtype in ("CHAT_PUBLIC", "CHAT_PRIVATE", "CHAT_MESSAGE", "FROM"):
            if msg.get("delivered"):
                if str(msg.get("scope") or "").upper() == "SUPERVISOR_SUPPORT":
                    self.hien("  ↳ Đã chuyển riêng tới Giám thị coi thi.")
                else:
                    target_disp = msg.get("target_name") or msg.get("target_id") or "người nhận"
                    self.hien(f"  ↳ Đã gửi riêng tới {target_disp}.")
                return
            sender = msg.get("from") or msg.get("sender") or "User"
            body = msg.get("message") or msg.get("text") or ""
            sender_role = str(msg.get("sender_role") or "").lower()
            if mtype == "CHAT_PRIVATE" and sender_role == "supervisor":
                self.hien(f"[🔒 Giám thị ({sender}) -> Riêng bạn] {body}")
            elif mtype == "CHAT_PUBLIC" and sender_role == "supervisor":
                self.hien(f"[📢 Giám thị ({sender})] {body}")
            elif str(msg.get("sender_id") or "") == self.mssv and self.mssv:
                return
            else:
                self.hien(f"[{sender}] {body}")
            return

        if mtype in ("NOTICE", "SYS"):
            self.hien(f"*** [THÔNG BÁO] {msg.get('message', '')}")
            return

        if mtype == EVT_DISCONNECTED:
            if self.frame_login.winfo_ismapped():
                self.lbl_login_status.config(
                    text="⚠ Mất kết nối với Server, đang thử kết nối lại...", fg=THEME["danger"]
                )
            self._refresh_sync_label()
            self.hien("*** Mất kết nối với Server. Hệ thống đang tự động nối lại...")
            return

        if mtype == EVT_RECONNECTED:
            self.lbl_save_status.config(text="🔄 Đã nối lại — Đang đồng bộ bài...", fg=THEME["accent_hover"])
            self.hien("*** Đã kết nối lại Server, đang khôi phục phiên & xả hàng đợi lưu...")
            return

        if mtype == EVT_RECONNECT_FAILED:
            self.lbl_save_status.config(text="✘ Không thể tự nối lại Server", fg=THEME["danger"])
            if self.frame_login.winfo_ismapped():
                self.lbl_login_status.config(text="✘ Không thể kết nối tới Server.", fg=THEME["danger"])
            messagebox.showerror(
                "Mất kết nối", "Không thể kết nối lại Server. Hãy kiểm tra mạng và đăng nhập lại."
            )
            return

        if mtype in ("ERROR", "ERR"):
            code = str(msg.get("code", ""))
            text = str(msg.get("message") or msg.get("msg") or "Có lỗi xảy ra")
            ref_cmd = str(msg.get("ref_cmd") or "").upper()
            on_login_screen = self.frame_login.winfo_ismapped() or ref_cmd == "LOGIN"

            if on_login_screen:
                self.lbl_login_status.config(text=f"[{code}] {text}", fg=THEME["danger"])
                if code in ("E006", "E008", "E009") and self.mang is not None:
                    self.mang.close(send_quit_first=False)
                    self.mang = None
                if code == "E006":
                    score = msg.get("score")
                    extra = f"\nĐiểm đã ghi nhận: {score}" if score is not None else ""
                    messagebox.showinfo("Không thể vào thi", f"{text}{extra}")
                elif code in ("E008", "E009"):
                    messagebox.showwarning("Không được phép / Bị ngắt kết nối", text)
                return

            if code in ("E001", "E003", "E005"):
                self.lbl_login_status.config(text=f"[{code}] {text}", fg=THEME["danger"])
            elif code == "E006":
                self._exam_locked = True
                self.chk_review.config(state="disabled")
                self.lbl_save_status.config(text="🔒 Đã hết giờ / Khóa bài thi", fg=THEME["danger"])
                self.hien(f"[Thông báo {code}] {text}")
            elif code == "E007":
                qid = msg.get("qid")
                srv_seq = msg.get("seq")
                if qid is not None and self.mang is not None:
                    retry_pkt = self.mang.save_queue.bump_seq_after_stale(qid, srv_seq)
                    if retry_pkt is not None and self.mang.is_connected:
                        self.mang.send_message(retry_pkt)
                self.lbl_save_status.config(text="⚠ Bỏ qua gói lưu cũ (E007)", fg=THEME["accent_hover"])
            else:
                self.hien(f"[Lỗi {code}] {text}")

    # ------------------------------------------------------------------
    # NẠP ĐỀ THI, HIỂN THỊ THẺ ĐÁP ÁN & HIỆU ỨNG CHỌN ĐÁP ÁN
    # ------------------------------------------------------------------
    def _load_exam_data(self, msg: dict[str, Any]) -> None:
        attempt_id = str(msg.get("attempt_id", ""))
        is_new_attempt = attempt_id != self._attempt_id
        self._attempt_id = attempt_id

        raw_questions = msg.get("questions")
        self.questions = list(raw_questions) if isinstance(raw_questions, list) else []

        raw_saved = msg.get("saved")
        raw_review = msg.get("review")
        raw_seqs = msg.get("seqs")

        server_answers: dict[str, list[str]] = {}
        if isinstance(raw_saved, dict):
            for k, v in raw_saved.items():
                server_answers[str(k)] = list(v) if isinstance(v, list) else ([str(v)] if v else [])

        pending_cnt = self.mang.save_queue.pending_count() if self.mang else 0
        if is_new_attempt or pending_cnt == 0:
            self.answers = server_answers
        else:
            for k, v in server_answers.items():
                self.answers.setdefault(k, v)

        if is_new_attempt:
            self.review_set = {str(x) for x in raw_review} if isinstance(raw_review, (list, set, tuple)) else set()
            self.current_idx = 0
        elif isinstance(raw_review, (list, set, tuple)):
            if pending_cnt == 0:
                self.review_set = {str(x) for x in raw_review}
            else:
                self.review_set.update(str(x) for x in raw_review)

        if self.mang is not None:
            self.mang.save_queue.sync_exam_state(
                attempt_id,
                saved_map=server_answers,
                server_seqs=raw_seqs if isinstance(raw_seqs, dict) else None,
            )

        rem = msg.get("remaining_sec", msg.get("remaining", 0))
        try:
            self.remaining_sec = max(0, int(rem))
        except (TypeError, ValueError):
            self.remaining_sec = 0

        self._exam_locked = self.remaining_sec <= 0
        self.chk_review.config(state="disabled" if self._exam_locked else "normal")
        self.lbl_student_info.config(text=f"🎓 MSSV: {self.mssv} | Ca: {self.session_id} | Lượt: {attempt_id}")

        self._build_nav_grid()
        self._show_screen(self.frame_exam)
        self._refresh_sync_label()

        if self.questions:
            self.current_idx = min(self.current_idx, len(self.questions) - 1)
            self._render_question(self.current_idx)
        else:
            self.lbl_q_header.config(text="Chưa có câu hỏi")
            self.txt_q_content.config(state="normal")
            self.txt_q_content.delete("1.0", "end")
            self.txt_q_content.insert("1.0", "Ca thi hiện chưa có câu hỏi nào.")
            self.txt_q_content.config(state="disabled")

        self._update_timer_label()
        if not self._timer_running and self.remaining_sec > 0:
            self._timer_running = True
            self.root.after(1000, self._tick_timer)

    def _build_nav_grid(self) -> None:
        for widget in self.grid_frame.winfo_children():
            widget.destroy()
        self._nav_buttons.clear()

        cols = 5
        for idx, _q in enumerate(self.questions):
            btn = tk.Button(
                self.grid_frame,
                text=str(idx + 1),
                width=4,
                fg=THEME["text_dark"],
                font=("Segoe UI", 9, "bold"),
                cursor="hand2",
                command=lambda i=idx: self._render_question(i),
            )
            btn.grid(row=idx // cols, column=idx % cols, padx=3, pady=3)
            self._nav_buttons.append(btn)
        self._refresh_nav_colors()

    def _refresh_nav_colors(self) -> None:
        for idx, q in enumerate(self.questions):
            qid = str(q.get("qid", q.get("id", idx + 1)))
            btn = self._nav_buttons[idx]
            if qid in self.review_set:
                bg = THEME["nav_review"]
            elif self.answers.get(qid):
                bg = THEME["nav_done"]
            else:
                bg = THEME["nav_empty"]

            if idx == self.current_idx:
                btn.config(
                    bg=bg,
                    relief="solid",
                    bd=2,
                    highlightbackground=THEME["accent_hover"],
                    highlightthickness=2,
                )
            else:
                btn.config(bg=bg, relief="groove", bd=1, highlightthickness=0)

    def _normalize_options(self, raw_opts: Any) -> list[tuple[str, str]]:
        parsed = raw_opts
        while isinstance(parsed, str):
            stripped = parsed.strip()
            if not stripped:
                return []
            try:
                parsed = json.loads(stripped)
            except json.JSONDecodeError:
                return []

        if isinstance(parsed, dict):
            normalized: list[tuple[str, str]] = []
            for pos, (k, v) in enumerate(parsed.items()):
                display_letter = chr(65 + pos) if pos < 26 else str(pos + 1)
                normalized.append((str(k), f"{display_letter}. {v}"))
            return normalized
        if isinstance(parsed, list):
            normalized_list: list[tuple[str, str]] = []
            for pos, item in enumerate(parsed):
                text = str(item)
                display_letter = chr(65 + pos) if pos < 26 else str(pos + 1)
                has_prefix = len(text) >= 2 and text[0].isalpha() and text[1] in (".", ")", ":")
                label = text if has_prefix else f"{display_letter}. {text}"
                normalized_list.append((text, label))
            return normalized_list
        return []

    def _render_question(self, idx: int) -> None:
        if not (0 <= idx < len(self.questions)):
            return
        self.current_idx = idx
        q = self.questions[idx]
        qid = str(q.get("qid", q.get("id", idx + 1)))
        q_type = str(q.get("q_type") or "").strip().lower()
        q_type = str(q.get("q_type") or "").strip().lower()
        is_multi = bool(q.get("multi", False)) or q_type in {"multiple", "multi", "checkbox", "weighted"} or q_type in {"multiple", "multi", "checkbox", "weighted"}

        self.lbl_q_header.config(text=f"✦ Câu {idx + 1} / {len(self.questions)}")
        if self._exam_locked:
            self.lbl_select_hint.config(text="🔒 Đã hết giờ — Đang khóa chọn đáp án")
        else:
            self.lbl_select_hint.config(
                text="☑ Chọn nhiều phương án đúng" if is_multi else "◉ Chọn một phương án đúng"
            )

        self.txt_q_content.config(state="normal")
        self.txt_q_content.delete("1.0", "end")
        q_content = str(q.get("q") or q.get("content") or q.get("text") or "").strip()
        self.txt_q_content.insert("1.0", q_content)
        self.txt_q_content.yview_moveto(0.0)
        self.txt_q_content.config(state="disabled")

        self.var_review.set(qid in self.review_set)

        for w in self.options_container.winfo_children():
            w.destroy()
        self._option_cards.clear()

        raw_opts = q.get("options") if q.get("options") is not None else q.get("opt")
        norm_opts = self._normalize_options(raw_opts)
        saved_choices = set(self.answers.get(qid, []))
        wrap_w = max(380, self.options_canvas.winfo_width() - 92)

        for opt_key, opt_label in norm_opts:
            is_selected = opt_key in saved_choices
            card_bg = THEME["opt_selected"] if is_selected else THEME["opt_normal"]
            border_color = THEME["accent_hover"] if is_selected else THEME["border"]
            border_thick = 2 if is_selected else 1

            card = tk.Frame(
                self.options_container,
                bg=card_bg,
                padx=12,
                pady=9,
                cursor="arrow" if self._exam_locked else "hand2",
                highlightbackground=border_color,
                highlightthickness=border_thick,
            )
            card.pack(fill="x", pady=5)

            badge_text = ("☑" if is_selected else "☐") if is_multi else ("✔" if is_selected else "○")
            lbl_badge = tk.Label(
                card,
                text=badge_text,
                bg=card_bg,
                fg=THEME["accent_hover"] if is_selected else THEME["text_muted"],
                font=("Segoe UI", 12, "bold"),
                width=2,
            )
            lbl_badge.pack(side="left", padx=(0, 8))

            lbl_text = tk.Label(
                card,
                text=opt_label,
                bg=card_bg,
                fg=THEME["text_dark"],
                font=("Segoe UI", 10, "bold" if is_selected else "normal"),
                anchor="w",
                justify="left",
                wraplength=wrap_w,
            )
            lbl_text.pack(side="left", fill="x", expand=True)

            card_info = {
                "key": opt_key,
                "frame": card,
                "badge": lbl_badge,
                "text": lbl_text,
                "selected": is_selected,
                "is_multi": is_multi,
            }
            self._option_cards.append(card_info)

            if not self._exam_locked:
                for widget in (card, lbl_badge, lbl_text):
                    widget.bind("<Button-1>", lambda _e, info=card_info: self._on_option_card_clicked(info))
                    widget.bind("<Enter>", lambda _e, info=card_info: self._on_option_hover(info, True))
                    widget.bind("<Leave>", lambda _e, info=card_info: self._on_option_hover(info, False))

        self.options_container.update_idletasks()
        self.options_canvas.configure(scrollregion=self.options_canvas.bbox("all"))
        self.options_canvas.yview_moveto(0.0)
        self._refresh_nav_colors()

    def _on_option_hover(self, info: dict[str, Any], entering: bool) -> None:
        if self._exam_locked or info["selected"]:
            return
        bg = THEME["opt_hover"] if entering else THEME["opt_normal"]
        info["frame"].config(bg=bg)
        info["badge"].config(bg=bg)
        info["text"].config(bg=bg)

    def _on_option_card_clicked(self, clicked_info: dict[str, Any]) -> None:
        if self._exam_locked or not self.questions:
            return
        q = self.questions[self.current_idx]
        qid_raw = q.get("qid", q.get("id", self.current_idx + 1))
        qid = str(qid_raw)
        q_type = str(q.get("q_type") or "").strip().lower()
        is_multi = bool(q.get("multi", False)) or q_type in {"multiple", "multi", "checkbox", "weighted"}

        if is_multi:
            clicked_info["selected"] = not clicked_info["selected"]
        else:
            for item in self._option_cards:
                item["selected"] = item["key"] == clicked_info["key"]

        selected_keys: list[str] = []
        for item in self._option_cards:
            sel = item["selected"]
            if sel:
                selected_keys.append(item["key"])
            bg = THEME["opt_selected"] if sel else THEME["opt_normal"]
            b_color = THEME["accent_hover"] if sel else THEME["border"]
            b_thick = 2 if sel else 1
            badge = ("☑" if sel else "☐") if is_multi else ("✔" if sel else "○")

            item["frame"].config(bg=bg, highlightbackground=b_color, highlightthickness=b_thick)
            item["badge"].config(
                text=badge, bg=bg, fg=THEME["accent_hover"] if sel else THEME["text_muted"]
            )
            item["text"].config(bg=bg, font=("Segoe UI", 10, "bold" if sel else "normal"))

        if clicked_info["selected"]:
            self._pulse_option_card(clicked_info, step=0)

        self.answers[qid] = selected_keys
        self._refresh_nav_colors()
        self._send_save_packet(qid_raw, selected_keys, qid in self.review_set)

    def _pulse_option_card(self, info: dict[str, Any], step: int) -> None:
        if self._da_thoat or not info["frame"].winfo_exists() or not info["selected"]:
            return
        palette_steps = [THEME["opt_flash"], "#FEF08A", THEME["opt_selected"]]
        if step < len(palette_steps):
            color = palette_steps[step]
            info["frame"].config(bg=color)
            info["badge"].config(bg=color)
            info["text"].config(bg=color)
            self.root.after(80, lambda: self._pulse_option_card(info, step + 1))

    def _on_toggle_review(self) -> None:
        if self._exam_locked or not self.questions:
            return
        q = self.questions[self.current_idx]
        qid_raw = q.get("qid", q.get("id", self.current_idx + 1))
        qid = str(qid_raw)

        if self.var_review.get():
            self.review_set.add(qid)
        else:
            self.review_set.discard(qid)

        self._refresh_nav_colors()
        self._send_save_packet(qid_raw, self.answers.get(qid, []), qid in self.review_set)

    def _send_save_packet(self, qid_raw: Any, selected: list[str], is_review: bool) -> None:
        if self.mang is None:
            return
        self.mang.save_answer(qid_raw, selected, is_review)
        if self.mang.is_connected:
            self.lbl_save_status.config(text="⏳ Đang lưu...", fg=THEME["accent_hover"])
        else:
            self._refresh_sync_label()

    def _prev_question(self) -> None:
        if self.current_idx > 0:
            self._render_question(self.current_idx - 1)

    def _next_question(self) -> None:
        if self.current_idx < len(self.questions) - 1:
            self._render_question(self.current_idx + 1)

    def _tick_timer(self) -> None:
        if self._da_thoat or not self._timer_running:
            return
        if self.remaining_sec > 0:
            self.remaining_sec -= 1
            self._update_timer_label()
            self.root.after(1000, self._tick_timer)
        else:
            self._timer_running = False
            self._exam_locked = True
            self.chk_review.config(state="disabled")
            self.lbl_save_status.config(text="🔒 Hết giờ làm bài — Chờ Server thu bài", fg=THEME["danger"])
            self._render_question(self.current_idx)

    def _update_timer_label(self) -> None:
        mins, secs = divmod(max(0, self.remaining_sec), 60)
        self.lbl_timer.config(text=f"⏱ {mins:02d}:{secs:02d}")
        if self.remaining_sec <= 60:
            self.lbl_timer.master.config(bg=THEME["danger"])
            self.lbl_timer.config(bg=THEME["danger"])
        else:
            self.lbl_timer.master.config(bg=THEME["accent"])
            self.lbl_timer.config(bg=THEME["accent"])

    def _on_submit(self) -> None:
        unanswered = sum(
            1
            for idx, q in enumerate(self.questions)
            if not self.answers.get(str(q.get("qid", q.get("id", idx + 1))))
        )
        msg = "Bạn có chắc chắn muốn nộp bài thi ngay bây giờ không?"
        if unanswered > 0:
            msg = f"Còn {unanswered} câu chưa trả lời. Bạn vẫn muốn nộp bài chứ?"
        if not messagebox.askyesno("Xác nhận nộp bài", msg):
            return

        if self.mang is not None:
            self.mang.submit_exam()
            if self.mang.is_connected:
                self.lbl_save_status.config(text="⏳ Đang gửi lệnh nộp bài...", fg=THEME["accent_hover"])
            else:
                self._refresh_sync_label()
                messagebox.showinfo(
                    "Đã xếp hàng nộp bài",
                    "Mạng đang gián đoạn. Lệnh nộp bài và các đáp án tạm đã được xếp hàng và sẽ tự gửi ngay khi có mạng.",
                )

    # ------------------------------------------------------------------
    # KHUNG CHAT & THOÁT AN TOÀN (Kế thừa từ CuaSoChat Bài tập 7)
    # ------------------------------------------------------------------
    def hien(self, dong: str) -> None:
        """Chỉ gọi ở luồng chính: ghi một dòng lên ô chat và tự cuộn xuống."""
        if not self.o_tin.winfo_exists():
            return
        self.o_tin.config(state="normal")
        self.o_tin.insert("end", dong + "\n")
        self.o_tin.see("end")
        self.o_tin.config(state="disabled")

    def khi_enter(self, _event: Any = None) -> None:
        """Gửi tin nhắn chat công khai hoặc riêng (@mssv ...) qua JSON Lines."""
        if self._da_thoat or self.mang is None:
            return
        line = self.o_nhap.get().strip()
        self.o_nhap.delete(0, "end")
        if not line:
            return

        if line.startswith("@") and " " in line:
            target, body = line[1:].split(" ", 1)
            self.mang.send_message({"type": "CHAT_PRIVATE", "cmd": "CHAT_PRIVATE", "to": target, "message": body})
        else:
            self.mang.send_message({"type": "CHAT_PUBLIC", "cmd": "CHAT_PUBLIC", "message": line})
        self.hien(f"> {line}")

    def thoat(self) -> None:
        """Gửi QUIT qua ClientNetworkManager rồi đóng cửa sổ an toàn."""
        if self._da_thoat:
            return
        if self.frame_exam.winfo_ismapped() and not self._exam_locked:
            if not messagebox.askyesno(
                "Thoát phòng thi",
                "Bạn đang làm bài. Thoát cửa sổ sẽ ngắt kết nối (có thể đăng nhập lại nếu chưa hết giờ). Tiếp tục?",
            ):
                return
        self._da_thoat = True
        self._timer_running = False
        if self.mang is not None:
            self.mang.close(send_quit_first=True)
        self.root.destroy()


def main() -> int:
    parser = argparse.ArgumentParser(description="Student Exam GUI Client - LTM17 (Nhóm 11)")
    parser.add_argument("--host", default=DEFAULT_CLIENT_HOST)
    parser.add_argument("--port", type=int, default=TCP_PORT)
    parser.add_argument("--udp-port", type=int, default=UDP_DISCOVER_PORT)
    parser.add_argument("--selftest", action="store_true")
    args = parser.parse_args()

    if args.selftest:
        return run_selftest(args.host, args.port, args.udp_port)

    root = tk.Tk()
    CuaSoThi(root, default_host=args.host, default_port=args.port, udp_port=args.udp_port)
    root.mainloop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
# --- KẾT THÚC PHẦN CỦA TV4: ĐINH THỊ MỸ DUYÊN (3120224037) ---