# Mô tả: Thực nghiệm chịu tải LTM17 trực tiếp trên ExamServer thật (100 thí sinh x 40 câu), đo độ trễ SAVE->SAVED và tắt/bật Server giữa chừng.
# Lệnh chạy:
#   python exp_load.py --host 127.0.0.1 --port 9011 --standalone
#   python exp_load.py --host 127.0.0.1 --port 9011 --standalone --delay-min 1.0 --delay-max 3.0
from __future__ import annotations

import argparse
import math
import os
import platform
import random
import socket
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

ROOT_DIR = Path(__file__).resolve().parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from config import DEFAULT_SUPERVISOR_PASS, DEFAULT_SUPERVISOR_USER
from db_manager import ExamDatabase
from protocol import LineBuffer, recv_line, send_line
from server_core import ExamServer


def compute_percentile(sorted_values: list[float], pct: float) -> float:
    """Tính phân vị (ví dụ p95) trên danh sách độ trễ đã sắp xếp tăng dần."""
    if not sorted_values:
        return 0.0
    if len(sorted_values) == 1:
        return sorted_values[0]
    idx = math.ceil((pct / 100.0) * len(sorted_values)) - 1
    idx = max(0, min(len(sorted_values) - 1, idx))
    return sorted_values[idx]


class ExamLoadClient:
    """Client JSON Lines đồng bộ có timeout cho thực nghiệm tải."""

    def __init__(self, host: str, port: int, timeout: float = 8.0) -> None:
        self.sock = socket.create_connection((host, port), timeout=timeout)
        self.sock.settimeout(timeout)
        self.buf = LineBuffer()

    def send_json(self, obj: dict[str, Any]) -> None:
        send_line(self.sock, obj)

    def recv_until(self, target_types: set[str], max_skip: int = 20) -> dict[str, Any]:
        for _ in range(max_skip):
            pkt = recv_line(self.sock, self.buf)
            if pkt is None:
                raise EOFError("Socket đóng bất ngờ")
            ptype = str(pkt.get("type") or pkt.get("cmd") or "").upper()
            if ptype in target_types:
                return pkt
        raise TimeoutError(f"Hết lượt chờ gói {target_types}")

    def close(self) -> None:
        try:
            self.sock.close()
        except OSError:
            pass


def prepare_40q_database(db_path: Path) -> ExamDatabase:
    """Khởi tạo ExamDatabase thật với 100 thí sinh (SV001..SV100) và 40 câu hỏi trong CA01."""
    db = ExamDatabase(db_path)
    db.seed_demo_data(DEFAULT_SUPERVISOR_USER, DEFAULT_SUPERVISOR_PASS)
    cur_count = db.count_questions("CA01")
    if cur_count < 40:
        extra = [
            {
                "content": f"Câu hỏi thực nghiệm tải #{i}: Chọn giao thức đúng?",
                "options": {"A": "TCP", "B": "UDP", "C": "ICMP", "D": "ARP"},
                "correct": ["A"],
                "q_type": "single",
                "chapter": f"Chương {1 + (i % 5)}",
                "level": "Dễ",
                "points": 0.25,
            }
            for i in range(cur_count + 1, 41)
        ]
        db.add_questions_batch("CA01", extra)
    return db


def run_experiment_1(
    host: str,
    port: int,
    num_students: int,
    num_questions: int,
    delay_min: float,
    delay_max: float,
    max_duration_sec: float,
) -> dict[str, Any]:
    print("\n" + "=" * 76)
    print(f"THÍ NGHIỆM 1: {num_students} THÍ SINH x {num_questions} CÂU HỎI (delay {delay_min}..{delay_max}s)")
    print("=" * 76)

    latencies_ms: list[float] = []
    confirmed_saves: dict[tuple[str, str], tuple[int, list[str]]] = {}
    seeds_map: dict[str, int] = {}
    errors: list[str] = []
    stats_lock = threading.Lock()
    start_barrier = threading.Barrier(num_students)
    exp_deadline = time.monotonic() + max_duration_sec

    def student_worker(idx: int) -> None:
        mssv = f"SV{idx:03d}"
        rng = random.Random(10_000 + idx)
        client = ExamLoadClient(host, port, timeout=8.0)
        try:
            client.send_json({"type": "LOGIN", "role": "student", "mssv": mssv, "session_id": "CA01", "pass": "123456"})
            login_ok = client.recv_until({"LOGIN_OK"})
            exam_pkt = client.recv_until({"EXAM"})
            attempt_id = str(login_ok["attempt_id"])
            seed = int(login_ok["seed"])
            questions = list(exam_pkt.get("questions") or [])[:num_questions]
            with stats_lock:
                seeds_map[mssv] = seed

            start_barrier.wait(timeout=15.0)

            for seq_num, q in enumerate(questions, start=1):
                if time.monotonic() >= exp_deadline:
                    break
                if delay_max > 0:
                    time.sleep(rng.uniform(delay_min, delay_max))
                qid = q["qid"]
                choice = [rng.choice(["A", "B", "C", "D"])]

                t0 = time.perf_counter()
                client.send_json({
                    "type": "SAVE",
                    "attempt_id": attempt_id,
                    "qid": qid,
                    "selected": choice,
                    "seq": seq_num,
                })
                saved_pkt = client.recv_until({"SAVED"})
                dt_ms = (time.perf_counter() - t0) * 1000.0

                if int(saved_pkt.get("seq", -1)) != seq_num:
                    raise RuntimeError(f"{mssv} qid={qid} sai seq SAVED: {saved_pkt}")

                with stats_lock:
                    latencies_ms.append(dt_ms)
                    confirmed_saves[(mssv, str(qid))] = (seq_num, choice)

            client.send_json({"type": "QUIT"})
            try:
                client.recv_until({"BYE"})
            except EOFError:
                pass
        except Exception as exc:
            with stats_lock:
                errors.append(f"{mssv}: {exc}")
        finally:
            client.close()

    t_wall_start = time.perf_counter()
    threads = [threading.Thread(target=student_worker, args=(i,), daemon=True) for i in range(1, num_students + 1)]
    for th in threads:
        th.start()
    for th in threads:
        th.join(timeout=max_duration_sec + 30.0)
    total_time_sec = time.perf_counter() - t_wall_start

    total_reqs = len(latencies_ms)
    throughput = (total_reqs / total_time_sec) if total_time_sec > 0 else 0.0
    sorted_lat = sorted(latencies_ms)
    avg_ms = (sum(sorted_lat) / total_reqs) if total_reqs > 0 else 0.0
    p95_ms = compute_percentile(sorted_lat, 95.0)
    max_ms = sorted_lat[-1] if sorted_lat else 0.0

    print("\n--- BẢNG SỐ LIỆU THÍ NGHIỆM 1 ---")
    print(f"Môi trường chạy                  : {platform.platform()} | CPU={os.cpu_count()} | Python {platform.python_version()}")
    print(f"Tổng số yêu cầu (SAVE -> SAVED)  : {total_reqs}")
    print(f"Tổng thời gian thực thi          : {total_time_sec:.3f} s")
    print(f"Tốc độ xử lý                     : {throughput:.2f} req/s")
    print(f"Độ trễ trung bình                : {avg_ms:.2f} ms")
    print(f"Độ trễ phân vị 95% (p95)         : {p95_ms:.2f} ms")
    print(f"Độ trễ lớn nhất (Max)            : {max_ms:.2f} ms")
    if errors:
        print(f"Số lỗi ghi nhận                  : {len(errors)} (mẫu: {errors[0]})")

    return {
        "confirmed_saves": confirmed_saves,
        "seeds_map": seeds_map,
        "total_reqs": total_reqs,
        "errors": errors,
    }


def run_experiment_2_restart(
    host: str,
    port: int,
    server: ExamServer | None,
    db: ExamDatabase | None,
    db_path: Path | None,
    num_students: int,
    exp1_snapshot: dict[str, Any],
) -> None:
    print("\n" + "=" * 76)
    print("THÍ NGHIỆM 2: TẮT SERVER GIỮA CHỪNG & KHỞI ĐỘNG LẠI (KIỂM TRA MẤT DỮ LIỆU)")
    print("=" * 76)

    confirmed_before: dict[tuple[str, str], tuple[int, list[str]]] = dict(exp1_snapshot["confirmed_saves"])
    seeds_before: dict[str, int] = dict(exp1_snapshot["seeds_map"])
    restarted_srv: ExamServer | None = None
    restarted_db: ExamDatabase | None = None

    if server is not None and db_path is not None:
        print("[!] Đang tắt ExamServer thật giữa chừng...")
        server.stop()
        if db is not None:
            db.close()
        time.sleep(0.2)

        print("[*] Khởi động lại ExamServer từ cùng CSDL SQLite...")
        restarted_db = ExamDatabase(db_path)
        restarted_srv = ExamServer(restarted_db, host=host, port=port, udp_port=None, max_clients=max(250, num_students + 50))
        restarted_srv.start()
        port = restarted_srv.port
        time.sleep(0.2)

    restored_answers: dict[tuple[str, str], list[str]] = {}
    restored_seeds: dict[str, int] = {}
    lock = threading.Lock()

    try:
        def reconnect_worker(idx: int) -> None:
            mssv = f"SV{idx:03d}"
            c = ExamLoadClient(host, port, timeout=8.0)
            try:
                c.send_json({"type": "LOGIN", "role": "student", "mssv": mssv, "session_id": "CA01", "pass": "123456"})
                ok = c.recv_until({"LOGIN_OK"})
                ex = c.recv_until({"EXAM"})
                seed = int(ok.get("seed", 0))
                ans_map = ex.get("saved", {})
                with lock:
                    restored_seeds[mssv] = seed
                    for qid, sel in ans_map.items():
                        restored_answers[(mssv, str(qid))] = list(sel)
                c.send_json({"type": "QUIT"})
                try:
                    c.recv_until({"BYE"})
                except EOFError:
                    pass
            finally:
                c.close()

        threads = [threading.Thread(target=reconnect_worker, args=(i,), daemon=True) for i in range(1, num_students + 1)]
        for th in threads:
            th.start()
        for th in threads:
            th.join(timeout=30.0)
    finally:
        if restarted_srv is not None:
            restarted_srv.stop()
        if restarted_db is not None:
            restarted_db.close()

    total_confirmed = len(confirmed_before)
    missing_count = sum(
        1 for key, (_, expected_sel) in confirmed_before.items()
        if restored_answers.get(key) != expected_sel
    )
    loss_rate = (missing_count / total_confirmed * 100.0) if total_confirmed > 0 else 0.0
    seed_mismatches = sum(
        1 for mssv, prev_seed in seeds_before.items() if restored_seeds.get(mssv) != prev_seed
    )

    print("\n--- BẢNG SỐ LIỆU THÍ NGHIỆM 2 ---")
    print(f"Số câu trả lời đã nhận SAVED trước khi tắt : {total_confirmed}")
    print(f"Số câu trả lời bị mất sau restart           : {missing_count}")
    print(f"Tỉ lệ mất dữ liệu                          : {loss_rate:.2f}%")
    print(f"Số thí sinh lệch shuffle_seed sau restart  : {seed_mismatches}/{len(seeds_before)}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Thực nghiệm chịu tải & độ bền LTM17 trên ExamServer thật (Nhóm 11)")
    parser.add_argument("--host", default="127.0.0.1", help="Địa chỉ Server (mặc định 127.0.0.1)")
    parser.add_argument("--port", type=int, default=9011, help="Cổng TCP (mặc định 9011)")
    parser.add_argument("--standalone", action="store_true", help="Tự khởi chạy ExamServer cục bộ để đo và test restart")
    parser.add_argument("--students", type=int, default=100, help="Số thí sinh giả lập (mặc định 100)")
    parser.add_argument("--questions", type=int, default=40, help="Số câu mỗi thí sinh làm (mặc định 40)")
    parser.add_argument("--delay-min", type=float, default=0.01, help="Nghỉ tối thiểu giữa 2 lần chọn đáp án (giây)")
    parser.add_argument("--delay-max", type=float, default=0.03, help="Nghỉ tối đa giữa 2 lần chọn đáp án (giây)")
    parser.add_argument("--duration", type=float, default=600.0, help="Thời lượng chạy tối đa của Thí nghiệm 1 (giây)")
    args = parser.parse_args()

    print("=" * 76)
    print(f"CHƯƠNG TRÌNH THỰC NGHIỆM LTM17 -> {args.host}:{args.port}")
    print("=" * 76)

    if args.standalone:
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmp_dir:
            db_file = Path(tmp_dir) / "load_exam.db"
            db = prepare_40q_database(db_file)
            srv = ExamServer(db, host=args.host, port=args.port, udp_port=None, max_clients=max(250, args.students + 50))
            srv.start()
            time.sleep(0.15)
            try:
                exp1 = run_experiment_1(
                    args.host, srv.port, args.students, args.questions,
                    args.delay_min, args.delay_max, args.duration,
                )
                run_experiment_2_restart(args.host, srv.port, srv, db, db_file, args.students, exp1)
            except Exception:
                srv.stop()
                db.close()
                raise
    else:
        exp1 = run_experiment_1(
            args.host, args.port, args.students, args.questions,
            args.delay_min, args.delay_max, args.duration,
        )
        run_experiment_2_restart(args.host, args.port, None, None, None, args.students, exp1)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
