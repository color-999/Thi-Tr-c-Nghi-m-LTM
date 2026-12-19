# ĐỒ ÁN MÔN HỌC LẬP TRÌNH MẠNG (LTM17 — NHÓM 11)
**Hệ thống thi trắc nghiệm trực tuyến trong phòng máy LAN**

- **Yêu cầu môi trường**: Python >= 3.12 (chỉ sử dụng thư viện chuẩn: `socket`, `threading`, `queue`, `sqlite3`, `json`, `hashlib`, `csv`, `tkinter`, ... — không cần `pip install` thư viện ngoài).
  - *Lưu ý Linux*: nếu thiếu giao diện `tkinter`, cài thêm `sudo apt install python3-tk`.
- **Cổng mặc định**: TCP `9011` (Server chính), UDP `8011` (Broadcast `DISCOVER -> HERE`).

---

## 1. Hướng dẫn chạy nhanh (sau khi giải nén thư mục)

Mở Terminal / PowerShell và di chuyển vào thư mục gốc của đồ án (nơi chứa `server_core.py`):

```bash
cd LTM_CuoiKi
```
*(Trên Linux/macOS có thể dùng `python3` thay cho `python`; trên Windows có thể dùng `py` hoặc `python`.)*

### 1.1. Chạy Server (khởi tạo dữ liệu demo ở lần đầu)
```bash
python server_core.py --init-demo --host 0.0.0.0 --port 9011 --udp-port 8011 --db data/exam.db
```
- Các lần chạy sau chỉ cần bỏ `--init-demo` nếu muốn giữ nguyên dữ liệu cũ trong `data/exam.db`.
- Nếu muốn chạy UDP Discovery độc lập để thử giả lập mất gói (`--loss`):
```bash
python server_udp.py --host 0.0.0.0 --port 8011 --tcp-port 9011 --loss 0.2
```

### 1.2. Chạy giao diện Giám thị (Giảng viên)
```bash
python supervisor_gui.py --host 127.0.0.1 --port 9011 --udp-port 8011
```

### 1.3. Chạy giao diện Thí sinh
```bash
python student_gui.py --host 127.0.0.1 --port 9011 --udp-port 8011
```

### 1.4. Chạy trên nhiều máy trong mạng LAN
1. **Máy Server**: chạy `server_core.py` với `--host 0.0.0.0` và mở tường lửa cho cổng **TCP `9011`** + **UDP `8011`** (hoặc tạm tắt Windows Defender Firewall trong mạng Private khi demo).
2. **Máy Giám thị / Máy Thí sinh**: mở `supervisor_gui.py` hoặc `student_gui.py`, bấm nút **Dò Server LAN** để tự tìm IP Server qua UDP Broadcast; nếu mạng chặn broadcast thì nhập trực tiếp IP LAN của máy Server (ví dụ `192.168.1.10`) vào ô **Địa chỉ Server (IP)**.

---

## 2. Chạy kiểm thử tự động & thực nghiệm đo tải

### 2.1. Bộ kiểm thử tự động (18 ca kiểm thử đầy đủ)
```bash
python test_auto.py --host 127.0.0.1 --port 9011 --udp-port 8011 --standalone
```

### 2.2. Kiểm thử thành phần (không cần mở cửa sổ giao diện)
```bash
python supervisor_gui.py --selftest
python client_network.py --host 127.0.0.1 --port 9011 --udp-port 8011 --selftest
python student_gui.py --selftest
```
*(Lưu ý: `client_network.py --selftest` và `student_gui.py --selftest` sẽ kiểm tra kết nối sống tới `127.0.0.1:9011` nếu Server đang bật.)*

### 2.3. Thực nghiệm chịu tải 100 thí sinh × 40 câu & tắt/bật lại Server
```bash
# Chạy nhanh kiểm chứng độ trễ SAVE->SAVED và mất dữ liệu 0% khi restart Server
python exp_load.py --host 127.0.0.1 --port 9011 --standalone

# Chạy đúng nhịp chọn đáp án ngẫu nhiên 1–3 giây trong tối đa 10 phút (600s)
python exp_load.py --host 127.0.0.1 --port 9011 --standalone --delay-min 1.0 --delay-max 3.0 --duration 600
```

---

## 3. Tài khoản & dữ liệu thử (`--init-demo`)

- **Tài khoản Giám thị**: `admin` / Mật khẩu: `admin123`
- **Ca thi mẫu**:
  - `CA01` (30 phút, `RUNNING`, 8 câu mẫu) — Mật khẩu ca: `123456`
  - `CA02` (2 phút, `RUNNING`, 3 câu mẫu) — Mật khẩu ca: `123456`
- **Danh sách MSSV thử có sẵn**: `3120224100`, `3120224037`, `3120224116`, `3120224161`, `3120224177` và `SV001`..`SV100`
- **Dữ liệu mẫu trong thư mục `data/`**:
  - Ngân hàng câu hỏi Moodle GIFT: `data/ngan_hang_mau.gift`
  - Ngân hàng câu hỏi CSV: `data/ngan_hang_mau.csv`
  - Danh sách thí sinh CSV: `data/thi_sinh_mau.csv`

---

## 4. Bảng chức năng – tệp – người phụ trách

| Thành viên (MSSV) | Chức năng chính phụ trách | Tệp phụ trách |
|---|---|---|
| **TV1 — Hồ Dương Thanh Việt** (`3120224177`) | Đóng khung JSON Lines, `LineBuffer`, UDP Broadcast `DISCOVER/HERE` (8011), dò LAN & nhập IP dự phòng, lớp mạng `ClientNetworkManager` | `config.py`, `protocol.py`, `server_udp.py`, `client_network.py` |
| **TV2 — Lê Minh Quân** (`3120224116`) | Bộ đọc GIFT (câu đơn, nhiều đáp án, trọng số, bỏ qua & báo rõ dạng chưa hỗ trợ) & CSV, sinh đề theo ma trận chương/mức độ, tách Kho `BANK` | `gift_parser.py`, `csv_importer.py`, `question_importer.py`, `exam_generator.py` |
| **TV3 — Ngô Nguyên Ngọc** (`3120224100`) | Xác thực PBKDF2-HMAC, chống trùng phiên `SESSION_REPLACED`, cấp phép đổi máy (`ALLOW_SWITCH`), đồng hồ chuẩn Server (`TIME`, `EXTEND`, `TIMEOUT`), `MONITOR`, `KICK`, điều khiển & lịch ca thi | `server_core.py`, `db_manager.py`, `supervisor_gui.py` |
| **TV4 — Đinh Thị Mỹ Duyên** (`3120224037`) | Xáo đề nhất quán theo `shuffle_seed`, xử lý gói `SAVE` với `seq` chống ghi đè, hàng đợi lưu ngoại tuyến `OfflineSaveQueue`, giao diện thí sinh Tkinter 3 màn hình | `exam_logic.py`, `client_network.py`, `student_gui.py`, `exp_load.py` |
| **TV5 — Phan Thanh Trúc** (`3120224161`) | Nộp bài `SUBMIT` & thu bài cưỡng chế `FORCE_SUBMIT`, chấm điểm câu đơn/nhiều đáp án có trọng số, thống kê bảng điểm & từng câu `RESULTS`, xuất báo cáo CSV, chat phòng thi, bộ kiểm thử tự động | `exam_logic.py`, `db_manager.py`, `test_auto.py` |
