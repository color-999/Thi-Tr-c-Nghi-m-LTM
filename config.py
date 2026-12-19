"""Cấu hình mạng và giao thức dùng chung cho LTM17 (Nhóm 11 - 24-0101).

Lệnh chạy tham khảo:
    python server_udp.py --host 0.0.0.0 --port 8011 --tcp-port 9011
    python client_network.py --host 127.0.0.1 --port 9011 --udp-port 8011 --selftest
"""

from pathlib import Path

# Địa chỉ và cổng mạng mặc định
DEFAULT_SERVER_HOST = "0.0.0.0"
DEFAULT_CLIENT_HOST = "127.0.0.1"
TCP_PORT = 9011
UDP_DISCOVER_PORT = 8011

# Giới hạn kích thước và bộ đệm
MAX_LINE = 65536            # 64 KB tối đa cho mỗi dòng JSON Lines trên TCP
MAX_DGRAM = 1200            # <= 1200 byte tránh phân mảnh IP qua LAN
RECV_CHUNK = 4096           # Kích thước mỗi lần recv()
MAX_CLIENTS = 200           # Giới hạn kết nối đồng thời mặc định
OUT_QUEUE_MAX = 100         # Giới hạn hàng đợi gửi mỗi kết nối

# Hẹn giờ, nhịp tim và thử lại
CONNECT_TIMEOUT = 5.0
IO_TIMEOUT = 1.0
PING_INTERVAL = 10.0        # Nhịp tim PING/PONG mỗi 10 giây
PING_DEAD_TIMEOUT = 25.0    # Ngưỡng quá hạn không nhận phản hồi/PONG
UI_POLL_MS = 50             # Chu kỳ cập nhật giao diện Tkinter qua root.after()

DISCOVER_TIMEOUT = 1.0      # Thời gian chờ mỗi lượt DISCOVER
DISCOVER_MAX_RETRIES = 3    # Thử lại tối đa 3 lần trước khi nhập IP dự phòng
DISCOVER_BACKOFF = 1.5

RECONNECT_MAX_ATTEMPTS = 5
RECONNECT_BASE_DELAY = 1.0
RECONNECT_MAX_DELAY = 8.0

SERVER_TITLE = "LTM17 Quiz Server - Nhom 11"

# Đường dẫn dữ liệu
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
DB_PATH = DATA_DIR / "exam.db"

# Mã lỗi chuẩn E001 - E010
ERR_BAD_FORMAT = "E001"
ERR_OUT_OF_SEQUENCE = "E002"
ERR_AUTH_FAILED = "E003"
ERR_SESSION_REPLACED = "E004"
ERR_EXAM_STATE = "E005"
ERR_EXAM_LOCKED = "E006"
ERR_STALE_SEQ = "E007"
ERR_PERMISSION = "E008"
ERR_LIMIT_EXCEEDED = "E009"
ERR_NOT_FOUND = "E010"

# --- BẮT ĐẦU PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) - Xác thực, đồng hồ & giám sát ---
# Băm mật khẩu ca / giám thị bằng PBKDF2-HMAC-SHA256 (không lưu mật khẩu thô)
PBKDF2_ALGO = "sha256"
PBKDF2_ITERATIONS = 120_000
PBKDF2_SALT_BYTES = 16
MAX_LOGIN_FAILS = 5             # Sai mật khẩu quá 5 lần trên 1 kết nối -> E009 và ngắt

# Đồng hồ chuẩn Server & giám sát trực tiếp
TICK_INTERVAL = 0.5             # Chu kỳ luồng nền kiểm tra hạn nộp (deadline)
TIME_SYNC_INTERVAL = 15.0       # Đẩy gói TIME đồng bộ đồng hồ cho thí sinh mỗi 15 giây
MONITOR_PUSH_INTERVAL = 2.0     # Đẩy bảng MONITOR cho giám thị đã đăng ký mỗi 2 giây
MAX_EXTEND_SEC = 3600           # Gia hạn tối đa mỗi lần 60 phút

# Tài khoản giám thị mặc định chỉ dùng khi chạy --init-demo
DEFAULT_SUPERVISOR_USER = "admin"
DEFAULT_SUPERVISOR_PASS = "admin123"
# --- KẾT THÚC PHẦN CỦA TV3: NGÔ NGUYÊN NGỌC (3120224100) ---