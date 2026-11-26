"""Konstanta sistem untuk Distributed Search Engine."""

# Versi Protokol
PROTOCOL_VERSION = "1.0"
GENERATION_ID_CAPABILITY = "session_generation_v1"
ATTEMPT_ID_CAPABILITY = "task_attempt_v1"
TASK_PROGRESS_TIMEOUT_CAPABILITY = "task_progress_timeout_v1"

# Ukuran Header Framing TCP (4-byte unsigned int, Big-Endian)
HEADER_SIZE = 4
BYTE_ORDER = "big"

# Nilai Default Jaringan & Waktu
DEFAULT_MASTER_HOST = "0.0.0.0"
DEFAULT_MASTER_PORT = 5000
DEFAULT_CONNECTION_TIMEOUT = 30.0  # detik
DEFAULT_HEARTBEAT_INTERVAL = 3.0   # detik
DEFAULT_HEARTBEAT_TIMEOUT = 9.0    # 3x heartbeat interval (detik)
DEFAULT_RECONNECT_DELAY = 3.0      # interval percobaan reconnect (detik)
DEFAULT_TASK_TIMEOUT = 60.0        # detik
DEFAULT_EXPECTED_WORKERS = 9

# Tipe Pesan Komunikasi (Message Types Sesuai Ketentuan Prompt 03)
class MessageType:
    REGISTER = "REGISTER"
    REGISTER_ACK = "REGISTER_ACK"
    HEARTBEAT = "HEARTBEAT"
    HEARTBEAT_ACK = "HEARTBEAT_ACK"
    STATUS_REQUEST = "STATUS_REQUEST"
    STATUS_RESPONSE = "STATUS_RESPONSE"
    ERROR = "ERROR"
    # Task Indexing (Prompt 04)
    INDEX_TASK = "INDEX_TASK"
    INDEX_PROGRESS = "INDEX_PROGRESS"
    INDEX_RESULT = "INDEX_RESULT"
    TASK_ERROR = "TASK_ERROR"
    TASK_CANCEL = "TASK_CANCEL"
    SEARCH_TASK = "SEARCH_TASK"
    SEARCH_RESULT = "SEARCH_RESULT"
    SEARCH_ERROR = "SEARCH_ERROR"

# Status Worker
class WorkerStatus:
    ONLINE = "ONLINE"
    BUSY = "BUSY"
    OFFLINE = "OFFLINE"

# Status Tugas (Task States Sesuai Ketentuan Prompt 05)
class TaskState:
    PENDING = "PENDING"
    ASSIGNED = "ASSIGNED"
    RUNNING = "RUNNING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"
