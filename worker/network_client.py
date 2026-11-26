"""Klien komunikasi jaringan TCP untuk Worker.

Tanggung Jawab:
- Membuka dan mengelola koneksi TCP socket ke Master Node.
- Menyediakan pengiriman pesan terenkapsulasi thread-safe ke Master via NetworkProtocol.
- Menyediakan fungsi terima pesan ber-framing lengkap dari Master.
- Menutup socket dengan aman saat terjadi kegagalan atau pemutusan koneksi.
"""

import socket
import threading
from typing import Any, Dict, Optional

from shared.constants import MessageType
from shared.exceptions import ConnectionClosedError, NetworkError, ProtocolError
from shared.logger import setup_logger
from shared.protocol import NetworkProtocol
from worker.config import WorkerConfig

logger = setup_logger("NetworkClient")


class NetworkClient:
    """Mengelola koneksi socket TCP ke komputer Master secara thread-safe."""

    def __init__(self, config: WorkerConfig):
        self.config = config
        self.socket: Optional[socket.socket] = None
        self.is_connected = False
        self.generation_id: Optional[str] = None
        self._send_lock = threading.Lock()

    def connect(self) -> bool:
        """Membuka koneksi socket TCP ke Master Node."""
        self.disconnect()
        try:
            sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            sock.settimeout(10.0)  # Timeout 10s saat koneksi awal
            sock.connect((self.config.MASTER_HOST, self.config.MASTER_PORT))
            sock.settimeout(10.0)  # Timeout 10s untuk deteksi putus koneksi
            self.socket = sock
            self.is_connected = True
            logger.info(
                f"Berhasil terhubung ke Master pada {self.config.MASTER_HOST}:{self.config.MASTER_PORT}"
            )
            return True
        except (socket.error, OSError) as err:
            logger.error(
                f"Gagal menghubungkan ke Master ({self.config.MASTER_HOST}:{self.config.MASTER_PORT}): {err}"
            )
            self.disconnect()
            return False

    def send_message(self, message: Dict[str, Any]) -> bool:
        """Mengirim pesan terenkapsulasi ke Master secara thread-safe."""
        if not self.is_connected or not self.socket:
            return False
        outgoing_message = message
        if message.get("type") != MessageType.REGISTER:
            if not self.generation_id:
                logger.error("Pesan Worker ditolak sebelum generation ID diterima.")
                return False
            outgoing_message = dict(message)
            outgoing_message["generation_id"] = self.generation_id
        with self._send_lock:
            try:
                NetworkProtocol.send_message(self.socket, outgoing_message)
                return True
            except (ConnectionClosedError, OSError) as err:
                logger.warning(f"Koneksi terputus saat mengirim pesan: {err}")
                self.disconnect()
                return False

    def receive_message(self) -> Dict[str, Any]:
        """Menerima satu pesan lengkap dari Master."""
        if not self.is_connected or not self.socket:
            raise ConnectionClosedError("Socket tidak dalam kondisi terhubung.")
        try:
            return NetworkProtocol.unpack_message(self.socket)
        except (ConnectionClosedError, ProtocolError, OSError) as err:
            self.disconnect()
            raise ConnectionClosedError(f"Gagal menerima pesan: {err}")

    def disconnect(self):
        """Menutup koneksi socket dengan aman."""
        self.is_connected = False
        self.generation_id = None
        if self.socket:
            try:
                self.socket.close()
            except OSError:
                pass
            self.socket = None

    def set_generation_id(self, generation_id: str):
        """Store the generation assigned to the currently registered connection."""
        if not generation_id:
            raise ValueError("generation_id cannot be empty.")
        if not self.is_connected:
            raise ConnectionClosedError(
                "Cannot set generation_id on a disconnected client."
            )
        self.generation_id = generation_id
