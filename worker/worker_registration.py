"""Prosedur registrasi Worker kepada Master saat pertama kali terhubung.

Tanggung Jawab:
- Mengumpulkan spesifikasi hardware lokal (CPU Cores, RAM, Hostname, CPU %).
- Mengirim pesan REGISTER ke Master.
- Menunggu dan memverifikasi balasan REGISTER_ACK dari Master.
"""

from typing import Any, Dict, Optional

from shared.constants import (
    ATTEMPT_ID_CAPABILITY,
    GENERATION_ID_CAPABILITY,
    MessageType,
    TASK_PROGRESS_TIMEOUT_CAPABILITY,
)
from shared.exceptions import ConnectionClosedError, WorkerRegistrationError
from shared.logger import setup_logger
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.indexer import LocalIndexer
from worker.network_client import NetworkClient
from worker.resource_monitor import ResourceMonitor

logger = setup_logger("WorkerRegistration")


class WorkerRegistration:
    """Mengelola alur pendaftaran awal Worker ke Master."""

    def __init__(
        self,
        config: WorkerConfig,
        network_client: NetworkClient,
        indexer: Optional[LocalIndexer] = None,
    ):
        self.config = config
        self.client = network_client
        self.indexer = indexer

    def register(self) -> bool:
        """Mengirimkan pesan REGISTER dan memverifikasi REGISTER_ACK dari Master."""
        specs = ResourceMonitor.get_hardware_specs()
        if self.indexer:
            has_index = self.indexer.load_from_disk()
            specs["index_available"] = has_index and self.indexer.get_total_documents() > 0
            specs["indexed_documents"] = self.indexer.get_total_documents()
        specs["protocol_capabilities"] = [
            GENERATION_ID_CAPABILITY,
            ATTEMPT_ID_CAPABILITY,
            TASK_PROGRESS_TIMEOUT_CAPABILITY,
        ]

        logger.info(
            f"Mendaftarkan {self.config.WORKER_ID} ke Master | Hostname: {specs['hostname']} "
            f"| Cores: {specs['cpu_cores_logical']} | RAM: {specs['ram_total_mb']} MB"
        )

        register_msg = MessageFactory.create_register(
            worker_id=self.config.WORKER_ID,
            specs=specs,
        )

        if not self.client.send_message(register_msg):
            logger.error("Gagal mengirim pesan REGISTER ke Master.")
            return False

        try:
            ack_msg = self.client.receive_message()
            msg_type = ack_msg.get("type")
            if msg_type == MessageType.REGISTER_ACK:
                payload = ack_msg.get("payload", {})
                status = payload.get("status")
                if status in ["OK", "RECONNECTED"]:
                    generation_id = payload.get("generation_id")
                    capabilities = payload.get("protocol_capabilities", [])
                    if (
                        not isinstance(generation_id, str)
                        or not generation_id
                        or not isinstance(capabilities, list)
                        or GENERATION_ID_CAPABILITY not in capabilities
                        or ATTEMPT_ID_CAPABILITY not in capabilities
                        or TASK_PROGRESS_TIMEOUT_CAPABILITY not in capabilities
                    ):
                        logger.error(
                            "Master tidak mengirim generation ID dan kapabilitas attempt "
                            "yang diwajibkan; Worker menolak sesi tanpa perlindungan sesi/task."
                        )
                        return False
                    self.client.set_generation_id(generation_id)
                    logger.info(
                        f"Registrasi Sukses ({status}): {payload.get('message', 'Diterima oleh Master')}"
                    )
                    return True
                else:
                    logger.error(f"Registrasi ditolak oleh Master: {payload.get('message')}")
                    return False
            elif msg_type == MessageType.ERROR:
                error_payload = ack_msg.get("payload", {})
                logger.error(
                    f"Master mengembalikan error registrasi: [{error_payload.get('code')}] {error_payload.get('message')}"
                )
                return False
            else:
                logger.error(f"Menerima respons tak terduga saat registrasi: {msg_type}")
                return False
        except ConnectionClosedError as err:
            logger.error(f"Koneksi terputus saat menunggu REGISTER_ACK: {err}")
            return False
