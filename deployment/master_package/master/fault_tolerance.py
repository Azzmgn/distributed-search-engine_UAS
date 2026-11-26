"""Mekanisme Fault Tolerance dan Pemantauan Kegagalan pada Master.

Tanggung Jawab:
- Memantau keaktifan detak jantung (HEARTBEAT) seluruh Worker secara periodik.
- Mendeteksi worker yang melewati batas HEARTBEAT_TIMEOUT (default 9 detik).
- Menandai Worker yang terlambat/tidak merespons sebagai OFFLINE secara otomatis.
- Mencatat log kegagalan untuk keperluan evaluasi sistem terdistribusi.
"""

import threading
import time
from typing import Callable, Optional

from shared.constants import WorkerStatus
from shared.logger import setup_logger
from master.config import MasterConfig
from master.worker_manager import WorkerManager

logger = setup_logger("FaultTolerance")


class FaultToleranceManager:
    """Memantau detak jantung worker dan mendeteksi node yang mengalami crash/timeout."""

    def __init__(
        self,
        config: MasterConfig,
        worker_manager: WorkerManager,
        on_worker_timeout_callback: Optional[Callable[[str], None]] = None,
    ):
        self.config = config
        self.worker_manager = worker_manager
        self.on_worker_timeout = on_worker_timeout_callback
        self.is_monitoring = False
        self._monitor_thread: Optional[threading.Thread] = None

    def start_heartbeat_monitor(self):
        """Menjalankan thread pemantau timeout heartbeat worker."""
        if self.is_monitoring:
            return
        self.is_monitoring = True
        self._monitor_thread = threading.Thread(
            target=self._monitor_loop,
            name="FaultToleranceMonitorThread",
            daemon=True,
        )
        self._monitor_thread.start()
        logger.info(
            f"Heartbeat Monitor aktif (Timeout threshold: {self.config.HEARTBEAT_TIMEOUT}s)"
        )

    def _monitor_loop(self):
        """Loop pengecekan status heartbeat seluruh worker setiap 1 detik."""
        while self.is_monitoring:
            time.sleep(1.0)
            now = time.time()
            all_workers = self.worker_manager.get_all_workers()

            for worker_id, data in all_workers.items():
                if data["status"] == WorkerStatus.ONLINE:
                    time_since_heartbeat = now - data["last_heartbeat_time"]

                    if time_since_heartbeat > self.config.HEARTBEAT_TIMEOUT:
                        logger.warning(
                            f"[TIMEOUT] Worker {worker_id} tidak mengirim heartbeat "
                            f"selama {time_since_heartbeat:.1f} detik. Status diubah menjadi OFFLINE."
                        )
                        self.worker_manager.mark_worker_offline(
                            worker_id,
                            expected_generation_id=data.get("generation_id"),
                        )
                        if self.on_worker_timeout:
                            self.on_worker_timeout(worker_id)

    def stop_heartbeat_monitor(self):
        """Menghentikan thread pemantau."""
        self.is_monitoring = False
        logger.info("Heartbeat Monitor dihentikan.")
