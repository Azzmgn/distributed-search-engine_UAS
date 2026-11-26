"""Pengirim detak jantung (Heartbeat) periodik pada Worker.

Tanggung Jawab:
- Berjalan di background thread secara berkala (default: 3 detik).
- Mengambil metrik CPU utilization dan RAM utilization terkini via ResourceMonitor.
- Mengirimkan pesan HEARTBEAT ke Master secara thread-safe tanpa memblokir socket reader.
- Menerima notifikasi rekaman ACK dari socket listener.
- Menghentikan thread dengan rapi dan memicu callback on_connection_lost saat koneksi terputus.
"""

import threading
import time
from typing import Any, Callable, Optional

from shared.constants import WorkerStatus
from shared.logger import setup_logger
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.network_client import NetworkClient
from worker.resource_monitor import ResourceMonitor

logger = setup_logger("HeartbeatSender")


class HeartbeatSender:
    """Mengelola pengiriman sinyal heartbeat secara periodik ke Master."""

    def __init__(
        self,
        config: WorkerConfig,
        network_client: NetworkClient,
        on_connection_lost: Optional[Callable[[], None]] = None,
        resource_monitor: Optional[Any] = None,
    ):
        self.config = config
        self.client = network_client
        self.on_connection_lost = on_connection_lost
        self.resource_monitor = resource_monitor or ResourceMonitor
        self.is_running = False
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._callback_called = False
        self._callback_lock = threading.Lock()
        self.last_ack_time = time.time()

    def record_ack(self):
        """Mencatat konfirmasi HEARTBEAT_ACK yang diterima dari Master."""
        self.last_ack_time = time.time()

    def _notify_connection_lost(self):
        """Memanggil callback on_connection_lost tepat satu kali."""
        with self._callback_lock:
            if not self._callback_called:
                self._callback_called = True
                if self.on_connection_lost:
                    try:
                        self.on_connection_lost()
                    except Exception as err:
                        logger.error(f"Error saat mengeksekusi callback on_connection_lost: {err}")

    def start(self):
        """Memulai pengiriman detak jantung di background thread."""
        if self.is_running:
            return
        self.is_running = True
        self._stop_event.clear()
        self._callback_called = False
        self.last_ack_time = time.time()
        self._thread = threading.Thread(
            target=self._heartbeat_loop,
            name=f"HeartbeatThread-{self.config.WORKER_ID}",
            daemon=True,
        )
        self._thread.start()
        logger.info(f"Heartbeat aktif (Interval: {self.config.HEARTBEAT_INTERVAL} detik)")

    def _heartbeat_loop(self):
        """Loop pengiriman pesan HEARTBEAT secara berkala."""
        while self.is_running and not self._stop_event.is_set():
            # Tunggu sesuai interval atau bangun seketika saat dihentikan
            stopped = self._stop_event.wait(timeout=self.config.HEARTBEAT_INTERVAL)
            if stopped or not self.is_running:
                break

            try:
                metrics = self.resource_monitor.get_current_metrics()
                heartbeat_msg = MessageFactory.create_heartbeat(
                    worker_id=self.config.WORKER_ID,
                    metrics=metrics,
                    status=WorkerStatus.ONLINE,
                )

                # Kirim HEARTBEAT ke Master (thread-safe)
                if not self.client.send_message(heartbeat_msg):
                    logger.warning("Gagal mengirim HEARTBEAT. Socket ke Master tidak terhubung.")
                    self.is_running = False
                    self._notify_connection_lost()
                    break

                logger.info(
                    f"[HEARTBEAT] Terkirim ke Master | CPU: {metrics.get('cpu_percent', 0.0)}% | RAM: {metrics.get('ram_percent', 0.0)}%"
                )

                # Periksa apakah Master sudah terlalu lama tidak merespons ACK
                time_since_ack = time.time() - self.last_ack_time
                if time_since_ack > self.config.HEARTBEAT_INTERVAL * 4:
                    logger.warning(
                        f"Master tidak membalas HEARTBEAT_ACK selama {time_since_ack:.1f} detik. Koneksi dianggap terputus."
                    )
                    self.is_running = False
                    self._notify_connection_lost()
                    break

            except Exception as err:
                logger.error(f"Kesalahan tidak terduga pada siklus heartbeat: {err}")
                self.is_running = False
                self._notify_connection_lost()
                break

    def stop(self):
        """Menghentikan thread pengirim heartbeat secara terkontrol."""
        self.is_running = False
        self._stop_event.set()
        if self._thread and self._thread.is_alive():
            if threading.current_thread() != self._thread:
                self._thread.join(timeout=2.0)
        logger.info("Heartbeat dihentikan.")
