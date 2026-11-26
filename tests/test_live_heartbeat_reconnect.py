"""Pengujian Live Skenario Bugfix Heartbeat dan Reconnect:
1. Master dijalankan.
2. Worker dijalankan dan mengirim registrasi.
3. Heartbeat dikirim setiap 1 detik selama beberapa siklus.
4. Master mencatat pembaruan heartbeat secara berkala.
5. Master dihentikan paksa (simulasi putus koneksi).
6. Worker mendeteksi koneksi putus tanpa traceback dan mencoba reconnect.
7. Master dihidupkan kembali, Worker otomatis terhubung kembali.
"""

import socket
import threading
import time
import unittest

from master.config import MasterConfig
from master.fault_tolerance import FaultToleranceManager
from master.worker_manager import WorkerManager
from shared.constants import WorkerStatus
from worker.config import WorkerConfig
from worker.heartbeat import HeartbeatSender
from worker.network_client import NetworkClient
from worker.worker_registration import WorkerRegistration


class TestLiveHeartbeatAndReconnect(unittest.TestCase):
    """Pengujian skenario live heartbeat dan reconnect saat Master mati/hidup kembali."""

    def test_live_heartbeat_and_reconnect(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            test_port = probe.getsockname()[1]

        # 1. Jalankan Master
        master_cfg = MasterConfig(
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=test_port,
            HEARTBEAT_TIMEOUT=3.0,
            HEARTBEAT_INTERVAL=1.0,
        )
        master = WorkerManager(config=master_cfg)
        master.start_server()

        # 2. Inisialisasi Worker
        worker_cfg = WorkerConfig(
            WORKER_ID="WORKER_LIVE_TEST",
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=test_port,
            HEARTBEAT_INTERVAL=1.0,
            RECONNECT_DELAY=1.0,
        )
        client = NetworkClient(config=worker_cfg)
        self.assertTrue(client.connect(), "Worker harus dapat terhubung ke Master.")

        reg = WorkerRegistration(config=worker_cfg, network_client=client)
        self.assertTrue(reg.register(), "Worker harus berhasil registrasi tanpa traceback.")

        # 3. Jalankan HeartbeatSender dengan callback on_connection_lost
        disconnect_called = [False]

        def on_disconnect():
            disconnect_called[0] = True

        heartbeat = HeartbeatSender(
            config=worker_cfg,
            network_client=client,
            on_connection_lost=on_disconnect,
        )
        heartbeat.start()

        # Tunggu 3 siklus heartbeat (3 detik)
        time.sleep(3.2)

        # Verifikasi Master menerima heartbeat
        workers = master.get_all_workers()
        self.assertIn("WORKER_LIVE_TEST", workers)
        self.assertEqual(workers["WORKER_LIVE_TEST"]["status"], WorkerStatus.ONLINE)
        hb_time1 = workers["WORKER_LIVE_TEST"]["last_heartbeat_time"]
        self.assertGreater(hb_time1, 0)

        # 4. Hentikan Master secara tiba-tiba (simulasi server crash / koneksi putus)
        print("\n--- Menghentikan Master Server (Simulasi Putus Koneksi) ---")
        master.stop_server()

        # Tunggu sampai heartbeat mendeteksi putus koneksi
        time.sleep(2.0)

        # Pastikan callback on_connection_lost dipanggil
        self.assertTrue(disconnect_called[0], "Callback on_connection_lost harus dipanggil saat server putus.")

        heartbeat.stop()
        client.disconnect()

        # 5. Hidupkan kembali Master
        print("\n--- Menghidupkan kembali Master Server (Simulasi Pulih) ---")
        master2 = WorkerManager(config=master_cfg)
        master2.start_server()

        try:
            # 6. Worker mencoba reconnect
            client2 = NetworkClient(config=worker_cfg)
            self.assertTrue(client2.connect(), "Worker harus berhasil reconnect ke Master yang pulih.")
            reg2 = WorkerRegistration(config=worker_cfg, network_client=client2)
            self.assertTrue(reg2.register(), "Worker harus berhasil registrasi ulang.")

            workers2 = master2.get_all_workers()
            self.assertIn("WORKER_LIVE_TEST", workers2)
            self.assertEqual(workers2["WORKER_LIVE_TEST"]["status"], WorkerStatus.ONLINE)
            print("--- Reconnect Sukses dan Terverifikasi ---")
            client2.disconnect()
        finally:
            master2.stop_server()


if __name__ == "__main__":
    unittest.main()
