"""Integration test untuk komunikasi TCP Master-Worker:
- Registrasi Worker
- Koneksi multiple Worker secara bersamaan
- Pertukaran Heartbeat
- Fault tolerance timeout (Worker OFFLINE)
- Reconnect Worker
"""

import time
import unittest

from master.config import MasterConfig
from master.fault_tolerance import FaultToleranceManager
from master.worker_manager import WorkerManager
from shared.constants import MessageType, WorkerStatus
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.network_client import NetworkClient
from worker.worker_registration import WorkerRegistration


class TestMasterWorkerIntegration(unittest.TestCase):
    """Pengujian alur TCP Master dan Worker pada port lokal loopback."""

    @classmethod
    def setUpClass(cls):
        # Gunakan port khusus untuk testing agar tidak tabrakan dengan port aplikasi utama
        cls.test_port = 5999
        cls.master_config = MasterConfig(
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=cls.test_port,
            HEARTBEAT_TIMEOUT=2.0,  # 2 detik agar pengujian timeout cepat
            HEARTBEAT_INTERVAL=0.5,
        )
        cls.worker_manager = WorkerManager(config=cls.master_config)
        cls.worker_manager.start_server()

        cls.fault_tolerance = FaultToleranceManager(
            config=cls.master_config,
            worker_manager=cls.worker_manager,
        )
        cls.fault_tolerance.start_heartbeat_monitor()
        time.sleep(0.2)

    @classmethod
    def tearDownClass(cls):
        cls.fault_tolerance.stop_heartbeat_monitor()
        cls.worker_manager.stop_server()
        time.sleep(0.2)

    def test_01_worker_registration(self):
        """Menguji bahwa Worker berhasil melakukan connect dan registrasi."""
        worker_cfg = WorkerConfig(
            WORKER_ID="WORKER_INT_01",
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=self.test_port,
        )
        client = NetworkClient(config=worker_cfg)
        self.assertTrue(client.connect())

        reg = WorkerRegistration(config=worker_cfg, network_client=client)
        self.assertTrue(reg.register())

        # Verifikasi data tercatat di Master
        workers = self.worker_manager.get_all_workers()
        self.assertIn("WORKER_INT_01", workers)
        self.assertEqual(workers["WORKER_INT_01"]["status"], WorkerStatus.ONLINE)

        client.disconnect()

    def test_02_multiple_workers_concurrent(self):
        """Menguji 3 Worker terkoneksi secara bersamaan."""
        clients = []
        worker_ids = ["WORKER_MULTI_A", "WORKER_MULTI_B", "WORKER_MULTI_C"]

        try:
            for w_id in worker_ids:
                cfg = WorkerConfig(
                    WORKER_ID=w_id,
                    MASTER_HOST="127.0.0.1",
                    MASTER_PORT=self.test_port,
                )
                client = NetworkClient(config=cfg)
                self.assertTrue(client.connect())
                reg = WorkerRegistration(config=cfg, network_client=client)
                self.assertTrue(reg.register())
                clients.append(client)

            # Verifikasi ketiga worker terdaftar dan status ONLINE
            workers = self.worker_manager.get_all_workers()
            for w_id in worker_ids:
                self.assertIn(w_id, workers)
                self.assertEqual(workers[w_id]["status"], WorkerStatus.ONLINE)
        finally:
            for c in clients:
                c.disconnect()

    def test_03_heartbeat_exchange(self):
        """Menguji pengiriman HEARTBEAT dan penerimaan HEARTBEAT_ACK."""
        cfg = WorkerConfig(
            WORKER_ID="WORKER_HB_01",
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=self.test_port,
        )
        client = NetworkClient(config=cfg)
        self.assertTrue(client.connect())
        reg = WorkerRegistration(config=cfg, network_client=client)
        self.assertTrue(reg.register())

        initial_hb = self.worker_manager.get_all_workers()["WORKER_HB_01"]["last_heartbeat_time"]

        time.sleep(0.2)
        # Kirim Heartbeat
        hb_msg = MessageFactory.create_heartbeat(
            worker_id="WORKER_HB_01",
            metrics={"cpu_percent": 25.0, "ram_percent": 50.0},
        )
        self.assertTrue(client.send_message(hb_msg))

        ack = client.receive_message()
        self.assertEqual(ack.get("type"), MessageType.HEARTBEAT_ACK)

        updated_hb = self.worker_manager.get_all_workers()["WORKER_HB_01"]["last_heartbeat_time"]
        self.assertGreater(updated_hb, initial_hb)

        client.disconnect()

    def test_04_fault_tolerance_timeout_and_reconnect(self):
        """Menguji bahwa Worker yang berhenti mengirim heartbeat ditandai OFFLINE, lalu ONLINE kembali saat reconnect."""
        cfg = WorkerConfig(
            WORKER_ID="WORKER_RECONNECT_01",
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=self.test_port,
        )
        client = NetworkClient(config=cfg)
        self.assertTrue(client.connect())
        reg = WorkerRegistration(config=cfg, network_client=client)
        self.assertTrue(reg.register())
        old_session = self.worker_manager.workers["WORKER_RECONNECT_01"]

        # Putuskan socket klien secara tiba-tiba tanpa unregister
        client.disconnect()

        # Tunggu melebihi timeout (HEARTBEAT_TIMEOUT = 2.0 detik)
        time.sleep(2.5)

        # Status harus menjadi OFFLINE
        workers = self.worker_manager.get_all_workers()
        self.assertEqual(workers["WORKER_RECONNECT_01"]["status"], WorkerStatus.OFFLINE)

        # Sekarang uji RECONNECT dengan Worker ID yang sama
        client2 = NetworkClient(config=cfg)
        self.assertTrue(client2.connect())
        reg2 = WorkerRegistration(config=cfg, network_client=client2)
        self.assertTrue(reg2.register())

        # Status harus kembali ONLINE
        workers_after = self.worker_manager.get_all_workers()
        self.assertEqual(workers_after["WORKER_RECONNECT_01"]["status"], WorkerStatus.ONLINE)
        self.assertFalse(
            self.worker_manager.mark_worker_offline(
                "WORKER_RECONNECT_01",
                expected_session=old_session,
            )
        )
        self.assertEqual(
            self.worker_manager.get_all_workers()["WORKER_RECONNECT_01"]["status"],
            WorkerStatus.ONLINE,
        )

        client2.disconnect()


if __name__ == "__main__":
    unittest.main()
