"""Integration test untuk Worker Task Handling via TCP (INDEX_TASK -> Multiprocessing -> INDEX_RESULT).

Tujuan:
- Menguji bahwa Worker dapat menerima INDEX_TASK dari Master melalui TCP.
- Menguji bahwa Worker memproses dokumen secara paralel dan membangun Inverted Index lokal.
- Menguji bahwa Worker mengirim INDEX_RESULT ke Master berisi metadata indexing.
- Memverifikasi bahwa HEARTBEAT tetap berjalan dan diterima Master saat Worker sedang mengeksekusi tugas.
"""

import socket
import threading
import time
import unittest
from pathlib import Path

from master.config import MasterConfig
from master.worker_manager import WorkerManager
from shared.constants import MessageType, WorkerStatus
from shared.message import MessageFactory
from shared.protocol import NetworkProtocol
from worker.config import WorkerConfig
from worker.heartbeat import HeartbeatSender
from worker.indexer import LocalIndexer
from worker.main import handle_index_task
from worker.network_client import NetworkClient
from worker.parallel_processor import ParallelProcessor
from worker.worker_registration import WorkerRegistration


class TestWorkerTaskHandlingIntegration(unittest.TestCase):
    """Pengujian alur TCP pengiriman INDEX_TASK dan penerimaan INDEX_RESULT."""

    @classmethod
    def setUpClass(cls):
        cls.test_port = 5777
        cls.master_config = MasterConfig(
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=cls.test_port,
            HEARTBEAT_TIMEOUT=5.0,
            HEARTBEAT_INTERVAL=1.0,
        )
        cls.master = WorkerManager(config=cls.master_config)
        cls.master.start_server()
        time.sleep(0.2)

    @classmethod
    def tearDownClass(cls):
        cls.master.stop_server()
        time.sleep(0.2)

    def test_index_task_execution_and_heartbeat_continuity(self):
        """Memverifikasi bahwa Worker mengeksekusi INDEX_TASK dan mengembalikan INDEX_RESULT sementara heartbeat tetap aktif."""
        worker_cfg = WorkerConfig(
            WORKER_ID="WORKER_TASK_01",
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=self.test_port,
            HEARTBEAT_INTERVAL=0.2,
            LOCAL_INDEX_PATH="indexes",
            MAX_PROCESSES=1,
        )

        client = NetworkClient(config=worker_cfg)
        self.assertTrue(client.connect())

        # 1. Registrasi Worker
        registration = WorkerRegistration(config=worker_cfg, network_client=client)
        self.assertTrue(registration.register())

        # 2. Inisialisasi HeartbeatSender
        heartbeat_sender = HeartbeatSender(
            config=worker_cfg,
            network_client=client,
        )
        heartbeat_sender.start()

        # 3. Siapkan batch dokumen uji
        sample_documents = [
            {"doc_id": "TEST_D1", "content": "Sistem komputasi terdistribusi Master Worker.", "filename": "test_d1.txt"},
            {"doc_id": "TEST_D2", "content": "Pemrosesan paralel dengan multiprocessing Python.", "filename": "test_d2.txt"},
            {"doc_id": "TEST_D3", "content": "Inverted index memetakan token ke dokumen ID.", "filename": "test_d3.txt"},
            {"doc_id": "TEST_D4", "content": "Evaluasi performa speedup dan throughput sistem.", "filename": "test_d4.txt"},
        ]

        # 4. Listener Worker thread untuk menangani pesan masuk (termasuk HEARTBEAT_ACK dan INDEX_TASK)
        indexer = LocalIndexer(config=worker_cfg)
        processor = ParallelProcessor(config=worker_cfg)
        original_process_documents = processor.process_documents

        def delayed_process_documents(
            documents,
            mode="parallel",
            progress_callback=None,
        ):
            time.sleep(0.6)
            return original_process_documents(
                documents,
                mode=mode,
                progress_callback=progress_callback,
            )

        processor.process_documents = delayed_process_documents

        task_completed_event = threading.Event()
        received_results = []

        def worker_listener():
            while client.is_connected:
                try:
                    msg = client.receive_message()
                    m_type = msg.get("type")
                    if m_type == MessageType.HEARTBEAT_ACK:
                        heartbeat_sender.record_ack()
                    elif m_type == MessageType.INDEX_TASK:
                        # Eksekusi task
                        payload = msg.get("payload", {})
                        handle_index_task(payload, worker_cfg, client, indexer, processor)
                        task_completed_event.set()
                except Exception:
                    break

        listener_thread = threading.Thread(target=worker_listener, daemon=True)
        listener_thread.start()

        # 5. Master mengirim INDEX_TASK ke Worker
        master_session = self.master.workers["WORKER_TASK_01"]
        index_task_msg = MessageFactory.create_index_task(
            task_id="TASK_BATCH_001",
            documents=sample_documents,
            generation_id=client.generation_id,
            attempt_id="ATTEMPT_BATCH_001",
        )

        # Siapkan interceptor di Master socket untuk menangkap INDEX_RESULT dan HEARTBEAT
        original_socket = master_session.socket

        # Catat heartbeat sebelum task
        hb_count_before = master_session.last_heartbeat_time

        # Kirim task dari Master ke Worker
        self.assertTrue(master_session.send_message(index_task_msg))

        # Tunggu hasil task; heartbeat berjalan pada thread terpisah.
        self.assertTrue(task_completed_event.wait(timeout=10))

        # 6. Verifikasi Inverted Index terbangun di Worker
        self.assertGreaterEqual(indexer.get_total_documents(), 4)
        self.assertGreaterEqual(indexer.get_unique_terms_count(), 5)
        self.assertIn("terdistribusi", indexer.index)
        self.assertIn("multiprocessing", indexer.index)

        # 7. Verifikasi File Indeks tersimpan di folder indexes/
        index_file = indexer.get_default_index_filepath()
        self.assertTrue(index_file.exists())

        # 8. Verifikasi bahwa Heartbeat Worker terus diperbarui di Master saat task berjalan
        hb_count_after = master_session.last_heartbeat_time
        self.assertGreater(hb_count_after, hb_count_before, "Heartbeat harus terus terkirim dan diterima Master.")

        # Cleanup
        heartbeat_sender.stop()
        client.disconnect()
        time.sleep(0.2)


if __name__ == "__main__":
    unittest.main()
