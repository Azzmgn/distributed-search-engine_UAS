"""End-to-end test for dynamic indexing across two local TCP workers."""

import socket
import tempfile
import threading
import time
import unittest
from pathlib import Path

from benchmarks.runner import BenchmarkRunner
from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.search_coordinator import SearchCoordinator
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager
from shared.constants import MessageType
from worker.config import WorkerConfig
from worker.heartbeat import HeartbeatSender
from worker.indexer import LocalIndexer
from worker.main import handle_index_task, handle_search_task
from worker.network_client import NetworkClient
from worker.parallel_processor import ParallelProcessor
from worker.search_engine import LocalSearchEngine
from worker.worker_registration import WorkerRegistration


class TestDynamicIndexingIntegration(unittest.TestCase):
    def test_two_workers_index_twenty_documents_without_loss_or_duplicates(self):
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]

        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            dataset = root / "documents"
            dataset.mkdir()
            expected_doc_ids = {f"DOC{i:03d}" for i in range(1, 21)}
            for i, doc_id in enumerate(sorted(expected_doc_ids), start=1):
                (dataset / f"{doc_id}.txt").write_text(
                    f"Dokumen distributed search nomor {i} dengan token unik {doc_id}.",
                    encoding="utf-8",
                )

            master_config = MasterConfig(
                MASTER_HOST="127.0.0.1",
                MASTER_PORT=port,
                HEARTBEAT_TIMEOUT=3.0,
                HEARTBEAT_INTERVAL=0.2,
            )
            manager = WorkerManager(master_config)
            manager.start_server()
            scheduler = TaskScheduler(master_config)
            coordinator = IndexCoordinator(
                master_config,
                manager,
                scheduler,
                DynamicLoadBalancer(),
            )

            clients = []
            heartbeats = []
            worker_indexers = {}
            try:
                for worker_id in ("LOCAL_A", "LOCAL_B"):
                    worker_root = root / worker_id
                    config = WorkerConfig(
                        WORKER_ID=worker_id,
                        MASTER_HOST="127.0.0.1",
                        MASTER_PORT=port,
                        HEARTBEAT_INTERVAL=0.2,
                        MAX_PROCESSES=1,
                        LOCAL_DATASET_PATH=str(worker_root / "documents"),
                        LOCAL_INDEX_PATH=str(worker_root / "indexes"),
                    )
                    client = NetworkClient(config)
                    self.assertTrue(client.connect())
                    self.assertTrue(WorkerRegistration(config, client).register())
                    clients.append(client)

                    indexer = LocalIndexer(config)
                    worker_indexers[worker_id] = indexer
                    processor = ParallelProcessor(config)
                    search_engine = LocalSearchEngine(indexer)
                    original_search = search_engine.search_with_stats

                    def delayed_search(query, top_k=None, search=original_search):
                        time.sleep(0.35)
                        return search(query, top_k=top_k)

                    search_engine.search_with_stats = delayed_search
                    heartbeat = HeartbeatSender(config, client)
                    heartbeats.append(heartbeat)
                    heartbeat.start()

                    def listen(
                        current_client=client,
                        current_config=config,
                        current_indexer=indexer,
                        current_processor=processor,
                        current_search_engine=search_engine,
                        current_heartbeat=heartbeat,
                    ):
                        while current_client.is_connected:
                            try:
                                message = current_client.receive_message()
                            except Exception:
                                return
                            if message.get("type") == MessageType.HEARTBEAT_ACK:
                                current_heartbeat.record_ack()
                            elif message.get("type") == MessageType.INDEX_TASK:
                                threading.Thread(
                                    target=handle_index_task,
                                    args=(
                                        message.get("payload", {}),
                                        current_config,
                                        current_client,
                                        current_indexer,
                                        current_processor,
                                    ),
                                    daemon=True,
                                ).start()
                            elif message.get("type") == MessageType.SEARCH_TASK:
                                threading.Thread(
                                    target=handle_search_task,
                                    args=(
                                        message.get("payload", {}),
                                        current_config,
                                        current_client,
                                        current_search_engine,
                                    ),
                                    daemon=True,
                                ).start()

                    threading.Thread(target=listen, daemon=True).start()

                self.assertTrue(
                    coordinator.start_indexing_session(str(dataset), batch_size=2)
                )
                deadline = time.time() + 40
                while time.time() < deadline:
                    stats = scheduler.get_task_statistics()
                    if (
                        stats["completed_tasks"] + stats["failed_tasks"]
                        == stats["total_tasks"]
                    ):
                        break
                    time.sleep(0.05)

                stats = scheduler.get_task_statistics()
                self.assertEqual(stats["total_docs"], 20)
                self.assertEqual(stats["processed_docs"], 20)
                self.assertEqual(stats["failed_tasks"], 0)
                self.assertEqual(scheduler.get_completed_doc_ids(), expected_doc_ids)

                worker_distribution = scheduler.get_worker_task_summary()
                self.assertEqual(set(worker_distribution), {"LOCAL_A", "LOCAL_B"})
                all_worker_doc_ids = [
                    doc_id
                    for indexer in worker_indexers.values()
                    for doc_id in indexer.doc_metadata
                ]
                self.assertEqual(len(all_worker_doc_ids), 20)
                self.assertEqual(set(all_worker_doc_ids), expected_doc_ids)

                search_coordinator = SearchCoordinator(manager, timeout_sec=5.0)
                heartbeat_before_search = {
                    worker_id: manager.get_all_workers()[worker_id]["last_heartbeat_time"]
                    for worker_id in ("LOCAL_A", "LOCAL_B")
                }
                search_result = search_coordinator.execute_search(
                    "distributed search",
                    top_k=10,
                )
                self.assertEqual(search_result["workers_responded"], 2)
                self.assertEqual(search_result["total_matches"], 20)
                self.assertEqual(len(search_result["results"]), 10)
                result_ids = {result["doc_id"] for result in search_result["results"]}
                self.assertEqual(len(result_ids), 10)
                self.assertTrue(result_ids <= expected_doc_ids)
                heartbeat_after_search = manager.get_all_workers()
                for worker_id in ("LOCAL_A", "LOCAL_B"):
                    self.assertGreater(
                        heartbeat_after_search[worker_id]["last_heartbeat_time"],
                        heartbeat_before_search[worker_id],
                    )

                benchmark = BenchmarkRunner(
                    worker_manager=manager,
                    index_coordinator=coordinator,
                    search_coordinator=search_coordinator,
                    indexing_timeout_sec=30.0,
                )
                benchmark_rows = benchmark.run_distributed_phase_benchmarks(
                    dataset_path=str(dataset),
                    documents_count=20,
                    queries=["distributed search"],
                    worker_ids={"LOCAL_A", "LOCAL_B"},
                    baseline_index_time=None,
                    baseline_search_time=None,
                    reference_matches=[expected_doc_ids],
                    requested_workers=2,
                )
                indexing_row, search_row = benchmark_rows
                self.assertEqual(indexing_row["status"], "COMPLETED")
                self.assertEqual(indexing_row["documents_processed"], 20)
                self.assertEqual(indexing_row["actual_workers"], 2)
                self.assertEqual(indexing_row["repetitions"], 5)
                self.assertEqual(indexing_row["warmup_runs"], 1)
                self.assertEqual(search_row["status"], "COMPLETED")
                self.assertEqual(search_row["search_workers_targeted"], 2)
                self.assertEqual(search_row["search_workers_responded"], 2)
                self.assertEqual(search_row["query_results_match_sequential"], True)
            finally:
                coordinator.stop_session()
                for heartbeat in heartbeats:
                    heartbeat.stop()
                for client in clients:
                    client.disconnect()
                manager.stop_server()


if __name__ == "__main__":
    unittest.main()
