"""TCP integration tests for indexing retry and Worker redistribution."""

import logging
import socket
import tempfile
import threading
import time
from pathlib import Path

from master.config import MasterConfig
from master.fault_tolerance import FaultToleranceManager
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager
from shared.constants import MessageType, TaskState, WorkerStatus
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.heartbeat import HeartbeatSender
from worker.indexer import LocalIndexer
from worker.main import handle_index_task
from worker.network_client import NetworkClient
from worker.parallel_processor import ParallelProcessor
from worker.worker_registration import WorkerRegistration


WORKER_COUNT = 9
DOCUMENT_COUNT = 18
INDEXING_TIMEOUT_SEC = 30.0


class ProcessingGate:
    """Block selected documents until the test explicitly releases them."""

    def __init__(self):
        self._condition = threading.Condition()
        self._hold_all = True
        self._held_doc_ids = set()
        self._aborted_workers = set()

    def wait(self, worker_id, documents):
        doc_ids = {document.get("doc_id") for document in documents}
        with self._condition:
            self._condition.wait_for(
                lambda: worker_id in self._aborted_workers
                or (
                    not self._hold_all
                    and not doc_ids.intersection(self._held_doc_ids)
                )
            )
            return worker_id not in self._aborted_workers

    def hold_documents(self, doc_ids):
        with self._condition:
            self._held_doc_ids.update(doc_ids)

    def release_initial_tasks(self):
        with self._condition:
            self._hold_all = False
            self._condition.notify_all()

    def release_documents(self, doc_ids):
        with self._condition:
            self._held_doc_ids.difference_update(doc_ids)
            self._condition.notify_all()

    def abort_worker(self, worker_id):
        with self._condition:
            self._aborted_workers.add(worker_id)
            self._condition.notify_all()

    def abort_all(self, worker_ids):
        with self._condition:
            self._aborted_workers.update(worker_ids)
            self._condition.notify_all()


class GatedProcessor:
    """Use the real processor after the test-controlled gate is released."""

    def __init__(self, worker_id, gate, config):
        self.worker_id = worker_id
        self.gate = gate
        self.processor = ParallelProcessor(config)

    def process_documents(self, documents, mode="parallel", progress_callback=None):
        if not self.gate.wait(self.worker_id, documents):
            raise RuntimeError("Worker stopped by integration fault injection.")
        return self.processor.process_documents(
            documents,
            mode=mode,
            progress_callback=progress_callback,
        )


def _wait_until(predicate, timeout_sec, failure_message):
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if predicate():
            return
        threading.Event().wait(0.02)
    raise AssertionError(failure_message)


def _available_tcp_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _make_dataset(directory):
    directory.mkdir()
    expected_ids = set()
    for number in range(1, DOCUMENT_COUNT + 1):
        doc_id = f"FAULT_DOC_{number:03d}"
        expected_ids.add(doc_id)
        (directory / f"{doc_id}.txt").write_text(
            f"Distributed indexing integration document {number} {doc_id}.",
            encoding="utf-8",
        )
    return expected_ids


def _start_worker(worker_id, root, port, gate, worker_logs):
    config = WorkerConfig(
        WORKER_ID=worker_id,
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=port,
        HEARTBEAT_INTERVAL=0.25,
        RECONNECT_DELAY=1.0,
        MAX_PROCESSES=1,
        LOCAL_DATASET_PATH=str(root / "worker-documents"),
        LOCAL_INDEX_PATH=str(root / "worker-indexes"),
    )
    client = NetworkClient(config)
    assert client.connect(), f"{worker_id} gagal terhubung."

    indexer = LocalIndexer(config)
    assert WorkerRegistration(config, client, indexer=indexer).register()
    heartbeat = HeartbeatSender(config, client)
    processor = GatedProcessor(worker_id, gate, config)
    heartbeat.start()

    def listen():
        while client.is_connected:
            try:
                message = client.receive_message()
            except Exception as error:
                if client.is_connected:
                    worker_logs.append((worker_id, str(error)))
                return

            message_type = message.get("type")
            if message_type == MessageType.HEARTBEAT_ACK:
                heartbeat.record_ack()
            elif message_type == MessageType.INDEX_TASK:
                task_thread = threading.Thread(
                    target=handle_index_task,
                    args=(
                        message.get("payload", {}),
                        config,
                        client,
                        indexer,
                        processor,
                    ),
                    name=f"IndexTask-{worker_id}",
                    daemon=True,
                )
                task_thread.start()

    listener = threading.Thread(
        target=listen,
        name=f"WorkerListener-{worker_id}",
        daemon=True,
    )
    listener.start()
    return {
        "config": config,
        "client": client,
        "heartbeat": heartbeat,
        "indexer": indexer,
        "listener": listener,
    }


def test_nine_worker_tcp_retry_redistribution_and_late_result_rejection():
    """A disconnected RUNNING task is retried and completed by another TCP Worker."""
    worker_ids = [f"LOCAL_{number:02d}" for number in range(1, WORKER_COUNT + 1)]
    gate = ProcessingGate()
    workers = {}
    worker_logs = []
    stale_client = None
    manager = None
    coordinator = None
    fault_tolerance = None
    heartbeat_logger = logging.getLogger("HeartbeatSender")
    previous_logger_level = heartbeat_logger.level
    previous_handler_levels = [handler.level for handler in heartbeat_logger.handlers]
    heartbeat_logger.setLevel(logging.WARNING)
    for handler in heartbeat_logger.handlers:
        handler.setLevel(logging.WARNING)

    try:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            dataset = root / "temporary-dataset"
            expected_doc_ids = _make_dataset(dataset)
            port = _available_tcp_port()
            config = MasterConfig(
                MASTER_HOST="127.0.0.1",
                MASTER_PORT=port,
                HEARTBEAT_INTERVAL=0.25,
                HEARTBEAT_TIMEOUT=3.0,
            )
            manager = WorkerManager(config)
            manager.start_server()
            fault_tolerance = FaultToleranceManager(config, manager)
            fault_tolerance.start_heartbeat_monitor()
            scheduler = TaskScheduler(config)
            coordinator = IndexCoordinator(
                config,
                manager,
                scheduler,
                DynamicLoadBalancer(max_active_tasks_per_worker=1),
            )

            stale_result_received = threading.Event()
            original_result_callback = manager.on_task_result_callback

            def observe_result(worker_id, payload, generation_id):
                accepted = original_result_callback(worker_id, payload, generation_id)
                if payload.get("task_id") == "TASK_0001":
                    stale_result_received.set()
                return accepted

            manager.on_task_result_callback = observe_result

            for worker_id in worker_ids:
                workers[worker_id] = _start_worker(
                    worker_id,
                    root / worker_id,
                    port,
                    gate,
                    worker_logs,
                )
            _wait_until(
                lambda: all(
                    manager.get_all_workers().get(worker_id, {}).get("status")
                    == WorkerStatus.ONLINE
                    for worker_id in worker_ids
                ),
                timeout_sec=10.0,
                failure_message="Tidak semua sembilan Worker menjadi ONLINE.",
            )
            print(f"[STEP 1] Master aktif; {WORKER_COUNT} Worker TCP ONLINE.")

            assert coordinator.start_indexing_session(
                dataset_path=str(dataset),
                batch_size=2,
                worker_ids=set(worker_ids),
            )
            _wait_until(
                lambda: (
                    scheduler.get_task_statistics()["running_tasks"] == WORKER_COUNT
                    and scheduler.get_task_statistics()["pending_tasks"] == 0
                ),
                timeout_sec=10.0,
                failure_message="Sembilan task belum mencapai RUNNING pada sembilan Worker.",
            )
            assert scheduler.get_task_statistics()["total_tasks"] >= WORKER_COUNT
            target_task = scheduler.get_task("TASK_0001")
            assert target_task is not None
            assert target_task.status == TaskState.RUNNING
            victim_id = target_task.assigned_worker
            stale_attempt_id = target_task.attempt_id
            assert stale_attempt_id
            target_doc_ids = {
                document["doc_id"] for document in target_task.documents
            }
            assert victim_id in workers
            print(
                f"[STEP 2] {target_task.task_id} RUNNING; pemilik awal={victim_id}; "
                f"retry_count={target_task.retry_count}."
            )

            # Disconnect before aborting the gated processor so TASK_ERROR cannot
            # race with and replace the actual socket-disconnect path.
            workers[victim_id]["heartbeat"].stop()
            workers[victim_id]["client"].disconnect()
            gate.abort_worker(victim_id)
            _wait_until(
                lambda: (
                    manager.get_all_workers()[victim_id]["status"]
                    == WorkerStatus.OFFLINE
                    and scheduler.get_task("TASK_0001").status == TaskState.PENDING
                    and scheduler.get_task("TASK_0001").retry_count == 1
                ),
                timeout_sec=10.0,
                failure_message="Master tidak mendeteksi disconnect dan me-requeue task.",
            )
            print(
                f"[STEP 3] {victim_id} OFFLINE; TASK_0001 kembali PENDING; "
                f"retry_count={scheduler.get_task('TASK_0001').retry_count}."
            )

            # Keep the retried documents blocked while the other eight tasks finish.
            gate.hold_documents(target_doc_ids)
            gate.release_initial_tasks()
            _wait_until(
                lambda: (
                    scheduler.get_task("TASK_0001").status == TaskState.RUNNING
                    and scheduler.get_task("TASK_0001").assigned_worker != victim_id
                ),
                timeout_sec=INDEXING_TIMEOUT_SEC,
                failure_message="Task retry tidak diberikan kepada Worker lain.",
            )
            target_task = scheduler.get_task("TASK_0001")
            replacement_id = target_task.assigned_worker
            assert replacement_id != victim_id
            assert target_task.retry_count == 1
            print(
                f"[STEP 4] TASK_0001 di-assign ulang ke {replacement_id}; "
                f"status={target_task.status}; retry_count={target_task.retry_count}."
            )

            # Reconnect the original Worker ID solely to inject a delayed, valid
            # INDEX_RESULT over TCP. It must not complete the task owned by another ID.
            stale_client = NetworkClient(workers[victim_id]["config"])
            assert stale_client.connect()
            assert WorkerRegistration(
                workers[victim_id]["config"],
                stale_client,
            ).register()
            assert stale_client.send_message(
                MessageFactory.create_index_result(
                    worker_id=victim_id,
                    task_id="TASK_0001",
                    docs_count=len(target_doc_ids),
                    unique_terms=1,
                    duration_sec=0.01,
                    status="COMPLETED",
                    generation_id=stale_client.generation_id,
                    attempt_id=stale_attempt_id,
                )
            )
            assert stale_result_received.wait(timeout=10.0), (
                "Master tidak menerima pesan stale INDEX_RESULT dari TCP."
            )
            assert target_task.status == TaskState.RUNNING
            assert target_task.assigned_worker == replacement_id
            print(
                f"[STEP 5] INDEX_RESULT terlambat dari {victim_id} diterima melalui TCP "
                f"tetapi ditolak; task tetap RUNNING pada {replacement_id}."
            )
            stale_client.disconnect()
            stale_client = None

            gate.release_documents(target_doc_ids)
            _wait_until(
                lambda: (
                    scheduler.get_task_statistics()["completed_tasks"]
                    == scheduler.get_task_statistics()["total_tasks"]
                    and not coordinator.is_indexing
                ),
                timeout_sec=INDEXING_TIMEOUT_SEC,
                failure_message="Indexing tidak selesai untuk seluruh task.",
            )

            stats = scheduler.get_task_statistics()
            assert stats["total_docs"] == DOCUMENT_COUNT
            assert stats["processed_docs"] == DOCUMENT_COUNT
            assert stats["failed_tasks"] == 0
            assert stats["pending_tasks"] == 0
            assert stats["assigned_tasks"] == 0
            assert stats["running_tasks"] == 0
            assert scheduler.get_completed_doc_ids() == expected_doc_ids

            indexed_doc_ids = [
                doc_id
                for worker in workers.values()
                for doc_id in worker["indexer"].doc_metadata
            ]
            assert len(indexed_doc_ids) == DOCUMENT_COUNT
            assert len(set(indexed_doc_ids)) == DOCUMENT_COUNT
            assert set(indexed_doc_ids) == expected_doc_ids
            assert target_task.status == TaskState.COMPLETED
            assert target_task.assigned_worker == replacement_id
            assert worker_logs == []
            print(
                f"[STEP 6] Selesai: {stats['processed_docs']}/{stats['total_docs']} dokumen "
                f"terindeks tepat satu kali; semua task COMPLETED, tanpa PENDING/RUNNING."
            )
            print(
                f"[EVIDENCE] Task={target_task.task_id}; pemilik awal={victim_id}; "
                f"pengganti={replacement_id}; retry_count={target_task.retry_count}."
            )
    finally:
        if coordinator:
            coordinator.stop_session()
        if stale_client:
            stale_client.disconnect()
        gate.abort_all(worker_ids)
        for worker in workers.values():
            worker["heartbeat"].stop()
            worker["client"].disconnect()
        if fault_tolerance:
            fault_tolerance.stop_heartbeat_monitor()
        if manager:
            manager.stop_server()
        heartbeat_logger.setLevel(previous_logger_level)
        for handler, level in zip(
            heartbeat_logger.handlers,
            previous_handler_levels,
        ):
            handler.setLevel(level)


def test_retry_limit_fails_and_progress_does_not_report_completion():
    config = MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=0)
    manager = WorkerManager(config)
    scheduler = TaskScheduler(config)
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    coordinator.decompose_into_tasks(
        [
            {"doc_id": "SUCCESS_DOC", "filename": "SUCCESS_DOC.txt", "content": "success"},
            {"doc_id": "FAILED_DOC", "filename": "FAILED_DOC.txt", "content": "failure"},
        ],
        batch_size=1,
    )
    tasks = list(scheduler.tasks.values())
    success_task, failed_task = tasks
    assert scheduler.assign_task(success_task.task_id, "WORKER_OK")
    coordinator._handle_task_result(
        "WORKER_OK",
        {
            "task_id": success_task.task_id,
            "docs_count": 1,
            "status": "COMPLETED",
            "attempt_id": success_task.attempt_id,
        },
    )

    for attempt in range(1, 5):
        task = scheduler.get_next_pending_task()
        assert task is not None
        worker_id = f"WORKER_FAIL_{attempt}"
        assert scheduler.assign_task(task.task_id, worker_id)
        assert scheduler.mark_task_running(
            task.task_id,
            worker_id,
            attempt_id=task.attempt_id,
        )
        affected = scheduler.handle_worker_disconnect(worker_id)
        assert affected == [failed_task.task_id]
        assert failed_task.retry_count == attempt
        print(
            f"[RETRY TEST] Attempt {attempt}: retry_count={failed_task.retry_count}; "
            f"status={failed_task.status}."
        )

    stats = scheduler.get_task_statistics()
    assert failed_task.status == TaskState.FAILED
    assert failed_task.retry_count == 4
    assert stats["failed_tasks"] == 1
    assert stats["pending_tasks"] == 0
    assert stats["running_tasks"] == 0
    assert stats["processed_docs"] == 1
    assert coordinator.get_progress_percent() == 50.0
    assert coordinator.get_progress_percent() < 100.0
    print(
        f"[RETRY TEST] Task gagal permanen setelah 3 retry; "
        f"progress={coordinator.get_progress_percent()}% (bukan 100%)."
    )
