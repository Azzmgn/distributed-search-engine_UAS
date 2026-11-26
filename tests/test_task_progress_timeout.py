"""Deterministic task-progress and timeout tests."""

import queue
import threading
from unittest.mock import Mock

from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager
from shared.constants import MessageType, TaskState, WorkerStatus
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.document_processor import DocumentProcessor
from worker.heartbeat import HeartbeatSender
from worker.indexer import LocalIndexer
from worker.main import handle_index_task
from worker.network_client import NetworkClient
from worker.parallel_processor import ProcessingCancelledError
from worker.worker_registration import WorkerRegistration


class FakeClock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class RecordingClient:
    def __init__(self, generation_id):
        self.generation_id = generation_id
        self.messages = []

    def send_message(self, message):
        self.messages.append(message)
        return True


def _make_config(timeout=10.0, port=0):
    return MasterConfig(
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=port,
        TASK_TIMEOUT=timeout,
    )


def _make_scheduler(clock):
    scheduler = TaskScheduler(_make_config(), clock=clock)
    task = scheduler.create_task(
        [
            {"doc_id": f"DOC_{number}", "filename": f"{number}.txt", "content": "text"}
            for number in range(1, 4)
        ]
    )
    return scheduler, task


def _progress(scheduler, task, worker, generation, attempt, processed):
    return scheduler.record_task_progress(
        task.task_id,
        worker,
        generation,
        attempt,
        processed,
        task.docs_count,
        100.0 * processed / task.docs_count,
    )


def test_assigned_task_times_out_before_start():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    attempt_id = task.attempt_id

    clock.advance(10)
    expired = scheduler.expire_timed_out_tasks(10)

    assert expired == [
        {
            "task_id": task.task_id,
            "worker_id": "WORKER",
            "generation_id": "generation",
            "attempt_id": attempt_id,
            "reason": "assignment start timeout",
        }
    ]
    assert task.status == TaskState.PENDING
    assert task.retry_count == 1
    assert task.attempt_id is None


def test_running_task_without_progress_times_out():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    assert _progress(
        scheduler,
        task,
        "WORKER",
        "generation",
        task.attempt_id,
        0,
    )
    clock.advance(10)

    expired = scheduler.expire_timed_out_tasks(10)

    assert len(expired) == 1
    assert expired[0]["reason"] == "task progress timeout"
    assert task.status == TaskState.PENDING
    assert task.retry_count == 1


def test_valid_progress_refreshes_timeout_and_stale_progress_does_not():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    manager = Mock()
    coordinator = IndexCoordinator(
        scheduler.config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    assert scheduler.assign_task(task.task_id, "WORKER", "generation-old")
    old_attempt_id = task.attempt_id

    def report_progress(attempt_id, generation_id, processed_documents):
        return coordinator._handle_task_progress(
            "WORKER",
            {
                "task_id": task.task_id,
                "attempt_id": attempt_id,
                "generation_id": generation_id,
                "processed_documents": processed_documents,
                "total_documents": task.docs_count,
                "progress_percentage": (
                    100.0 * processed_documents / task.docs_count
                ),
            },
            generation_id,
        )

    assert report_progress(old_attempt_id, "generation-old", 0)
    clock.advance(4)
    assert report_progress(old_attempt_id, "generation-old", 0)
    assert task.last_progress_at == 0
    clock.advance(4)
    assert report_progress(old_attempt_id, "generation-old", 1)
    assert task.last_progress_at == 8
    assert task.processed_documents == 1

    clock.advance(9)
    assert scheduler.expire_timed_out_tasks(10) == []
    assert task.status == TaskState.RUNNING

    clock.advance(1)
    expired = scheduler.expire_timed_out_tasks(10)
    assert len(expired) == 1
    assert scheduler.assign_task(task.task_id, "WORKER", "generation-new")
    new_attempt_id = task.attempt_id
    assert new_attempt_id != old_attempt_id
    new_last_progress_at = task.last_progress_at
    assert not report_progress(old_attempt_id, "generation-old", 2)
    assert task.attempt_id == new_attempt_id
    assert task.last_progress_at == new_last_progress_at is None
    assert task.processed_documents == 0
    assert task.progress_percentage == 0.0


def test_repeated_progress_keeps_large_task_alive():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    attempt_id = task.attempt_id
    assert _progress(scheduler, task, "WORKER", "generation", attempt_id, 0)

    for completed_documents in range(1, task.docs_count + 1):
        clock.advance(9)
        assert _progress(
            scheduler,
            task,
            "WORKER",
            "generation",
            attempt_id,
            completed_documents,
        )
        assert scheduler.expire_timed_out_tasks(10) == []

    assert task.processed_documents == task.docs_count
    assert task.progress_percentage == 100.0


def test_timeout_creates_new_attempt_and_retry_limit_is_unchanged():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.get_next_pending_task() is task
    prior_attempts = set()

    for retry_number in range(1, 5):
        assert scheduler.assign_task(
            task.task_id,
            f"WORKER_{retry_number}",
            f"generation-{retry_number}",
        )
        assert task.attempt_id not in prior_attempts
        prior_attempts.add(task.attempt_id)
        clock.advance(10)
        expired = scheduler.expire_timed_out_tasks(10)
        assert len(expired) == 1
        assert task.retry_count == retry_number

        if retry_number < 4:
            assert task.status == TaskState.PENDING
            assert scheduler.get_next_pending_task() is task
        else:
            assert task.status == TaskState.FAILED

    assert task.retry_count == 4
    assert len(prior_attempts) == 4


def test_timeout_and_result_race_has_one_winner():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    attempt_id = task.attempt_id
    assert _progress(scheduler, task, "WORKER", "generation", attempt_id, 0)
    clock.advance(10)
    barrier = threading.Barrier(3)
    results = {}

    def complete():
        barrier.wait()
        results["completed"] = scheduler.mark_task_completed(
            task.task_id,
            "WORKER",
            generation_id="generation",
            attempt_id=attempt_id,
        )

    def timeout():
        barrier.wait()
        results["expired"] = scheduler.expire_timed_out_tasks(10)

    threads = [threading.Thread(target=complete), threading.Thread(target=timeout)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=3)
        assert not thread.is_alive()

    if task.status == TaskState.COMPLETED:
        assert results["completed"] is True
        assert results["expired"] == []
        assert task.retry_count == 0
    else:
        assert task.status == TaskState.PENDING
        assert results["completed"] is False
        assert len(results["expired"]) == 1
        assert task.retry_count == 1


def test_timeout_and_task_error_race_increments_retry_once():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    attempt_id = task.attempt_id
    assert _progress(scheduler, task, "WORKER", "generation", attempt_id, 0)
    clock.advance(10)
    barrier = threading.Barrier(3)
    results = {}

    def fail():
        barrier.wait()
        results["failed"] = scheduler.mark_task_failed(
            task.task_id,
            "worker error",
            worker_id="WORKER",
            generation_id="generation",
            attempt_id=attempt_id,
        )

    def timeout():
        barrier.wait()
        results["expired"] = scheduler.expire_timed_out_tasks(10)

    threads = [threading.Thread(target=fail), threading.Thread(target=timeout)]
    for thread in threads:
        thread.start()
    barrier.wait()
    for thread in threads:
        thread.join(timeout=3)
        assert not thread.is_alive()

    assert task.status == TaskState.PENDING
    assert task.retry_count == 1
    assert (results["failed"] is True) != (len(results["expired"]) == 1)


def test_completed_task_is_never_expired_again():
    clock = FakeClock()
    scheduler, task = _make_scheduler(clock)
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    attempt_id = task.attempt_id
    assert scheduler.mark_task_completed(
        task.task_id,
        "WORKER",
        generation_id="generation",
        attempt_id=attempt_id,
    )
    clock.advance(100)

    assert scheduler.expire_timed_out_tasks(10) == []
    assert task.status == TaskState.COMPLETED
    assert task.retry_count == 0


def test_result_from_timed_out_attempt_is_rejected_after_reassignment():
    clock = FakeClock()
    config = _make_config(timeout=5)
    manager = Mock()
    manager.cancel_task = Mock()
    scheduler = TaskScheduler(config, clock=clock)
    task = scheduler.create_task(
        [{"doc_id": "STALE_TIMEOUT_DOC", "filename": "stale.txt", "content": "x"}]
    )
    old_worker = "WORKER_OLD"
    old_generation = "generation-old"
    assert scheduler.assign_task(task.task_id, old_worker, old_generation)
    old_attempt_id = task.attempt_id
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    clock.advance(5)
    coordinator._process_task_timeouts()
    assert task.status == TaskState.PENDING

    assert scheduler.get_next_pending_task() is task
    assert scheduler.assign_task(task.task_id, "WORKER_NEW", "generation-new")
    new_attempt_id = task.attempt_id
    stale_result = {
        "task_id": task.task_id,
        "attempt_id": old_attempt_id,
        "generation_id": old_generation,
        "docs_count": task.docs_count,
        "status": "COMPLETED",
    }

    assert not coordinator._handle_task_result(
        old_worker,
        stale_result,
        old_generation,
    )
    assert task.status == TaskState.ASSIGNED
    assert task.assigned_worker == "WORKER_NEW"
    assert task.attempt_id == new_attempt_id
    assert task.retry_count == 1
    assert scheduler.get_completed_doc_ids() == set()


def test_watchdog_times_out_task_while_worker_remains_online():
    clock = FakeClock()
    config = _make_config(timeout=5)
    manager = Mock()
    manager.cancel_task = Mock()
    manager.get_all_workers.return_value = {
        "WORKER": {"status": WorkerStatus.ONLINE}
    }
    scheduler = TaskScheduler(config, clock=clock)
    task = scheduler.create_task(
        [{"doc_id": "ONLINE_DOC", "filename": "online.txt", "content": "x"}]
    )
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    attempt_id = task.attempt_id
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    clock.advance(5)
    coordinator._process_task_timeouts()

    assert manager.get_all_workers.return_value["WORKER"]["status"] == WorkerStatus.ONLINE
    assert task.status == TaskState.PENDING
    manager.cancel_task.assert_called_once_with(
        worker_id="WORKER",
        task_id=task.task_id,
        attempt_id=attempt_id,
        generation_id="generation",
    )


def test_watchdog_loop_runs_until_signalled():
    clock = FakeClock()
    config = _make_config(timeout=1)
    manager = Mock()
    timeout_detected = threading.Event()
    manager.cancel_task.side_effect = lambda **kwargs: timeout_detected.set()
    scheduler = TaskScheduler(config, clock=clock)
    task = scheduler.create_task(
        [{"doc_id": "WATCHDOG_DOC", "filename": "watchdog.txt", "content": "x"}]
    )
    assert scheduler.assign_task(task.task_id, "WORKER", "generation")
    clock.advance(1)
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    coordinator.is_indexing = True
    watchdog = threading.Thread(target=coordinator._task_watchdog_loop)
    watchdog.start()
    try:
        assert timeout_detected.wait(timeout=3)
        assert task.status == TaskState.PENDING
    finally:
        coordinator.is_indexing = False
        coordinator._watchdog_stop_event.set()
        watchdog.join(timeout=3)
    assert not watchdog.is_alive()


def test_master_sends_attempt_scoped_cancel_and_worker_stays_online():
    port = _available_port()
    config = _make_config(timeout=5, port=port)
    manager = WorkerManager(config)
    manager.start_server()
    clock = FakeClock()
    scheduler = TaskScheduler(config, clock=clock)
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    worker_config = WorkerConfig(
        WORKER_ID="TIMEOUT_TCP_WORKER",
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=port,
        HEARTBEAT_INTERVAL=0.05,
    )
    client = NetworkClient(worker_config)
    heartbeat_acks = queue.Queue()
    task_messages = queue.Queue()
    listener_stop = threading.Event()
    heartbeat = None
    listener = None
    try:
        assert client.connect()
        assert WorkerRegistration(worker_config, client).register()
        session = manager.workers[worker_config.WORKER_ID]

        class EmptyMetrics:
            @staticmethod
            def get_current_metrics():
                return {}

        heartbeat = HeartbeatSender(
            worker_config,
            client,
            resource_monitor=EmptyMetrics,
        )

        def listen_for_master_messages():
            while not listener_stop.is_set() and client.is_connected:
                try:
                    message = client.receive_message()
                except Exception:
                    return
                if message.get("type") == MessageType.HEARTBEAT_ACK:
                    heartbeat_acks.put(message)
                else:
                    task_messages.put(message)

        listener = threading.Thread(target=listen_for_master_messages, daemon=True)
        listener.start()
        heartbeat.start()
        assert heartbeat_acks.get(timeout=3)

        task = scheduler.create_task(
            [{"doc_id": "CANCEL_DOC", "filename": "cancel.txt", "content": "x"}]
        )
        assert scheduler.assign_task(task.task_id, worker_config.WORKER_ID, client.generation_id)
        attempt_id = task.attempt_id
        task_message = MessageFactory.create_index_task(
            task.task_id,
            task.documents,
            generation_id=client.generation_id,
            attempt_id=attempt_id,
        )
        assert manager.send_to_worker(
            worker_config.WORKER_ID,
            task_message,
            expected_generation_id=client.generation_id,
        )
        assert task_messages.get(timeout=3)["type"] == MessageType.INDEX_TASK
        heartbeat_acks.get(timeout=3)
        heartbeat_before_timeout = manager.get_all_workers()[
            worker_config.WORKER_ID
        ]["last_heartbeat_time"]

        clock.advance(config.TASK_TIMEOUT)
        coordinator._process_task_timeouts()
        cancel_message = task_messages.get(timeout=3)
        heartbeat_acks.get(timeout=3)

        assert cancel_message["type"] == MessageType.TASK_CANCEL
        assert cancel_message["payload"]["task_id"] == task.task_id
        assert cancel_message["payload"]["attempt_id"] == attempt_id
        assert cancel_message["payload"]["generation_id"] == client.generation_id
        assert task.status == TaskState.PENDING
        assert task.retry_count == 1
        worker_snapshot = manager.get_all_workers()[worker_config.WORKER_ID]
        assert worker_snapshot["status"] == WorkerStatus.ONLINE
        assert worker_snapshot["last_heartbeat_time"] > heartbeat_before_timeout
        assert worker_snapshot["active_tasks"] == []
    finally:
        coordinator.stop_session()
        if heartbeat:
            heartbeat.stop()
        listener_stop.set()
        client.disconnect()
        if listener:
            listener.join(timeout=3)
        manager.stop_server()


class _ProgressingProcessor:
    def process_documents(self, documents, mode="parallel", progress_callback=None):
        processor = DocumentProcessor()
        results = []
        for count, document in enumerate(documents, start=1):
            results.append(
                processor.process_document(
                    document["doc_id"],
                    document["content"],
                    document["filename"],
                )
            )
            assert progress_callback(count, len(documents))
        return results, 0.01


def test_worker_reports_document_progress_before_result(tmp_path):
    config = WorkerConfig(
        WORKER_ID="PROGRESS_WORKER",
        MASTER_HOST="127.0.0.1",
        LOCAL_DATASET_PATH=str(tmp_path / "documents"),
        LOCAL_INDEX_PATH=str(tmp_path / "indexes"),
        MAX_PROCESSES=1,
    )
    client = RecordingClient("generation-progress")
    indexer = LocalIndexer(config)
    documents = [
        {"doc_id": f"PROGRESS_{number}", "filename": f"{number}.txt", "content": "search text"}
        for number in range(1, 4)
    ]
    handle_index_task(
        {
            "task_id": "TASK_PROGRESS",
            "attempt_id": "attempt-progress",
            "generation_id": client.generation_id,
            "documents": documents,
        },
        config,
        client,
        indexer,
        _ProgressingProcessor(),
    )

    progress = [
        message["payload"]
        for message in client.messages
        if message["type"] == MessageType.INDEX_PROGRESS
    ]
    assert [item["processed_documents"] for item in progress] == [0, 1, 2, 3]
    assert all(item["total_documents"] == 3 for item in progress)
    assert all(item["worker_id"] == config.WORKER_ID for item in progress)
    assert all(item["attempt_id"] == "attempt-progress" for item in progress)
    assert all(item["generation_id"] == client.generation_id for item in progress)
    assert progress[-1]["progress_percentage"] == 100.0
    assert client.messages[-1]["type"] == MessageType.INDEX_RESULT


def test_worker_does_not_report_progress_after_attempt_cancellation(tmp_path):
    config = WorkerConfig(
        WORKER_ID="CANCEL_WORKER",
        MASTER_HOST="127.0.0.1",
        LOCAL_DATASET_PATH=str(tmp_path / "documents"),
        LOCAL_INDEX_PATH=str(tmp_path / "indexes"),
    )
    client = RecordingClient("generation-cancel")
    indexer = LocalIndexer(config)
    cancel_event = threading.Event()

    class CancellingProcessor:
        def process_documents(self, documents, mode="parallel", progress_callback=None):
            assert progress_callback(1, len(documents))
            cancel_event.set()
            assert not progress_callback(2, len(documents))
            raise ProcessingCancelledError("cancelled")

    handle_index_task(
        {
            "task_id": "TASK_CANCEL",
            "attempt_id": "attempt-cancel",
            "generation_id": client.generation_id,
            "documents": [
                {"doc_id": "CANCEL_1", "filename": "1.txt", "content": "one"},
                {"doc_id": "CANCEL_2", "filename": "2.txt", "content": "two"},
            ],
        },
        config,
        client,
        indexer,
        CancellingProcessor(),
        cancel_event,
    )

    progress = [
        message
        for message in client.messages
        if message["type"] == MessageType.INDEX_PROGRESS
    ]
    assert len(progress) == 2
    assert not any(
        message["type"] in (MessageType.INDEX_RESULT, MessageType.TASK_ERROR)
        for message in client.messages
    )
    assert indexer.get_total_documents() == 0


def _available_port():
    import socket

    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]
