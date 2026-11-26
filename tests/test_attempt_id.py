"""Tests for assignment-scoped attempt IDs and stale task-message rejection."""

import queue
import socket
import threading
from pathlib import Path
from unittest.mock import Mock

import pytest

from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager
from shared.constants import (
    ATTEMPT_ID_CAPABILITY,
    GENERATION_ID_CAPABILITY,
    MessageType,
    TaskState,
)
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.network_client import NetworkClient
from worker.worker_registration import WorkerRegistration


WORKSPACE_ROOT = Path(__file__).resolve().parents[1]


def _available_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def _make_coordinator():
    config = MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=0)
    manager = WorkerManager(config)
    scheduler = TaskScheduler(config)
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    return manager, scheduler, coordinator


@pytest.mark.parametrize(
    ("replacement_worker", "replacement_generation"),
    [
        ("WORKER_NEW", "generation-new"),
        ("WORKER_SAME", "generation-new"),
    ],
)
def test_stale_attempt_messages_do_not_change_reassigned_task(
    replacement_worker,
    replacement_generation,
):
    manager, scheduler, coordinator = _make_coordinator()
    task = scheduler.create_task(
        [{"doc_id": "ATTEMPT_DOC", "filename": "ATTEMPT_DOC.txt", "content": "x"}]
    )
    original_worker = "WORKER_SAME"
    original_generation = "generation-old"
    assert scheduler.assign_task(
        task.task_id,
        original_worker,
        original_generation,
    )
    old_attempt_id = task.attempt_id
    assert old_attempt_id
    assert scheduler.mark_task_failed(
        task.task_id,
        "disconnect",
        worker_id=original_worker,
        generation_id=original_generation,
        attempt_id=old_attempt_id,
    )

    assert scheduler.get_next_pending_task() is task
    assert scheduler.assign_task(
        task.task_id,
        replacement_worker,
        replacement_generation,
    )
    active_attempt_id = task.attempt_id
    assert active_attempt_id
    assert active_attempt_id != old_attempt_id
    assert scheduler.mark_task_running(
        task.task_id,
        replacement_worker,
        replacement_generation,
        active_attempt_id,
    )

    stale_payload = {
        "task_id": task.task_id,
        "attempt_id": old_attempt_id,
        "generation_id": original_generation,
        "docs_count": task.docs_count,
        "status": "COMPLETED",
        "error": "late task error",
    }
    assert not coordinator._handle_task_progress(
        original_worker,
        stale_payload,
        original_generation,
    )
    assert not coordinator._handle_task_error(
        original_worker,
        stale_payload,
        original_generation,
    )
    assert not coordinator._handle_task_result(
        original_worker,
        stale_payload,
        original_generation,
    )

    assert task.status == TaskState.RUNNING
    assert task.assigned_worker == replacement_worker
    assert task.assigned_generation_id == replacement_generation
    assert task.attempt_id == active_attempt_id
    assert task.retry_count == 1
    assert scheduler.get_completed_doc_ids() == set()


def test_attempt_id_is_unique_and_changes_on_each_retry():
    scheduler = TaskScheduler()
    task = scheduler.create_task(
        [{"doc_id": "UNIQUE_DOC", "filename": "UNIQUE_DOC.txt", "content": "x"}]
    )
    other_task = scheduler.create_task(
        [{"doc_id": "OTHER_DOC", "filename": "OTHER_DOC.txt", "content": "y"}]
    )

    assert scheduler.assign_task(task.task_id, "WORKER_A", "generation-a")
    first_attempt = task.attempt_id
    assert first_attempt
    assert scheduler.assign_task(other_task.task_id, "WORKER_B", "generation-b")
    assert other_task.attempt_id
    assert other_task.attempt_id != first_attempt

    assert scheduler.mark_task_failed(
        task.task_id,
        "retry",
        worker_id="WORKER_A",
        generation_id="generation-a",
        attempt_id=first_attempt,
    )
    assert task.attempt_id is None
    assert scheduler.get_next_pending_task() is task
    assert scheduler.assign_task(task.task_id, "WORKER_A", "generation-a")
    assert task.attempt_id
    assert task.attempt_id != first_attempt
    assert task.retry_count == 1


def test_active_attempt_messages_are_accepted():
    _, scheduler, coordinator = _make_coordinator()
    task = scheduler.create_task(
        [{"doc_id": "ACTIVE_DOC", "filename": "ACTIVE_DOC.txt", "content": "x"}]
    )
    worker_id = "WORKER_ACTIVE"
    generation_id = "generation-active"
    assert scheduler.assign_task(task.task_id, worker_id, generation_id)
    attempt_id = task.attempt_id
    payload = {
        "task_id": task.task_id,
        "attempt_id": attempt_id,
        "generation_id": generation_id,
        "docs_count": 1,
        "processed_documents": 0,
        "total_documents": 1,
        "progress_percentage": 0.0,
        "status": "COMPLETED",
        "duration_sec": 0.1,
    }

    assert coordinator._handle_task_progress(worker_id, payload, generation_id)
    assert task.status == TaskState.RUNNING
    assert coordinator._handle_task_result(worker_id, payload, generation_id)
    assert task.status == TaskState.COMPLETED
    assert scheduler.get_completed_doc_ids() == {"ACTIVE_DOC"}


def test_tcp_stale_result_does_not_remove_active_reassignment():
    worker_id = "ATTEMPT_TCP_WORKER"
    port = _available_port()
    config = MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=port)
    manager = WorkerManager(config)
    manager.start_server()
    scheduler = TaskScheduler(config)
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    worker_config = WorkerConfig(
        WORKER_ID=worker_id,
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=port,
    )
    client = NetworkClient(worker_config)
    stale_callback_entered = threading.Event()
    release_stale_callback = threading.Event()
    stale_callback_returning = threading.Event()
    active_task_removed = threading.Event()
    result_callbacks = queue.Queue()

    try:
        assert client.connect()
        assert WorkerRegistration(worker_config, client).register()
        session = manager.workers[worker_id]
        task = scheduler.create_task(
            [{"doc_id": "TCP_DOC", "filename": "TCP_DOC.txt", "content": "tcp"}]
        )
        assert scheduler.assign_task(task.task_id, worker_id, client.generation_id)
        old_attempt_id = task.attempt_id
        assert scheduler.mark_task_failed(
            task.task_id,
            "retry",
            worker_id=worker_id,
            generation_id=client.generation_id,
            attempt_id=old_attempt_id,
        )
        assert scheduler.get_next_pending_task() is task
        assert scheduler.assign_task(task.task_id, worker_id, client.generation_id)
        active_attempt_id = task.attempt_id
        assert active_attempt_id != old_attempt_id
        assert scheduler.mark_task_running(
            task.task_id,
            worker_id,
            client.generation_id,
            active_attempt_id,
        )
        session.add_active_task(task.task_id, active_attempt_id)

        original_callback = manager.on_task_result_callback

        def observe_result(message_worker_id, payload, generation_id):
            accepted = original_callback(message_worker_id, payload, generation_id)
            result_callbacks.put((payload.get("attempt_id"), accepted))
            if payload.get("attempt_id") == old_attempt_id:
                stale_callback_entered.set()
                assert release_stale_callback.wait(timeout=5.0)
                stale_callback_returning.set()
            return accepted

        manager.on_task_result_callback = observe_result
        original_remove = session.remove_active_task

        def observe_remove(task_id, attempt_id=None):
            original_remove(task_id, attempt_id)
            if task_id == task.task_id:
                active_task_removed.set()

        session.remove_active_task = observe_remove

        assert client.send_message(
            MessageFactory.create_index_result(
                worker_id=worker_id,
                task_id=task.task_id,
                docs_count=1,
                unique_terms=1,
                duration_sec=0.01,
                generation_id=client.generation_id,
                attempt_id=old_attempt_id,
            )
        )
        assert stale_callback_entered.wait(timeout=5.0)
        assert result_callbacks.get(timeout=1.0) == (old_attempt_id, False)
        assert task.status == TaskState.RUNNING
        assert task.attempt_id == active_attempt_id
        assert task.task_id in session.active_tasks
        release_stale_callback.set()
        assert stale_callback_returning.wait(timeout=5.0)

        assert client.send_message(
            MessageFactory.create_index_result(
                worker_id=worker_id,
                task_id=task.task_id,
                docs_count=1,
                unique_terms=1,
                duration_sec=0.01,
                generation_id=client.generation_id,
                attempt_id=active_attempt_id,
            )
        )
        assert result_callbacks.get(timeout=5.0) == (active_attempt_id, True)
        assert active_task_removed.wait(timeout=5.0)
        assert task.status == TaskState.COMPLETED
        assert task.task_id not in session.active_tasks
    finally:
        release_stale_callback.set()
        client.disconnect()
        manager.stop_server()


def test_attempt_runtime_modules_match_deployment_packages():
    source_and_packages = {
        "master/config.py": [
            "deployment/master_package/master/config.py",
        ],
        "master/cli.py": [
            "deployment/master_package/master/cli.py",
        ],
        "master/task_scheduler.py": [
            "deployment/master_package/master/task_scheduler.py",
        ],
        "master/index_coordinator.py": [
            "deployment/master_package/master/index_coordinator.py",
        ],
        "master/worker_manager.py": [
            "deployment/master_package/master/worker_manager.py",
        ],
        "worker/main.py": [
            "deployment/worker_package/worker/main.py",
        ],
        "worker/parallel_processor.py": [
            "deployment/worker_package/worker/parallel_processor.py",
        ],
        "worker/worker_registration.py": [
            "deployment/worker_package/worker/worker_registration.py",
        ],
        "shared/constants.py": [
            "deployment/master_package/shared/constants.py",
            "deployment/worker_package/shared/constants.py",
        ],
        "shared/message.py": [
            "deployment/master_package/shared/message.py",
            "deployment/worker_package/shared/message.py",
        ],
    }
    for source, copies in source_and_packages.items():
        source_text = (WORKSPACE_ROOT / source).read_text(encoding="utf-8")
        for copy in copies:
            assert (WORKSPACE_ROOT / copy).read_text(encoding="utf-8") == source_text


def test_master_rejects_worker_without_attempt_capability():
    port = _available_port()
    manager = WorkerManager(
        MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=port)
    )
    manager.start_server()
    worker_config = WorkerConfig(
        WORKER_ID="LEGACY_ATTEMPT_WORKER",
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=port,
    )
    client = NetworkClient(worker_config)
    try:
        assert client.connect()
        assert client.send_message(
            MessageFactory.create_register(
                worker_id=worker_config.WORKER_ID,
                specs={
                    "protocol_capabilities": [GENERATION_ID_CAPABILITY],
                },
            )
        )
        response = client.receive_message()
        assert response["type"] == MessageType.ERROR
        assert response["payload"]["code"] == "ATTEMPT_ID_REQUIRED"
        assert worker_config.WORKER_ID not in manager.get_all_workers()
    finally:
        client.disconnect()
        manager.stop_server()


def test_worker_rejects_master_without_attempt_capability():
    network_client = Mock()
    network_client.send_message.return_value = True
    network_client.receive_message.return_value = MessageFactory.create_register_ack(
        status="OK",
        generation_id="generation",
        capabilities=[GENERATION_ID_CAPABILITY],
    )
    config = WorkerConfig(
        WORKER_ID="NEW_WORKER",
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=5000,
    )
    assert not WorkerRegistration(config, network_client).register()
    network_client.set_generation_id.assert_not_called()


def test_v73_worker_without_progress_timeout_capability_is_rejected():
    port = _available_port()
    manager = WorkerManager(
        MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=port)
    )
    manager.start_server()
    worker_config = WorkerConfig(
        WORKER_ID="LEGACY_PROGRESS_WORKER",
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=port,
    )
    client = NetworkClient(worker_config)
    try:
        assert client.connect()
        assert client.send_message(
            MessageFactory.create_register(
                worker_id=worker_config.WORKER_ID,
                specs={
                    "protocol_capabilities": [
                        GENERATION_ID_CAPABILITY,
                        ATTEMPT_ID_CAPABILITY,
                    ],
                },
            )
        )
        response = client.receive_message()
        assert response["type"] == MessageType.ERROR
        assert response["payload"]["code"] == "TASK_PROGRESS_REQUIRED"
        assert worker_config.WORKER_ID not in manager.get_all_workers()
    finally:
        client.disconnect()
        manager.stop_server()


def test_worker_rejects_master_without_progress_timeout_capability():
    network_client = Mock()
    network_client.send_message.return_value = True
    network_client.receive_message.return_value = MessageFactory.create_register_ack(
        status="OK",
        generation_id="generation",
        capabilities=[
            GENERATION_ID_CAPABILITY,
            ATTEMPT_ID_CAPABILITY,
        ],
    )
    config = WorkerConfig(
        WORKER_ID="NEW_WORKER",
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=5000,
    )

    assert not WorkerRegistration(config, network_client).register()
    network_client.set_generation_id.assert_not_called()
