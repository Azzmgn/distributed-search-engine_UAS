"""Tests for generation-scoped Worker connections and task callbacks."""

import socket
import threading
from pathlib import Path
from unittest.mock import Mock

from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager
from shared.constants import MessageType, TaskState, WorkerStatus
from shared.message import MessageFactory
from worker.config import WorkerConfig
from worker.network_client import NetworkClient
from worker.worker_registration import WorkerRegistration


WORKSPACE_ROOT = Path(__file__).resolve().parents[1]


def _available_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as probe:
        probe.bind(("127.0.0.1", 0))
        return probe.getsockname()[1]


def test_reconnect_generation_fences_inflight_result_and_old_cleanup():
    worker_id = "GENERATION_RACE_WORKER"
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
    old_client = NetworkClient(
        WorkerConfig(
            WORKER_ID=worker_id,
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=port,
        )
    )
    new_client = None
    callback_entered = threading.Event()
    release_old_callback = threading.Event()
    old_callback_finished = threading.Event()
    current_callback_finished = threading.Event()

    try:
        assert old_client.connect()
        assert WorkerRegistration(
            old_client.config,
            old_client,
        ).register()
        old_generation = old_client.generation_id
        assert old_generation
        old_session = manager.workers[worker_id]
        assert old_session.generation_id == old_generation

        task = scheduler.create_task(
            [{"doc_id": "GEN_DOC", "filename": "GEN_DOC.txt", "content": "generation"}]
        )
        assert scheduler.assign_task(task.task_id, worker_id, old_generation)
        old_attempt_id = task.attempt_id
        assert old_attempt_id
        assert scheduler.mark_task_running(
            task.task_id,
            worker_id,
            old_generation,
            old_attempt_id,
        )

        original_callback = manager.on_task_result_callback

        def delayed_callback(message_worker_id, payload, generation_id):
            if generation_id == old_generation:
                callback_entered.set()
                assert release_old_callback.wait(timeout=10.0)
                accepted = original_callback(message_worker_id, payload, generation_id)
                old_callback_finished.set()
                return accepted
            else:
                accepted = original_callback(message_worker_id, payload, generation_id)
                current_callback_finished.set()
                return accepted

        manager.on_task_result_callback = delayed_callback
        assert old_client.send_message(
            MessageFactory.create_index_result(
                worker_id=worker_id,
                task_id=task.task_id,
                docs_count=1,
                unique_terms=1,
                duration_sec=0.01,
                generation_id=old_generation,
                attempt_id=old_attempt_id,
            )
        )
        assert callback_entered.wait(timeout=5.0)

        new_client = NetworkClient(old_client.config)
        assert new_client.connect()
        assert WorkerRegistration(
            old_client.config,
            new_client,
        ).register()
        new_generation = new_client.generation_id
        assert new_generation
        assert new_generation != old_generation
        assert manager.get_all_workers()[worker_id]["generation_id"] == new_generation

        # Replacing a session requeues only its generation's task.
        assert task.status == TaskState.PENDING
        assert task.retry_count == 1
        pending_task = scheduler.get_next_pending_task()
        assert pending_task is task
        assert scheduler.assign_task(task.task_id, worker_id, new_generation)
        new_attempt_id = task.attempt_id
        assert new_attempt_id
        assert new_attempt_id != old_attempt_id
        assert scheduler.mark_task_running(
            task.task_id,
            worker_id,
            new_generation,
            new_attempt_id,
        )

        assert not manager.mark_worker_offline(
            worker_id,
            expected_session=old_session,
        )
        assert manager.get_all_workers()[worker_id]["status"] == WorkerStatus.ONLINE

        # The old socket had already entered its callback before reconnect. Once
        # released, its verified old generation must not complete the new assignment.
        release_old_callback.set()
        assert old_callback_finished.wait(timeout=5.0)
        assert task.status == TaskState.RUNNING
        assert task.assigned_generation_id == new_generation

        assert new_client.send_message(
            MessageFactory.create_index_result(
                worker_id=worker_id,
                task_id=task.task_id,
                docs_count=1,
                unique_terms=1,
                duration_sec=0.01,
                generation_id=new_generation,
                attempt_id=new_attempt_id,
            )
        )
        assert current_callback_finished.wait(timeout=5.0)
        assert task.status == TaskState.COMPLETED
        assert task.assigned_generation_id == new_generation
    finally:
        release_old_callback.set()
        old_client.disconnect()
        if new_client:
            new_client.disconnect()
        manager.stop_server()


def test_legacy_worker_without_generation_capability_is_rejected():
    port = _available_port()
    manager = WorkerManager(
        MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=port)
    )
    manager.start_server()
    client = NetworkClient(
        WorkerConfig(
            WORKER_ID="LEGACY_WORKER",
            MASTER_HOST="127.0.0.1",
            MASTER_PORT=port,
        )
    )
    try:
        assert client.connect()
        assert client.send_message(
            MessageFactory.create_register(
                worker_id="LEGACY_WORKER",
                specs={"cpu_cores_logical": 1},
            )
        )
        response = client.receive_message()
        assert response["type"] == MessageType.ERROR
        assert response["payload"]["code"] == "GENERATION_ID_REQUIRED"
        assert "LEGACY_WORKER" not in manager.get_all_workers()
    finally:
        client.disconnect()
        manager.stop_server()


def test_worker_registration_rejects_master_without_generation_support():
    client = Mock()
    client.send_message.return_value = True
    client.receive_message.return_value = MessageFactory.create_register_ack(
        status="OK",
    )
    config = WorkerConfig(
        WORKER_ID="NEW_WORKER",
        MASTER_HOST="127.0.0.1",
        MASTER_PORT=5000,
    )

    assert not WorkerRegistration(config, client).register()
    client.set_generation_id.assert_not_called()


def test_stale_generation_cannot_advance_fail_or_complete_task():
    config = MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=0)
    manager = WorkerManager(config)
    scheduler = TaskScheduler(config)
    coordinator = IndexCoordinator(
        config,
        manager,
        scheduler,
        DynamicLoadBalancer(),
    )
    task = scheduler.create_task(
        [{"doc_id": "GEN_DOC", "filename": "GEN_DOC.txt", "content": "generation"}]
    )
    assert scheduler.assign_task(task.task_id, "WORKER", "generation-new")
    active_attempt_id = task.attempt_id

    stale_payload = {
        "task_id": task.task_id,
        "attempt_id": "attempt-old",
        "generation_id": "generation-old",
        "docs_count": 1,
        "processed_documents": 0,
        "total_documents": 1,
        "progress_percentage": 0.0,
        "status": "COMPLETED",
        "error": "late error",
    }
    coordinator._handle_task_progress(
        "WORKER",
        stale_payload,
        "generation-old",
    )
    coordinator._handle_task_error("WORKER", stale_payload, "generation-old")
    coordinator._handle_task_result("WORKER", stale_payload, "generation-old")

    assert task.status == TaskState.ASSIGNED
    assert task.assigned_generation_id == "generation-new"
    assert task.retry_count == 0

    active_progress = dict(
        stale_payload,
        attempt_id=active_attempt_id,
        generation_id="generation-new",
    )
    coordinator._handle_task_progress("WORKER", active_progress, "generation-new")
    assert task.status == TaskState.RUNNING


def test_generation_runtime_modules_match_deployment_packages():
    source_and_packages = {
        "master/task_scheduler.py": [
            "deployment/master_package/master/task_scheduler.py",
        ],
        "master/index_coordinator.py": [
            "deployment/master_package/master/index_coordinator.py",
        ],
        "master/worker_manager.py": [
            "deployment/master_package/master/worker_manager.py",
        ],
        "master/fault_tolerance.py": [
            "deployment/master_package/master/fault_tolerance.py",
        ],
        "worker/main.py": [
            "deployment/worker_package/worker/main.py",
        ],
        "worker/network_client.py": [
            "deployment/worker_package/worker/network_client.py",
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

    for source, package_copies in source_and_packages.items():
        expected = (WORKSPACE_ROOT / source).read_bytes()
        for package_copy in package_copies:
            assert (WORKSPACE_ROOT / package_copy).read_bytes() == expected, (
                f"{package_copy} is out of sync with {source}"
            )
