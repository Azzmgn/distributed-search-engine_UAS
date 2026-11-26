"""Tests for distributed result collection and Worker fault handling."""

from shared.constants import WorkerStatus
from master.search_coordinator import SearchCoordinator


class FakeWorkerManager:
    def __init__(self, workers, responses=None, behavior=None):
        self.workers = workers
        self.responses = responses or {}
        self.behavior = behavior or {}

    def get_all_workers(self):
        return self.workers

    def send_to_worker(self, worker_id, message):
        behavior = self.behavior.get(worker_id, "respond")
        if behavior == "send_failure":
            return False
        if behavior == "timeout":
            return True

        payload = dict(self.responses.get(worker_id, []))
        payload["query_id"] = (
            "wrong-query" if behavior == "wrong_query_id" else message["payload"]["query_id"]
        )
        payload["worker_id"] = worker_id
        if behavior == "error":
            payload["error"] = "worker search failed"
            self.on_search_error_callback(worker_id, payload)
        else:
            payload.setdefault("results", [])
            self.on_search_result_callback(worker_id, payload)
        return True


def online_worker(has_index=True):
    return {"status": WorkerStatus.ONLINE, "has_index": has_index}


def test_search_aggregates_workers_sorts_and_deduplicates():
    manager = FakeWorkerManager(
        {"W1": online_worker(), "W2": online_worker()},
        {
            "W1": {
                "results": [
                    {"doc_id": "D1", "filename": "one.txt", "score": 1.0},
                    {"doc_id": "D2", "filename": "two.txt", "score": 3.0},
                ]
            },
            "W2": {
                "results": [
                    {"doc_id": "D1", "filename": "one.txt", "score": 5.0},
                    {"doc_id": "D3", "filename": "three.txt", "score": 2.0},
                ]
            },
        },
    )
    coordinator = SearchCoordinator(manager)

    result = coordinator.execute_search("distributed search", top_k=2)

    assert result["workers_responded"] == 2
    assert result["total_matches"] == 3
    assert [doc["doc_id"] for doc in result["results"]] == ["D1", "D2"]
    assert result["results"][0]["score"] == 5.0
    assert "not globally normalized" in result["ranking_scope"]


def test_offline_worker_is_reported_while_online_search_completes():
    manager = FakeWorkerManager(
        {
            "OFFLINE": {"status": WorkerStatus.OFFLINE, "has_index": True},
            "NO_INDEX": online_worker(has_index=False),
            "ONLINE": online_worker(),
        },
        {"ONLINE": {"results": []}},
    )
    coordinator = SearchCoordinator(manager)

    result = coordinator.execute_search("query")

    assert result["workers_targeted"] == 1
    assert result["workers_responded"] == 1
    assert result["unavailable_workers"] == ["OFFLINE"]
    assert result["workers_without_index"] == ["NO_INDEX"]


def test_timeout_reports_nonresponding_worker():
    manager = FakeWorkerManager(
        {"SLOW": online_worker()},
        behavior={"SLOW": "timeout"},
    )
    coordinator = SearchCoordinator(manager, timeout_sec=0.02)

    result = coordinator.execute_search("query")

    assert result["workers_responded"] == 0
    assert result["timed_out_workers"] == ["SLOW"]
    assert result["unavailable_workers"] == ["SLOW"]


def test_mismatched_query_id_is_rejected_and_times_out():
    manager = FakeWorkerManager(
        {"WRONG": online_worker()},
        {"WRONG": {"results": [{"doc_id": "SHOULD_NOT_APPEAR", "score": 9}]}},
        {"WRONG": "wrong_query_id"},
    )
    coordinator = SearchCoordinator(manager, timeout_sec=0.02)

    result = coordinator.execute_search("query")

    assert result["workers_responded"] == 0
    assert result["total_matches"] == 0
    assert result["timed_out_workers"] == ["WRONG"]


def test_worker_search_error_is_returned_to_caller():
    manager = FakeWorkerManager(
        {"ERROR": online_worker()},
        behavior={"ERROR": "error"},
    )
    coordinator = SearchCoordinator(manager)

    result = coordinator.execute_search("query")

    assert result["workers_responded"] == 0
    assert result["worker_errors"] == {"ERROR": "worker search failed"}


def test_empty_query_is_rejected():
    coordinator = SearchCoordinator(FakeWorkerManager({}))

    try:
        coordinator.execute_search("   ")
    except ValueError:
        pass
    else:
        raise AssertionError("An empty query must be rejected.")
