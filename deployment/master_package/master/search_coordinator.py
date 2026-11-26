"""Coordinates distributed Worker searches and merges local BM25 results."""

import math
import threading
import time
import uuid
from typing import Any, Dict, List, Optional, Set

from shared.constants import WorkerStatus
from shared.logger import setup_logger
from shared.message import MessageFactory

logger = setup_logger("SearchCoordinator")


class SearchCoordinator:
    """Broadcast queries to indexed online Workers and collect bounded responses."""

    def __init__(self, worker_manager, timeout_sec: float = 5.0):
        if timeout_sec <= 0:
            raise ValueError("timeout_sec must be greater than zero.")
        self.worker_manager = worker_manager
        self.timeout_sec = timeout_sec
        self._condition = threading.Condition()
        self._active_queries: Dict[str, Dict[str, Any]] = {}
        self.worker_manager.on_search_result_callback = self._handle_search_result
        self.worker_manager.on_search_error_callback = self._handle_search_error

    def _finish_worker_response(
        self,
        worker_id: str,
        payload: Dict[str, Any],
        is_error: bool,
    ) -> None:
        query_id = payload.get("query_id")
        if not isinstance(query_id, str):
            logger.warning(f"Worker '{worker_id}' mengirim query ID yang tidak valid.")
            return
        with self._condition:
            query_state = self._active_queries.get(query_id)
            if (
                not query_state
                or worker_id not in query_state["pending_workers"]
                or payload.get("worker_id") != worker_id
            ):
                logger.warning(
                    f"Hasil pencarian dari Worker '{worker_id}' ditolak "
                    f"untuk query '{query_id}'."
                )
                return

            if is_error:
                query_state["worker_errors"][worker_id] = payload.get(
                    "error", "Unknown search error"
                )
            elif isinstance(payload.get("results"), list):
                query_state["responses"][worker_id] = payload
            else:
                query_state["worker_errors"][worker_id] = (
                    "SEARCH_RESULT tidak berisi daftar results."
                )
            query_state["pending_workers"].remove(worker_id)
            self._condition.notify_all()

    def _handle_search_result(self, worker_id: str, payload: Dict[str, Any]) -> None:
        self._finish_worker_response(worker_id, payload, is_error=False)

    def _handle_search_error(self, worker_id: str, payload: Dict[str, Any]) -> None:
        self._finish_worker_response(worker_id, payload, is_error=True)

    def execute_search(
        self,
        query_string: str,
        top_k: int = 10,
        timeout_sec: Optional[float] = None,
        worker_ids: Optional[Set[str]] = None,
    ) -> Dict[str, Any]:
        """Search available local indexes and return merged, deduplicated results."""
        if not query_string or not query_string.strip():
            raise ValueError("Query tidak boleh kosong.")
        if top_k < 1:
            raise ValueError("top_k harus lebih besar dari 0.")
        timeout = self.timeout_sec if timeout_sec is None else timeout_sec
        if timeout <= 0:
            raise ValueError("timeout_sec harus lebih besar dari 0.")

        started_at = time.monotonic()
        query_id = uuid.uuid4().hex
        workers = self.worker_manager.get_all_workers()
        selected_workers = set(worker_ids) if worker_ids is not None else None
        online_indexed = {
            worker_id: info
            for worker_id, info in workers.items()
            if info.get("status") == WorkerStatus.ONLINE
            and info.get("has_index")
            and (selected_workers is None or worker_id in selected_workers)
        }
        offline_workers = sorted(
            worker_id
            for worker_id, info in workers.items()
            if info.get("status") != WorkerStatus.ONLINE
            and (selected_workers is None or worker_id in selected_workers)
        )
        without_index = sorted(
            worker_id
            for worker_id, info in workers.items()
            if info.get("status") == WorkerStatus.ONLINE
            and not info.get("has_index")
            and (selected_workers is None or worker_id in selected_workers)
        )

        expected_workers: Set[str] = set(online_indexed)
        with self._condition:
            self._active_queries[query_id] = {
                "pending_workers": set(expected_workers),
                "responses": {},
                "worker_errors": {},
            }

        task_message = MessageFactory.create_search_task(query_id, query_string)
        for worker_id in sorted(expected_workers):
            if not self.worker_manager.send_to_worker(worker_id, task_message):
                with self._condition:
                    state = self._active_queries[query_id]
                    state["pending_workers"].discard(worker_id)
                    state["worker_errors"][worker_id] = "Gagal mengirim SEARCH_TASK."
                    self._condition.notify_all()

        deadline = time.monotonic() + timeout
        with self._condition:
            state = self._active_queries[query_id]
            while state["pending_workers"]:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                self._condition.wait(timeout=remaining)
            timed_out_workers = sorted(state["pending_workers"])
            state["pending_workers"].clear()
            responses = list(state["responses"].values())
            worker_errors = dict(state["worker_errors"])
            del self._active_queries[query_id]

        all_results = self.merge_results(responses, top_k=None)
        unavailable_workers = sorted(
            set(offline_workers)
            | set(timed_out_workers)
            | set(worker_errors)
        )
        return {
            "query_id": query_id,
            "query": query_string,
            "results": all_results[:top_k],
            "total_matches": len(all_results),
            "workers_responded": len(responses),
            "workers_targeted": len(expected_workers),
            "unavailable_workers": unavailable_workers,
            "timed_out_workers": timed_out_workers,
            "workers_without_index": without_index,
            "worker_errors": worker_errors,
            "elapsed_time_sec": round(time.monotonic() - started_at, 4),
            "ranking_scope": "worker-local BM25; scores are not globally normalized",
        }

    def merge_results(
        self,
        partial_results: List[Dict[str, Any]],
        top_k: Optional[int] = 10,
    ) -> List[Dict[str, Any]]:
        """Flatten Worker responses, keep the best duplicate, and sort by score."""
        by_document: Dict[str, Dict[str, Any]] = {}
        for partial in partial_results:
            candidates = partial.get("results", [])
            if not isinstance(candidates, list):
                continue
            for candidate in candidates:
                if not isinstance(candidate, dict) or not candidate.get("doc_id"):
                    continue
                try:
                    score = float(candidate.get("score", 0.0))
                except (TypeError, ValueError):
                    continue
                if not math.isfinite(score):
                    continue
                normalized = dict(candidate)
                normalized["score"] = score
                doc_id = str(candidate["doc_id"])
                previous = by_document.get(doc_id)
                if previous is None or score > previous["score"]:
                    by_document[doc_id] = normalized

        merged = sorted(
            by_document.values(),
            key=lambda result: (-result["score"], str(result["doc_id"])),
        )
        return merged if top_k is None else merged[:top_k]
