"""Fair local and distributed benchmark orchestration for a running Master."""

import json
import os
import statistics
import tempfile
import threading
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Set, Tuple

try:
    import psutil
except ImportError:
    psutil = None

from benchmarks.metrics import (
    calculate_efficiency,
    calculate_speedup,
    calculate_throughput,
    export_benchmark_results,
)
from master.index_coordinator import IndexCoordinator
from master.search_coordinator import SearchCoordinator
from master.worker_manager import WorkerManager
from shared.constants import TaskState, WorkerStatus
from worker.config import WorkerConfig
from worker.indexer import LocalIndexer
from worker.parallel_processor import ParallelProcessor
from worker.search_engine import LocalSearchEngine

DEFAULT_SCALABILITY_WORKERS = (1, 2, 4, 6, 9)
DEFAULT_QUERIES = ("sistem terdistribusi",)
RESULT_FIELDS = (
    "method",
    "phase",
    "status",
    "requested_workers",
    "actual_workers",
    "documents_expected",
    "documents_processed",
    "queries",
    "matching_documents",
    "warmup_runs",
    "repetitions",
    "sample_times_sec",
    "execution_time_sec",
    "speedup",
    "parallel_efficiency_percent",
    "throughput_docs_per_sec",
    "throughput_queries_per_sec",
    "search_workers_targeted",
    "search_workers_responded",
    "search_workers_missing",
    "cpu_usage_percent_avg",
    "ram_usage_mb_peak",
    "query_results_match_sequential",
    "details",
)


class _ResourceSampler:
    def __init__(
        self,
        provider: Callable[[], Dict[str, Optional[float]]],
        interval_sec: float = 0.2,
    ):
        self.provider = provider
        self.interval_sec = interval_sec
        self.samples: List[Dict[str, Optional[float]]] = []
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.started_at = 0.0

    def _sample(self):
        sample = self.provider()
        if sample:
            self.samples.append(sample)

    def start(self):
        self.started_at = time.perf_counter()
        self._sample()
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self):
        while not self._stop.wait(self.interval_sec):
            self._sample()

    def stop(self) -> Dict[str, Optional[float]]:
        self._stop.set()
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=max(1.0, self.interval_sec * 4))
        self._sample()
        cpu_samples = [
            sample["cpu_usage_percent"]
            for sample in self.samples[1:]
            if sample.get("cpu_usage_percent") is not None
        ]
        ram_samples = [
            sample["ram_usage_mb"]
            for sample in self.samples
            if sample.get("ram_usage_mb") is not None
        ]
        return {
            "cpu_usage_percent_avg": (
                round(sum(cpu_samples) / len(cpu_samples), 2)
                if cpu_samples and time.perf_counter() - self.started_at
                >= self.interval_sec * 1.5
                else None
            ),
            "ram_usage_mb_peak": round(max(ram_samples), 2) if ram_samples else None,
        }


class BenchmarkRunner:
    """Runs equivalent indexing-plus-query workloads and records measured results."""

    def __init__(
        self,
        worker_manager: Optional[WorkerManager] = None,
        index_coordinator: Optional[IndexCoordinator] = None,
        search_coordinator: Optional[SearchCoordinator] = None,
        process_count: int = 0,
        indexing_timeout_sec: float = 180.0,
        search_timeout_sec: float = 5.0,
        warmup_runs: int = 1,
        repetitions: int = 5,
    ):
        if warmup_runs < 1:
            raise ValueError("warmup_runs must be at least one.")
        if repetitions < 5:
            raise ValueError("repetitions must be at least five.")
        self.worker_manager = worker_manager
        self.index_coordinator = index_coordinator
        self.search_coordinator = search_coordinator
        self.process_count = process_count
        self.indexing_timeout_sec = indexing_timeout_sec
        self.search_timeout_sec = search_timeout_sec
        self.warmup_runs = warmup_runs
        self.repetitions = repetitions

    @staticmethod
    def load_documents(dataset_path: str) -> List[Dict[str, str]]:
        path = Path(dataset_path).expanduser()
        if not path.is_absolute():
            path = Path(__file__).resolve().parent.parent / path
        path = path.resolve()
        if not path.is_dir():
            raise FileNotFoundError(f"Dataset directory not found: {dataset_path}")
        documents = []
        for file_path in sorted(path.glob("*.txt")):
            try:
                content = file_path.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                content = file_path.read_text(encoding="latin-1")
            documents.append(
                {
                    "doc_id": file_path.stem,
                    "filename": file_path.name,
                    "content": content,
                }
            )
        if not documents:
            raise ValueError(f"No TXT documents found in {dataset_path}.")
        doc_ids = [document["doc_id"] for document in documents]
        if len(doc_ids) != len(set(doc_ids)):
            raise ValueError("Dataset contains duplicate document IDs.")
        return documents

    @staticmethod
    def _validate_queries(queries: Sequence[str]) -> List[str]:
        clean_queries = [query.strip() for query in queries if query and query.strip()]
        if not clean_queries:
            raise ValueError("At least one non-empty search query is required.")
        return clean_queries

    @staticmethod
    def _local_resource_provider(process: Any) -> Dict[str, Optional[float]]:
        if psutil is None:
            return {}
        try:
            processes = [process] + process.children(recursive=True)
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            processes = [process]
        cpu_percent = 0.0
        ram_bytes = 0
        for sampled_process in processes:
            try:
                cpu_percent += float(sampled_process.cpu_percent(interval=None))
                ram_bytes += sampled_process.memory_info().rss
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        logical_cores = max(1, psutil.cpu_count(logical=True) or 1)
        return {
            "cpu_usage_percent": cpu_percent / logical_cores,
            "ram_usage_mb": ram_bytes / (1024 * 1024),
        }

    def _worker_resource_provider(
        self,
        worker_ids: Set[str],
    ) -> Callable[[], Dict[str, Optional[float]]]:
        if self.worker_manager is None:
            raise RuntimeError("WorkerManager is required for distributed benchmarks.")

        last_heartbeat: Dict[str, float] = {}
        latest_metrics: Dict[str, Dict[str, Any]] = {}
        primed = False

        def sample() -> Dict[str, Optional[float]]:
            nonlocal primed
            workers = self.worker_manager.get_all_workers()
            if not primed:
                last_heartbeat.update(
                    {
                        worker_id: float(info.get("last_heartbeat_time", 0.0))
                        for worker_id, info in workers.items()
                        if worker_id in worker_ids
                    }
                )
                primed = True
                return {}
            online_ids = {
                worker_id
                for worker_id in worker_ids
                if worker_id in workers
                and workers[worker_id].get("status") == WorkerStatus.ONLINE
            }
            if not online_ids:
                return {}
            for worker_id in set(latest_metrics) - online_ids:
                del latest_metrics[worker_id]
            for worker_id in online_ids:
                worker = workers[worker_id]
                heartbeat_time = float(worker.get("last_heartbeat_time", 0.0))
                if heartbeat_time <= last_heartbeat.get(worker_id, 0.0):
                    continue
                last_heartbeat[worker_id] = heartbeat_time
                specs = worker.get("specs", {})
                metrics = worker.get("metrics", {})
                total_ram = specs.get("ram_total_mb")
                ram_percent = metrics.get("ram_percent")
                address = str(worker.get("address", ""))
                address_host = address.rpartition(":")[0] if ":" in address else address
                latest_metrics[worker_id] = {
                    "host_key": (
                        f"{specs.get('hostname', worker_id)}@{address_host}"
                    ),
                    "cpu_usage_percent": (
                        float(metrics["cpu_percent"])
                        if metrics.get("cpu_percent") is not None
                        else None
                    ),
                    "ram_usage_mb": (
                        float(total_ram) * float(ram_percent) / 100
                        if total_ram is not None and ram_percent is not None
                        else None
                    ),
                }
            if not online_ids.issubset(latest_metrics):
                return {}
            host_samples: Dict[str, List[Dict[str, Any]]] = {}
            for worker_id in online_ids:
                metrics = latest_metrics[worker_id]
                host_samples.setdefault(str(metrics["host_key"]), []).append(metrics)
            host_cpu_values = []
            host_ram_values = []
            for samples in host_samples.values():
                cpu_values = [
                    metrics["cpu_usage_percent"]
                    for metrics in samples
                    if metrics["cpu_usage_percent"] is not None
                ]
                ram_values = [
                    metrics["ram_usage_mb"]
                    for metrics in samples
                    if metrics["ram_usage_mb"] is not None
                ]
                if cpu_values:
                    host_cpu_values.append(sum(cpu_values) / len(cpu_values))
                if ram_values:
                    host_ram_values.append(max(ram_values))
            return {
                "cpu_usage_percent": (
                    sum(host_cpu_values) / len(host_cpu_values)
                    if host_cpu_values
                    else None
                ),
                "ram_usage_mb": sum(host_ram_values) if host_ram_values else None,
            }

        return sample

    @staticmethod
    def _base_row(
        method: str,
        phase: str,
        status: str,
        requested_workers: Optional[int],
        actual_workers: int,
        documents_expected: int,
        documents_processed: int,
        queries: int,
        matching_documents: int,
        execution_time: Optional[float],
        baseline_time: Optional[float],
        details: str,
        resources: Optional[Dict[str, Optional[float]]] = None,
        warmup_runs: int = 0,
        repetitions: int = 0,
        sample_times: Optional[Sequence[float]] = None,
        search_workers_targeted: Optional[int] = None,
        search_workers_responded: Optional[int] = None,
        search_workers_missing: Optional[Sequence[str]] = None,
        query_results_match: Optional[bool] = None,
    ) -> Dict[str, Any]:
        speedup = (
            calculate_speedup(baseline_time, execution_time)
            if baseline_time is not None and execution_time is not None
            else None
        )
        efficiency = (
            calculate_efficiency(speedup, actual_workers)
            if speedup is not None and actual_workers > 0
            else None
        )
        return {
            "method": method,
            "phase": phase,
            "status": status,
            "requested_workers": requested_workers,
            "actual_workers": actual_workers,
            "documents_expected": documents_expected,
            "documents_processed": documents_processed,
            "queries": queries,
            "matching_documents": matching_documents,
            "execution_time_sec": (
                round(execution_time, 4) if execution_time is not None else None
            ),
            "warmup_runs": warmup_runs,
            "repetitions": repetitions,
            "sample_times_sec": json.dumps(
                [round(value, 6) for value in (sample_times or [])]
            ),
            "speedup": speedup,
            "parallel_efficiency_percent": efficiency,
            "throughput_docs_per_sec": (
                calculate_throughput(documents_processed, execution_time)
                if phase == "INDEXING"
                and execution_time is not None
                and execution_time > 0
                else None
            ),
            "throughput_queries_per_sec": (
                round(queries / execution_time, 2)
                if phase == "SEARCH"
                and execution_time is not None
                and execution_time > 0
                else None
            ),
            "search_workers_targeted": search_workers_targeted,
            "search_workers_responded": search_workers_responded,
            "search_workers_missing": ",".join(search_workers_missing or []),
            "cpu_usage_percent_avg": (
                resources.get("cpu_usage_percent_avg") if resources else None
            ),
            "ram_usage_mb_peak": resources.get("ram_usage_mb_peak") if resources else None,
            "query_results_match_sequential": query_results_match,
            "details": details,
        }

    def run_local_method(
        self,
        documents: List[Dict[str, str]],
        queries: Sequence[str],
        mode: str,
        baseline_time: Optional[float] = None,
        indexer: Optional[LocalIndexer] = None,
    ) -> Tuple[Dict[str, Any], List[Set[str]]]:
        clean_queries = self._validate_queries(queries)
        if mode not in ("sequential", "parallel"):
            raise ValueError("mode must be 'sequential' or 'parallel'.")
        process_config = WorkerConfig(MAX_PROCESSES=self.process_count)
        processor = ParallelProcessor(config=process_config)
        requested_processes = 1 if mode == "sequential" else processor.num_workers
        actual_workers = min(requested_processes, len(documents))
        owns_indexer = indexer is None
        local_index_directory = None
        if indexer is None:
            local_index_directory = tempfile.TemporaryDirectory(
                prefix=f"search-benchmark-{mode}-"
            )
            indexer = LocalIndexer(
                config=WorkerConfig(
                    WORKER_ID=f"BENCHMARK_{mode.upper()}",
                    LOCAL_INDEX_PATH=local_index_directory.name,
                )
            )
        process = psutil.Process(os.getpid()) if psutil else None
        index_sampler = _ResourceSampler(
            lambda: self._local_resource_provider(process) if process else {}
        )
        search_sampler: Optional[_ResourceSampler] = None
        index_sampler.start()
        started = time.perf_counter()
        try:
            processed_documents, _ = processor.process_documents(
                documents,
                mode=mode,
            )
            indexer.add_documents_batch(processed_documents)
            indexer.save_to_disk()
            index_time = time.perf_counter() - started
            index_resources = index_sampler.stop()

            engine = LocalSearchEngine(indexer)
            match_ids = []
            matching_documents = 0
            search_sampler = _ResourceSampler(
                lambda: self._local_resource_provider(process) if process else {}
            )
            search_sampler.start()
            search_started = time.perf_counter()
            for query in clean_queries:
                results = engine.search_query(query, top_k=None)
                ids = {result["doc_id"] for result in results}
                match_ids.append(ids)
                matching_documents += len(ids)
            search_time = time.perf_counter() - search_started
            search_resources = search_sampler.stop()
            execution_time = time.perf_counter() - started
        finally:
            if index_sampler._thread and index_sampler._thread.is_alive():
                index_resources = index_sampler.stop()
            if (
                search_sampler
                and search_sampler._thread
                and search_sampler._thread.is_alive()
            ):
                search_sampler.stop()
            if owns_indexer and local_index_directory is not None:
                local_index_directory.cleanup()

        status = (
            "COMPLETED"
            if len(processed_documents) == len(documents)
            else "PARTIAL"
        )
        row = {
            "method": "SEQUENTIAL" if mode == "sequential" else "LOCAL_PARALLEL",
            "status": status,
            "requested_workers": requested_processes,
            "actual_workers": actual_workers,
            "_index_actual_workers": actual_workers,
            "documents_expected": len(documents),
            "documents_processed": len(processed_documents),
            "queries": len(clean_queries),
            "matching_documents": matching_documents,
            "index_time_sec": index_time,
            "search_time_sec": search_time,
            "search_workers_targeted": 1,
            "search_workers_responded": 1,
            "search_workers_missing": [],
            "execution_time_sec": execution_time,
            "speedup": None,
            "parallel_efficiency_percent": None,
            "throughput_docs_per_sec": calculate_throughput(
                len(processed_documents), index_time
            ),
            "throughput_queries_per_sec": round(
                len(clean_queries) / search_time, 2
            ) if search_time > 0 else None,
            "details": f"processes={actual_workers}; same dataset and query list",
            "_index_resources": index_resources,
            "_search_resources": search_resources,
        }
        return row, match_ids

    def select_online_workers(self, count: int) -> Optional[Set[str]]:
        if self.worker_manager is None:
            raise RuntimeError("WorkerManager is required to select distributed Workers.")
        online_ids = sorted(
            worker_id
            for worker_id, info in self.worker_manager.get_all_workers().items()
            if info.get("status") == WorkerStatus.ONLINE
        )
        if count <= 0 or len(online_ids) < count:
            return None
        return set(online_ids[:count])

    def run_distributed_method(
        self,
        dataset_path: str,
        documents_count: int,
        queries: Sequence[str],
        baseline_time: Optional[float],
        worker_ids: Optional[Set[str]] = None,
        requested_workers: Optional[int] = None,
    ) -> Dict[str, Any]:
        clean_queries = self._validate_queries(queries)
        if (
            self.worker_manager is None
            or self.index_coordinator is None
            or self.search_coordinator is None
        ):
            raise RuntimeError("Master coordinators are required for distributed benchmarks.")
        if worker_ids is None:
            worker_ids = {
                worker_id
                for worker_id, info in self.worker_manager.get_all_workers().items()
                if info.get("status") == WorkerStatus.ONLINE
            }
        requested = len(worker_ids) if requested_workers is None else requested_workers
        if not worker_ids:
            reason = (
                "SKIPPED_INSUFFICIENT_WORKERS"
                if requested > 0
                else "SKIPPED_NO_WORKERS"
            )
            return {
                "method": "DISTRIBUTED",
                "status": reason,
                "index_status": reason,
                "search_status": reason,
                "requested_workers": requested,
                "actual_workers": 0,
                "documents_expected": documents_count,
                "documents_processed": 0,
                "queries": len(clean_queries),
                "matching_documents": 0,
                "queries_responded": 0,
                "index_time_sec": None,
                "search_time_sec": None,
                "execution_time_sec": None,
                "search_workers_targeted": 0,
                "search_workers_responded": 0,
                "search_workers_missing": sorted(worker_ids),
                "details": f"Requested {requested} ONLINE Workers; none were selected.",
                "_query_match_ids": [],
            }

        if self.index_coordinator.is_indexing:
            return {
                "method": "DISTRIBUTED",
                "status": "SKIPPED_BUSY",
                "index_status": "SKIPPED_BUSY",
                "search_status": "SKIPPED_BUSY",
                "requested_workers": requested,
                "actual_workers": 0,
                "documents_expected": documents_count,
                "documents_processed": 0,
                "queries": len(clean_queries),
                "matching_documents": 0,
                "queries_responded": 0,
                "index_time_sec": None,
                "search_time_sec": None,
                "execution_time_sec": None,
                "search_workers_targeted": 0,
                "search_workers_responded": 0,
                "search_workers_missing": [],
                "details": "Master is already indexing another dataset.",
                "_query_match_ids": [],
            }

        index_sampler = _ResourceSampler(self._worker_resource_provider(worker_ids))
        index_sampler.start()
        started = time.perf_counter()
        if not self.index_coordinator.start_indexing_session(
            dataset_path=dataset_path,
            batch_size=max(
                1,
                (
                    documents_count + len(worker_ids) * 4 - 1
                )
                // max(1, len(worker_ids) * 4),
            ),
            worker_ids=worker_ids,
        ):
            index_resources = index_sampler.stop()
            return {
                "method": "DISTRIBUTED",
                "status": "FAILED_TO_START",
                "index_status": "FAILED_TO_START",
                "search_status": "SKIPPED",
                "requested_workers": requested,
                "actual_workers": 0,
                "documents_expected": documents_count,
                "documents_processed": 0,
                "queries": len(clean_queries),
                "matching_documents": 0,
                "queries_responded": 0,
                "index_time_sec": None,
                "search_time_sec": None,
                "execution_time_sec": None,
                "search_workers_targeted": 0,
                "search_workers_responded": 0,
                "search_workers_missing": [],
                "details": "IndexCoordinator rejected the benchmark indexing session.",
                "_index_resources": index_resources,
                "_query_match_ids": [],
            }

        deadline = time.monotonic() + self.indexing_timeout_sec
        while self.index_coordinator.is_indexing and time.monotonic() < deadline:
            time.sleep(0.05)

        timed_out = self.index_coordinator.is_indexing
        if timed_out:
            self.index_coordinator.stop_session()
            dispatch_thread = self.index_coordinator._dispatch_thread
            if dispatch_thread and dispatch_thread.is_alive():
                dispatch_thread.join(timeout=2.0)

        index_time = time.perf_counter() - started
        index_resources = index_sampler.stop()
        stats = self.index_coordinator.task_scheduler.get_task_statistics()
        task_details = self.index_coordinator.task_scheduler.get_all_tasks()
        actual_worker_ids = {
            task["assigned_worker"]
            for task in task_details.values()
            if task["status"] == TaskState.COMPLETED and task["assigned_worker"]
        }
        search_started = time.perf_counter()
        selected_worker_snapshot = self.worker_manager.get_all_workers()
        search_target_ids = {
            worker_id
            for worker_id in worker_ids
            if worker_id in selected_worker_snapshot
            and selected_worker_snapshot[worker_id].get("status") == WorkerStatus.ONLINE
            and selected_worker_snapshot[worker_id].get("has_index")
        }
        search_sampler = _ResourceSampler(
            self._worker_resource_provider(search_target_ids)
        )
        search_sampler.start()
        query_results = []
        queries_responded = 0
        matching_documents = 0
        search_partial = False
        query_match_ids: List[Set[str]] = []
        search_worker_response_counts = []
        search_worker_missing: Set[str] = set()

        indexing_complete = (
            not timed_out
            and stats["failed_tasks"] == 0
            and stats["completed_tasks"] == stats["total_tasks"]
            and stats["processed_docs"] == stats["total_docs"]
        )
        if indexing_complete and actual_worker_ids:
            for query in clean_queries:
                result = self.search_coordinator.execute_search(
                    query,
                    top_k=documents_count,
                    timeout_sec=self.search_timeout_sec,
                    worker_ids=worker_ids,
                )
                query_results.append(
                    {document["doc_id"] for document in result["results"]}
                )
                query_match_ids.append(query_results[-1])
                matching_documents += result["total_matches"]
                search_worker_response_counts.append(result["workers_responded"])
                search_worker_missing.update(result["unavailable_workers"])
                if result["workers_responded"] == len(search_target_ids):
                    queries_responded += 1
                if (
                    result["unavailable_workers"]
                    or result["workers_responded"] != len(search_target_ids)
                ):
                    search_partial = True
        search_time = time.perf_counter() - search_started
        search_resources = search_sampler.stop()
        execution_time = time.perf_counter() - started

        if timed_out:
            status = "TIMEOUT"
        elif not indexing_complete:
            status = "PARTIAL"
        elif search_partial or queries_responded < len(clean_queries):
            status = "PARTIAL_SEARCH"
        else:
            status = "COMPLETED"

        details = (
            f"requested_workers={requested}; index_workers={len(actual_worker_ids)}; "
            f"search_workers_responded="
            f"{min(search_worker_response_counts, default=0)}/{len(search_target_ids)} "
            f"per query"
        )
        if status != "COMPLETED":
            details += (
                f"; completed_docs={stats['processed_docs']}/{stats['total_docs']}; "
                f"failed_tasks={stats['failed_tasks']}"
            )
        index_status = "TIMEOUT" if timed_out else (
            "COMPLETED" if indexing_complete else "PARTIAL"
        )
        search_status = (
            "COMPLETED"
            if indexing_complete and not search_partial
            else "PARTIAL_SEARCH" if indexing_complete else "SKIPPED"
        )
        return {
            "method": "DISTRIBUTED",
            "status": status,
            "index_status": index_status,
            "search_status": search_status,
            "requested_workers": requested,
            "actual_workers": len(actual_worker_ids),
            "documents_expected": documents_count,
            "documents_processed": stats["processed_docs"],
            "queries": len(clean_queries),
            "matching_documents": matching_documents,
            "queries_responded": queries_responded,
            "index_time_sec": index_time,
            "search_time_sec": search_time,
            "execution_time_sec": execution_time,
            "search_workers_targeted": len(search_target_ids),
            "search_workers_responded": min(search_worker_response_counts, default=0),
            "search_workers_missing": sorted(search_worker_missing),
            "details": details,
            "_index_actual_workers": len(actual_worker_ids),
            "_index_worker_ids": actual_worker_ids,
            "_search_worker_ids": search_target_ids,
            "_index_resources": index_resources,
            "_search_resources": search_resources,
            "_query_match_ids": query_match_ids,
        }

    @staticmethod
    def _resource_median(
        samples: Sequence[Dict[str, Any]],
        phase: str,
    ) -> Dict[str, Optional[float]]:
        resource_key = (
            "_index_resources" if phase == "INDEXING" else "_search_resources"
        )
        cpu_values = [
            sample[resource_key]["cpu_usage_percent_avg"]
            for sample in samples
            if sample.get(resource_key)
            and sample[resource_key].get("cpu_usage_percent_avg") is not None
        ]
        ram_values = [
            sample[resource_key]["ram_usage_mb_peak"]
            for sample in samples
            if sample.get(resource_key)
            and sample[resource_key].get("ram_usage_mb_peak") is not None
        ]
        return {
            "cpu_usage_percent_avg": (
                round(statistics.mean(cpu_values), 2) if cpu_values else None
            ),
            "ram_usage_mb_peak": round(max(ram_values), 2) if ram_values else None,
        }

    def _phase_row(
        self,
        method: str,
        phase: str,
        samples: Sequence[Dict[str, Any]],
        baseline_time: Optional[float],
        documents_count: int,
        query_count: int,
        requested_workers: int,
        query_results_match: Optional[bool],
        forced_status: Optional[str] = None,
        details: str = "",
        warmup_count: Optional[int] = None,
    ) -> Dict[str, Any]:
        time_key = "index_time_sec" if phase == "INDEXING" else "search_time_sec"
        status_key = "index_status" if phase == "INDEXING" else "search_status"
        worker_key = (
            "_index_actual_workers"
            if phase == "INDEXING"
            else "search_workers_responded"
        )
        sample_times = [
            float(sample[time_key])
            for sample in samples
            if sample.get(time_key) is not None
        ]
        phase_statuses = [sample.get(status_key, sample.get("status")) for sample in samples]
        status = forced_status or "COMPLETED"
        if not forced_status:
            if len(samples) < self.repetitions:
                status = next(
                    (
                        item for item in reversed(phase_statuses)
                        if item not in ("COMPLETED", None)
                    ),
                    "INCOMPLETE_REPETITIONS",
                )
            elif any(item not in ("COMPLETED", None) for item in phase_statuses):
                status = next(
                    item for item in phase_statuses
                    if item not in ("COMPLETED", None)
                )

        complete_repetitions = (
            len(samples) == self.repetitions
            and all(item in ("COMPLETED", None) for item in phase_statuses)
        )
        measured_time = (
            statistics.median(sample_times)
            if complete_repetitions and len(sample_times) == self.repetitions
            else None
        )
        worker_counts = [int(sample.get(worker_key, 0)) for sample in samples]
        actual_workers = (
            (
                min(worker_counts)
                if phase == "SEARCH"
                else int(statistics.median(worker_counts))
            )
            if worker_counts
            else 0
        )
        stable_workers = len(set(worker_counts)) <= 1
        if status == "COMPLETED" and not stable_workers:
            status = "VARIABLE_WORKERS"
        if (
            phase == "SEARCH"
            and status == "COMPLETED"
            and query_results_match is False
        ):
            status = "RESULT_MISMATCH"

        eligible = measured_time is not None and status == "COMPLETED"
        if phase == "SEARCH":
            eligible = eligible and query_results_match is True
        else:
            eligible = eligible and query_results_match is not False
        if not eligible:
            baseline_for_metrics = None
        else:
            baseline_for_metrics = baseline_time
        missing_workers = sorted(
            {
                worker_id
                for sample in samples
                for worker_id in sample.get("search_workers_missing", [])
            }
        )
        targeted_values = [
            int(sample.get("search_workers_targeted", 0))
            for sample in samples
        ]
        targeted = max(targeted_values, default=0) if phase == "SEARCH" else None
        processed = (
            min(
                (int(sample.get("documents_processed", 0)) for sample in samples),
                default=0,
            )
            if phase == "INDEXING"
            else documents_count
        )
        matches = int(
            statistics.median(
                [int(sample.get("matching_documents", 0)) for sample in samples]
            )
        ) if samples and phase == "SEARCH" else 0
        speedup = (
            calculate_speedup(baseline_for_metrics, measured_time)
            if baseline_for_metrics is not None and measured_time is not None
            else None
        )
        efficiency = (
            calculate_efficiency(speedup, actual_workers)
            if speedup is not None and stable_workers and actual_workers > 0
            else None
        )
        row = self._base_row(
            method=method,
            phase=phase,
            status=status,
            requested_workers=requested_workers,
            actual_workers=actual_workers,
            documents_expected=documents_count,
            documents_processed=processed,
            queries=query_count if phase == "SEARCH" else 0,
            matching_documents=matches,
            execution_time=measured_time,
            baseline_time=None,
            details=details,
            resources=self._resource_median(samples, phase),
            warmup_runs=(
                self.warmup_runs if warmup_count is None else warmup_count
            ),
            repetitions=len(samples),
            sample_times=sample_times,
            search_workers_targeted=targeted,
            search_workers_responded=(
                actual_workers if phase == "SEARCH" else None
            ),
            search_workers_missing=missing_workers,
            query_results_match=query_results_match,
        )
        row["speedup"] = speedup
        row["parallel_efficiency_percent"] = efficiency
        if phase == "INDEXING" and measured_time and measured_time > 0:
            row["throughput_docs_per_sec"] = round(processed / measured_time, 2)
        if phase == "SEARCH" and measured_time and measured_time > 0:
            row["throughput_queries_per_sec"] = round(
                query_count / measured_time, 2
            )
        if details:
            row["details"] = details
        if phase == "SEARCH" and query_results_match is False:
            row["details"] += "; query result IDs differ from sequential baseline"
        return row

    def _measure_local_repetitions(
        self,
        documents: List[Dict[str, str]],
        queries: Sequence[str],
        mode: str,
    ) -> Tuple[List[Dict[str, Any]], List[List[Set[str]]]]:
        local_index_directory = tempfile.TemporaryDirectory(
            prefix=f"search-benchmark-{mode}-"
        )
        indexer = LocalIndexer(
            config=WorkerConfig(
                WORKER_ID=f"BENCHMARK_{mode.upper()}",
                LOCAL_INDEX_PATH=local_index_directory.name,
            )
        )
        try:
            for _ in range(self.warmup_runs):
                self.run_local_method(
                    documents,
                    queries,
                    mode=mode,
                    indexer=indexer,
                )
            samples = []
            results = []
            for _ in range(self.repetitions):
                row, query_matches = self.run_local_method(
                    documents,
                    queries,
                    mode=mode,
                    indexer=indexer,
                )
                samples.append(row)
                results.append(query_matches)
            return samples, results
        finally:
            local_index_directory.cleanup()

    def run_local_phase_benchmarks(
        self,
        documents: List[Dict[str, str]],
        queries: Sequence[str] = DEFAULT_QUERIES,
        modes: Sequence[str] = ("sequential", "parallel"),
    ) -> List[Dict[str, Any]]:
        clean_queries = self._validate_queries(queries)
        measured: Dict[str, Tuple[List[Dict[str, Any]], List[List[Set[str]]]]] = {}
        for mode in modes:
            measured[mode] = self._measure_local_repetitions(
                documents,
                clean_queries,
                mode,
            )
        sequential_results = measured.get("sequential", ([], []))[1]
        sequential_samples = measured.get("sequential", ([], []))[0]
        sequential_search_stable = (
            bool(sequential_results)
            and all(result == sequential_results[0] for result in sequential_results)
        )
        sequential_index_median = (
            statistics.median(
                sample["index_time_sec"] for sample in sequential_samples
            )
            if sequential_samples
            and all(sample["status"] == "COMPLETED" for sample in sequential_samples)
            else None
        )
        sequential_search_median = (
            statistics.median(
                sample["search_time_sec"] for sample in sequential_samples
            )
            if sequential_samples
            and sequential_search_stable
            and all(sample["status"] == "COMPLETED" for sample in sequential_samples)
            else None
        )
        rows: List[Dict[str, Any]] = []
        for mode in modes:
            samples, result_sets = measured[mode]
            method = "SEQUENTIAL" if mode == "sequential" else "LOCAL_PARALLEL"
            match = (
                bool(result_sets)
                and all(result == result_sets[0] for result in result_sets)
                if mode == "sequential"
                else (
                    sequential_search_stable
                    and bool(sequential_results)
                    and bool(result_sets)
                    and result_sets[-1] == sequential_results[-1]
                    and all(result == result_sets[0] for result in result_sets)
                )
            )
            index_baseline = sequential_index_median if mode != "sequential" else None
            search_baseline = sequential_search_median if mode != "sequential" else None
            for phase, baseline in (
                ("INDEXING", index_baseline),
                ("SEARCH", search_baseline),
            ):
                phase_row = self._phase_row(
                    method=method,
                    phase=phase,
                    samples=samples,
                    baseline_time=baseline,
                    documents_count=len(documents),
                    query_count=len(clean_queries),
                    requested_workers=int(samples[-1]["requested_workers"]),
                    query_results_match=match if phase == "SEARCH" else None,
                    details=(
                        f"median of {len(samples)} measured runs after "
                        f"{self.warmup_runs} warm-up; dataset and queries held constant"
                    ),
                )
                if (
                    mode == "sequential"
                    and phase_row["execution_time_sec"] is not None
                    and phase_row["status"] == "COMPLETED"
                ):
                    phase_row["speedup"] = 1.0
                    phase_row["parallel_efficiency_percent"] = 100.0
                if phase == "SEARCH":
                    phase_row["actual_workers"] = 1
                    phase_row["search_workers_targeted"] = None
                    phase_row["search_workers_responded"] = None
                rows.append(phase_row)
        if "sequential" in measured and sequential_results:
            for row in rows:
                if row["method"] == "SEQUENTIAL" and row["phase"] == "SEARCH":
                    row["_reference_matches"] = (
                        sequential_results[-1]
                        if row["query_results_match_sequential"]
                        else None
                    )
        return rows

    def run_distributed_phase_benchmarks(
        self,
        dataset_path: str,
        documents_count: int,
        queries: Sequence[str],
        worker_ids: Set[str],
        baseline_index_time: Optional[float],
        baseline_search_time: Optional[float],
        reference_matches: Optional[List[Set[str]]] = None,
        requested_workers: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        clean_queries = self._validate_queries(queries)
        requested = len(worker_ids) if requested_workers is None else requested_workers
        warmups = []
        for _ in range(self.warmup_runs):
            warmup = self.run_distributed_method(
                dataset_path,
                documents_count,
                clean_queries,
                baseline_time=None,
                worker_ids=worker_ids,
                requested_workers=requested,
            )
            warmups.append(warmup)
            if warmup.get("index_status") != "COMPLETED":
                break

        samples = []
        if len(warmups) == self.warmup_runs and all(
            item.get("index_status") == "COMPLETED" for item in warmups
        ):
            for _ in range(self.repetitions):
                sample = self.run_distributed_method(
                    dataset_path,
                    documents_count,
                    clean_queries,
                    baseline_time=None,
                    worker_ids=worker_ids,
                    requested_workers=requested,
                )
                samples.append(sample)
                if sample.get("index_status") != "COMPLETED":
                    break
        completed_warmups = sum(
            item.get("index_status") == "COMPLETED" for item in warmups
        )

        search_match = None
        if samples and reference_matches is not None:
            result_sets = [sample.get("_query_match_ids", []) for sample in samples]
            search_match = (
                len(samples) == self.repetitions
                and all(result == reference_matches for result in result_sets)
                and all(result == result_sets[0] for result in result_sets)
                and all(
                    sample.get("search_status") == "COMPLETED"
                    for sample in samples
                )
            )

        if not samples:
            failed = warmups[-1] if warmups else {}
            failure_status = failed.get("index_status", "INCOMPLETE_REPETITIONS")
            index_samples = []
            search_samples = []
            index_forced_status = failure_status
            search_forced_status = (
                failed.get("search_status")
                if failed.get("search_status") != "COMPLETED"
                else failure_status
            )
        else:
            index_samples = samples
            search_samples = samples
            index_forced_status = None
            search_forced_status = None

        index_row = self._phase_row(
            method="DISTRIBUTED",
            phase="INDEXING",
            samples=index_samples,
            baseline_time=baseline_index_time,
            documents_count=documents_count,
            query_count=len(clean_queries),
            requested_workers=requested,
            query_results_match=None,
            forced_status=index_forced_status,
            warmup_count=completed_warmups,
            details=(
                f"median of {len(index_samples)} measured TCP indexing runs after "
                f"{completed_warmups} successful warm-up runs"
            ),
        )
        search_row = self._phase_row(
            method="DISTRIBUTED",
            phase="SEARCH",
            samples=search_samples,
            baseline_time=baseline_search_time,
            documents_count=documents_count,
            query_count=len(clean_queries),
            requested_workers=requested,
            query_results_match=search_match,
            forced_status=search_forced_status,
            warmup_count=completed_warmups,
            details=(
                f"median of {len(search_samples)} measured query batches after "
                f"{completed_warmups} successful warm-up runs; targeted all selected "
                "ONLINE indexed Workers"
            ),
        )
        if search_match is False and search_row["status"] == "COMPLETED":
            search_row["status"] = "RESULT_MISMATCH"
            search_row["speedup"] = None
            search_row["parallel_efficiency_percent"] = None
            search_row["details"] += "; result IDs differ from sequential baseline"
        if search_samples:
            search_row["search_workers_missing"] = ",".join(
                sorted(
                    {
                        worker_id
                        for sample in search_samples
                        for worker_id in sample.get("search_workers_missing", [])
                    }
                )
            )
        return [index_row, search_row]

    def run_comparison(
        self,
        dataset_path: str,
        queries: Sequence[str] = DEFAULT_QUERIES,
        output_path: str = "benchmarks/benchmark_results.csv",
    ) -> List[Dict[str, Any]]:
        documents = self.load_documents(dataset_path)
        clean_queries = self._validate_queries(queries)
        local_rows = self.run_local_phase_benchmarks(
            documents,
            clean_queries,
        )
        rows = list(local_rows)
        reference_matches = next(
            (
                row.get("_reference_matches")
                for row in local_rows
                if row["method"] == "SEQUENTIAL" and row["phase"] == "SEARCH"
            ),
            None,
        )
        sequential_index_time = next(
            (
                row["execution_time_sec"]
                if row["status"] == "COMPLETED"
                else None
            )
            for row in local_rows
            if row["method"] == "SEQUENTIAL" and row["phase"] == "INDEXING"
        )
        sequential_search_time = next(
            (
                row["execution_time_sec"]
                if row["status"] == "COMPLETED"
                else None
            )
            for row in local_rows
            if row["method"] == "SEQUENTIAL" and row["phase"] == "SEARCH"
        )
        online_workers = (
            {
                worker_id
                for worker_id, info in self.worker_manager.get_all_workers().items()
                if info.get("status") == WorkerStatus.ONLINE
            }
            if self.worker_manager is not None
            else set()
        )
        if online_workers:
            distributed_rows = self.run_distributed_phase_benchmarks(
                dataset_path=dataset_path,
                documents_count=len(documents),
                queries=clean_queries,
                worker_ids=online_workers,
                baseline_index_time=sequential_index_time,
                baseline_search_time=sequential_search_time,
                reference_matches=reference_matches,
            )
        else:
            distributed_rows = [
                self._base_row(
                    method="DISTRIBUTED",
                    phase=phase,
                    status="SKIPPED_NO_WORKERS",
                    requested_workers=0,
                    actual_workers=0,
                    documents_expected=len(documents),
                    documents_processed=0,
                    queries=len(clean_queries) if phase == "SEARCH" else 0,
                    matching_documents=0,
                    execution_time=None,
                    baseline_time=None,
                    details="No ONLINE Worker; distributed phase was not measured.",
                )
                for phase in ("INDEXING", "SEARCH")
            ]
        rows.extend(distributed_rows)
        self.save_and_print(rows, output_path)
        return rows

    def run_scalability_suite(
        self,
        dataset_path: str,
        queries: Sequence[str] = DEFAULT_QUERIES,
        worker_variations: Sequence[int] = DEFAULT_SCALABILITY_WORKERS,
        output_path: str = "benchmarks/scalability_results.csv",
    ) -> List[Dict[str, Any]]:
        documents = self.load_documents(dataset_path)
        clean_queries = self._validate_queries(queries)
        sequential_rows = self.run_local_phase_benchmarks(
            documents,
            clean_queries,
            modes=("sequential",),
        )
        index_baseline = next(
            (
                row["execution_time_sec"]
                if row["status"] == "COMPLETED"
                else None
            )
            for row in sequential_rows
            if row["phase"] == "INDEXING"
        )
        search_baseline = next(
            (
                row["execution_time_sec"]
                if row["status"] == "COMPLETED"
                else None
            )
            for row in sequential_rows
            if row["phase"] == "SEARCH"
        )
        reference_matches = next(
            row.get("_reference_matches")
            for row in sequential_rows
            if row["phase"] == "SEARCH"
        )
        rows = []
        for requested_workers in worker_variations:
            worker_ids = (
                self.select_online_workers(requested_workers)
                if self.worker_manager is not None
                else None
            )
            if worker_ids is None:
                for phase in ("INDEXING", "SEARCH"):
                    rows.append(
                        self._base_row(
                            method="DISTRIBUTED",
                            phase=phase,
                            status="SKIPPED_INSUFFICIENT_WORKERS",
                            requested_workers=requested_workers,
                            actual_workers=0,
                            documents_expected=len(documents),
                            documents_processed=0,
                            queries=len(clean_queries) if phase == "SEARCH" else 0,
                            matching_documents=0,
                            execution_time=None,
                            baseline_time=None,
                            details=(
                                f"Requested {requested_workers} ONLINE Workers; "
                                "insufficient Workers are active."
                            ),

                            search_workers_targeted=(
                                requested_workers if phase == "SEARCH" else None
                            ),
                            search_workers_responded=(
                                0 if phase == "SEARCH" else None
                            ),
                        )
                    )
                continue
            rows.extend(
                self.run_distributed_phase_benchmarks(
                    dataset_path=dataset_path,
                    documents_count=len(documents),
                    queries=clean_queries,
                    worker_ids=worker_ids,
                    baseline_index_time=index_baseline,
                    baseline_search_time=search_baseline,
                    reference_matches=reference_matches,
                    requested_workers=requested_workers,
                )
            )
        self.save_and_print(rows, output_path)
        return rows

    @staticmethod
    def save_and_print(rows: List[Dict[str, Any]], output_path: str):
        complete_rows = [
            {field: row.get(field) for field in RESULT_FIELDS}
            for row in rows
        ]
        export_benchmark_results(complete_rows, output_path)
        headers = (
            f"{'METHOD':<16} {'PHASE':<9} {'WORKERS':<9} {'MEDIAN(s)':<11} "
            f"{'SPEEDUP':<9} {'EFF(%)':<9} {'RESP':<7} {'STATUS'}"
        )
        print(headers)
        print("-" * len(headers))
        for row in complete_rows:
            workers = (
                f"{row['actual_workers']}/{row['requested_workers']}"
                if row["requested_workers"] is not None
                else str(row["actual_workers"])
            )
            response = (
                f"{row['search_workers_responded']}/"
                f"{row['search_workers_targeted']}"
                if row["search_workers_targeted"] is not None
                else "-"
            )
            values = (
                row["method"],
                row["phase"],
                workers,
                _format_metric(row["execution_time_sec"]),
                _format_metric(row["speedup"]),
                _format_metric(row["parallel_efficiency_percent"]),
                response,
                row["status"],
            )
            print(
                f"{values[0]:<16} {values[1]:<9} {values[2]:<9} {values[3]:<11} "
                f"{values[4]:<9} {values[5]:<9} {values[6]:<7} {values[7]}"
            )
        print(f"CSV saved to {output_path}")


def _format_metric(value: Any) -> str:
    return "-" if value is None else f"{value:.3f}"
