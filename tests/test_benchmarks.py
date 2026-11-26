import csv
import json
import tempfile
import unittest
from pathlib import Path

from benchmarks.metrics import (
    calculate_efficiency,
    calculate_speedup,
    calculate_throughput,
    export_benchmark_results,
)
from benchmarks.runner import BenchmarkRunner
from benchmarks.runner import _ResourceSampler


class EmptyWorkerManager:
    def get_all_workers(self):
        return {}


class TestBenchmarkMetrics(unittest.TestCase):
    def test_metrics_use_elapsed_time_and_worker_count(self):
        self.assertEqual(calculate_speedup(12, 3), 4.0)
        self.assertEqual(calculate_efficiency(4, 8), 50.0)
        self.assertEqual(calculate_throughput(30, 3), 10.0)
        self.assertEqual(calculate_speedup(12, 0), 0.0)
        self.assertEqual(calculate_efficiency(4, 0), 0.0)
        self.assertEqual(calculate_throughput(30, 0), 0.0)

    def test_csv_export_writes_measured_fields(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "nested" / "results.csv"
            export_benchmark_results(
                [{"method": "SEQUENTIAL", "execution_time_sec": 1.25}],
                str(output),
            )
            with output.open(encoding="utf-8", newline="") as result_file:
                row = next(csv.DictReader(result_file))
            self.assertEqual(row["method"], "SEQUENTIAL")
            self.assertEqual(row["execution_time_sec"], "1.25")


class TestBenchmarkRunner(unittest.TestCase):
    def _create_dataset(self, root: Path) -> Path:
        dataset = root / "documents"
        dataset.mkdir()
        (dataset / "first.txt").write_text(
            "distributed systems search benchmark", encoding="utf-8"
        )
        (dataset / "second.txt").write_text(
            "local search benchmark document", encoding="utf-8"
        )
        return dataset

    def test_comparison_uses_same_workload_and_skips_missing_workers(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            dataset = self._create_dataset(Path(temp_dir))
            output = Path(temp_dir) / "comparison.csv"
            runner = BenchmarkRunner(process_count=2)
            rows = runner.run_comparison(
                str(dataset),
                queries=["search benchmark"],
                output_path=str(output),
            )

            self.assertEqual(
                [(row["method"], row["phase"]) for row in rows],
                [
                    ("SEQUENTIAL", "INDEXING"),
                    ("SEQUENTIAL", "SEARCH"),
                    ("LOCAL_PARALLEL", "INDEXING"),
                    ("LOCAL_PARALLEL", "SEARCH"),
                    ("DISTRIBUTED", "INDEXING"),
                    ("DISTRIBUTED", "SEARCH"),
                ],
            )
            self.assertEqual(rows[0]["documents_processed"], 2)
            self.assertEqual(rows[2]["documents_processed"], 2)
            self.assertEqual(rows[0]["repetitions"], 5)
            self.assertEqual(rows[0]["warmup_runs"], 1)
            self.assertEqual(len(json.loads(rows[0]["sample_times_sec"])), 5)
            self.assertTrue(rows[3]["query_results_match_sequential"])
            for distributed in rows[4:]:
                self.assertEqual(distributed["status"], "SKIPPED_NO_WORKERS")
                self.assertEqual(distributed["actual_workers"], 0)
                self.assertIsNone(distributed["execution_time_sec"])
                self.assertIsNone(distributed["speedup"])
            self.assertTrue(output.exists())

    def test_scalability_marks_unavailable_counts_without_metrics(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            dataset = self._create_dataset(Path(temp_dir))
            runner = BenchmarkRunner(
                worker_manager=EmptyWorkerManager(),
                process_count=1,
            )
            rows = runner.run_scalability_suite(
                str(dataset),
                queries=["search"],
                worker_variations=(1, 2),
                output_path=str(Path(temp_dir) / "scale.csv"),
            )

            self.assertEqual(len(rows), 4)
            self.assertEqual(
                [row["status"] for row in rows],
                ["SKIPPED_INSUFFICIENT_WORKERS"] * 4,
            )
            self.assertEqual([row["actual_workers"] for row in rows], [0, 0, 0, 0])
            self.assertTrue(all(row["execution_time_sec"] is None for row in rows))

    def test_warmups_are_excluded_and_phase_medians_are_used(self):
        runner = BenchmarkRunner(process_count=1, warmup_runs=1, repetitions=5)
        invocation = {"count": 0}
        indexer_ids = []

        def fake_local_run(documents, queries, mode, baseline_time=None, indexer=None):
            number = invocation["count"]
            invocation["count"] += 1
            indexer_ids.append(id(indexer))
            warmup = number == 0
            return (
                {
                    "method": "SEQUENTIAL",
                    "status": "COMPLETED",
                    "requested_workers": 1,
                    "actual_workers": 1,
                    "documents_processed": len(documents),
                    "matching_documents": 1,
                    "index_time_sec": 90 if warmup else float(number),
                    "search_time_sec": 90 if warmup else float(number * 10),
                    "execution_time_sec": 1.0,
                    "_index_actual_workers": 1,
                    "_index_resources": {
                        "cpu_usage_percent_avg": None,
                        "ram_usage_mb_peak": None,
                    },
                    "_search_resources": {
                        "cpu_usage_percent_avg": None,
                        "ram_usage_mb_peak": None,
                    },
                },
                [{"first"}],
            )

        runner.run_local_method = fake_local_run
        rows = runner.run_local_phase_benchmarks(
            [{"doc_id": "first", "filename": "first.txt", "content": "search"}],
            queries=["search"],
            modes=("sequential",),
        )
        self.assertEqual(invocation["count"], 6)
        self.assertEqual(len(set(indexer_ids)), 1)
        self.assertEqual(rows[0]["execution_time_sec"], 3.0)
        self.assertEqual(rows[1]["execution_time_sec"], 30.0)
        self.assertEqual(json.loads(rows[0]["sample_times_sec"]), [1.0, 2.0, 3.0, 4.0, 5.0])

    def test_speedups_compare_the_same_phase_medians(self):
        runner = BenchmarkRunner(process_count=2, warmup_runs=1, repetitions=5)

        def fake_local_run(documents, queries, mode, baseline_time=None, indexer=None):
            parallel = mode == "parallel"
            return (
                {
                    "method": "LOCAL_PARALLEL" if parallel else "SEQUENTIAL",
                    "status": "COMPLETED",
                    "requested_workers": 2 if parallel else 1,
                    "actual_workers": 2 if parallel else 1,
                    "_index_actual_workers": 2 if parallel else 1,
                    "documents_processed": len(documents),
                    "matching_documents": 1,
                    "index_time_sec": 5.0 if parallel else 10.0,
                    "search_time_sec": 1.0 if parallel else 2.0,
                    "execution_time_sec": 1.0,
                    "search_workers_responded": 1,
                    "search_workers_targeted": 1,
                    "_index_resources": {},
                    "_search_resources": {},
                },
                [{"first"}],
            )

        runner.run_local_method = fake_local_run
        rows = runner.run_local_phase_benchmarks(
            [{"doc_id": "first", "filename": "first.txt", "content": "search"}],
            queries=["search"],
        )
        parallel_index = next(
            row for row in rows
            if row["method"] == "LOCAL_PARALLEL" and row["phase"] == "INDEXING"
        )
        parallel_search = next(
            row for row in rows
            if row["method"] == "LOCAL_PARALLEL" and row["phase"] == "SEARCH"
        )
        self.assertEqual(parallel_index["speedup"], 2.0)
        self.assertEqual(parallel_search["speedup"], 2.0)

    def test_search_worker_mismatch_is_explicit_and_not_ranked_as_speedup(self):
        runner = BenchmarkRunner(
            worker_manager=EmptyWorkerManager(),
            warmup_runs=1,
            repetitions=5,
        )
        invocation = {"count": 0}

        def fake_distributed_run(*args, **kwargs):
            invocation["count"] += 1
            return {
                "status": "PARTIAL_SEARCH",
                "index_status": "COMPLETED",
                "search_status": "PARTIAL_SEARCH",
                "requested_workers": 2,
                "actual_workers": 2,
                "_index_actual_workers": 2,
                "documents_processed": 2,
                "matching_documents": 1,
                "index_time_sec": float(invocation["count"]),
                "search_time_sec": 0.1,
                "search_workers_targeted": 2,
                "search_workers_responded": 1,
                "search_workers_missing": ["W2"],
                "_index_resources": {},
                "_search_resources": {},
                "_query_match_ids": [{"D1"}],
            }

        runner.run_distributed_method = fake_distributed_run
        rows = runner.run_distributed_phase_benchmarks(
            dataset_path="unused",
            documents_count=2,
            queries=["query"],
            worker_ids={"W1", "W2"},
            baseline_index_time=10.0,
            baseline_search_time=1.0,
            reference_matches=[{"D1"}],
            requested_workers=2,
        )
        index_row, search_row = rows
        self.assertEqual(invocation["count"], 6)
        self.assertEqual(index_row["actual_workers"], 2)
        self.assertEqual(search_row["actual_workers"], 1)
        self.assertEqual(search_row["search_workers_responded"], 1)
        self.assertEqual(search_row["search_workers_targeted"], 2)
        self.assertEqual(search_row["search_workers_missing"], "W2")
        self.assertEqual(search_row["status"], "PARTIAL_SEARCH")
        self.assertIsNone(search_row["execution_time_sec"])
        self.assertIsNone(search_row["speedup"])

    def test_distributed_speedups_use_medians_from_matching_phases(self):
        runner = BenchmarkRunner(
            worker_manager=EmptyWorkerManager(),
            warmup_runs=1,
            repetitions=5,
        )
        invocation = {"count": 0}

        def fake_distributed_run(*args, **kwargs):
            invocation["count"] += 1
            number = invocation["count"]
            return {
                "status": "COMPLETED",
                "index_status": "COMPLETED",
                "search_status": "COMPLETED",
                "requested_workers": 2,
                "actual_workers": 2,
                "_index_actual_workers": 2,
                "documents_processed": 2,
                "matching_documents": 1,
                "index_time_sec": 100.0 if number == 1 else float(number - 1),
                "search_time_sec": 100.0 if number == 1 else float((number - 1) * 10),
                "search_workers_targeted": 2,
                "search_workers_responded": 2,
                "search_workers_missing": [],
                "_index_resources": {},
                "_search_resources": {},
                "_query_match_ids": [{"D1"}],
            }

        runner.run_distributed_method = fake_distributed_run
        index_row, search_row = runner.run_distributed_phase_benchmarks(
            dataset_path="unused",
            documents_count=2,
            queries=["query"],
            worker_ids={"W1", "W2"},
            baseline_index_time=10.0,
            baseline_search_time=30.0,
            reference_matches=[{"D1"}],
            requested_workers=2,
        )
        self.assertEqual(index_row["execution_time_sec"], 3.0)
        self.assertEqual(index_row["speedup"], 3.333)
        self.assertEqual(search_row["execution_time_sec"], 30.0)
        self.assertEqual(search_row["speedup"], 1.0)
        self.assertEqual(index_row["parallel_efficiency_percent"], 166.65)
        self.assertEqual(search_row["parallel_efficiency_percent"], 50.0)

    def test_worker_resource_samples_require_a_new_heartbeat(self):
        class ChangingManager:
            heartbeat = {"W1": 1.0, "W2": 1.0}

            def get_all_workers(self):
                return {
                    worker_id: {
                        "worker_id": worker_id,
                        "status": "ONLINE",
                        "last_heartbeat_time": heartbeat,
                        "address": f"127.0.0.1:{5000 if worker_id == 'W1' else 5001}",
                        "metrics": {
                            "cpu_percent": 30 if worker_id == "W1" else 50,
                            "ram_percent": 25 if worker_id == "W1" else 50,
                        },
                        "specs": {"hostname": "same-host", "ram_total_mb": 1000},
                    }
                    for worker_id, heartbeat in self.heartbeat.items()
                }

        manager = ChangingManager()
        runner = BenchmarkRunner(worker_manager=manager)
        provider = runner._worker_resource_provider({"W1", "W2"})
        self.assertEqual(provider(), {})
        self.assertEqual(provider(), {})
        manager.heartbeat["W1"] = 2.0
        self.assertEqual(provider(), {})
        manager.heartbeat["W2"] = 2.0
        self.assertEqual(
            provider(),
            {"cpu_usage_percent": 40.0, "ram_usage_mb": 500.0},
        )

    def test_too_few_repetitions_are_rejected(self):
        with self.assertRaises(ValueError):
            BenchmarkRunner(repetitions=4)

    def test_short_resource_window_omits_cpu_instead_of_reporting_zero(self):
        sampler = _ResourceSampler(
            lambda: {
                "cpu_usage_percent": 42.0,
                "ram_usage_mb": 10.0,
            }
        )
        sampler.start()
        resources = sampler.stop()
        self.assertIsNone(resources["cpu_usage_percent_avg"])
        self.assertEqual(resources["ram_usage_mb_peak"], 10.0)

    def test_query_result_mismatch_suppresses_search_speedup(self):
        runner = BenchmarkRunner(warmup_runs=1, repetitions=5)
        samples = [
            {
                "search_status": "COMPLETED",
                "search_time_sec": 2.0,
                "search_workers_responded": 2,
                "search_workers_targeted": 2,
                "search_workers_missing": [],
                "matching_documents": 1,
                "_search_resources": {},
            }
            for _ in range(5)
        ]
        row = runner._phase_row(
            method="DISTRIBUTED",
            phase="SEARCH",
            samples=samples,
            baseline_time=1.0,
            documents_count=2,
            query_count=1,
            requested_workers=2,
            query_results_match=False,
        )
        self.assertEqual(row["status"], "RESULT_MISMATCH")
        self.assertEqual(row["execution_time_sec"], 2.0)
        self.assertIsNone(row["speedup"])
        self.assertIsNone(row["parallel_efficiency_percent"])


if __name__ == "__main__":
    unittest.main()
