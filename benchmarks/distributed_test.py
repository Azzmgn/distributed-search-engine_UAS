"""Distributed benchmark adapter for a live Master/Worker runtime."""

import sys
from pathlib import Path
from typing import Any, Dict, Optional, Sequence

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from benchmarks.runner import BenchmarkRunner, DEFAULT_QUERIES


def run_distributed_test(
    active_workers: int,
    benchmark_runner: Optional[BenchmarkRunner] = None,
    corpus_path: str = "dataset/documents",
    queries: Sequence[str] = DEFAULT_QUERIES,
    output_filepath: str = "benchmarks/distributed_results.csv",
) -> Dict[str, Any]:
    """Run only when connected to the real Master and requested Workers."""
    if benchmark_runner is None:
        raise RuntimeError(
            "Distributed benchmark requires a live Master; use Master CLI command "
            "'benchmark' or 'scalability'."
        )
    documents = benchmark_runner.load_documents(corpus_path)
    worker_ids = benchmark_runner.select_online_workers(active_workers) or set()
    clean_queries = benchmark_runner._validate_queries(queries)
    baseline_rows = benchmark_runner.run_local_phase_benchmarks(
        documents,
        clean_queries,
        modes=("sequential",),
    )
    index_baseline = next(
        row["execution_time_sec"] if row["status"] == "COMPLETED" else None
        for row in baseline_rows
        if row["phase"] == "INDEXING"
    )
    search_baseline = next(
        row["execution_time_sec"] if row["status"] == "COMPLETED" else None
        for row in baseline_rows
        if row["phase"] == "SEARCH"
    )
    reference_matches = next(
        row.get("_reference_matches")
        for row in baseline_rows
        if row["phase"] == "SEARCH"
    )
    rows = benchmark_runner.run_distributed_phase_benchmarks(
        dataset_path=corpus_path,
        documents_count=len(documents),
        queries=clean_queries,
        worker_ids=worker_ids,
        baseline_index_time=index_baseline,
        baseline_search_time=search_baseline,
        reference_matches=reference_matches,
        requested_workers=active_workers,
    )
    BenchmarkRunner.save_and_print(rows, output_filepath)
    return {"phases": rows}


if __name__ == "__main__":
    print(
        "Connect the Workers and run 'benchmark' or 'scalability' "
        "inside the Master CLI."
    )
