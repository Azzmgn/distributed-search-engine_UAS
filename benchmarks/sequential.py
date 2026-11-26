"""Sequential single-process baseline for the shared indexing/query workload."""

import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from benchmarks.runner import BenchmarkRunner, DEFAULT_QUERIES


def run_sequential_benchmark(
    corpus_path: str = "dataset/documents",
    queries: Optional[List[str]] = None,
    output_filepath: str = "benchmarks/sequential_results.csv",
) -> Dict[str, Any]:
    """Run repeated sequential indexing and search phases and save their medians."""
    runner = BenchmarkRunner(process_count=1)
    documents = runner.load_documents(corpus_path)
    rows = runner.run_local_phase_benchmarks(
        documents,
        queries or DEFAULT_QUERIES,
        modes=("sequential",),
    )
    BenchmarkRunner.save_and_print(rows, output_filepath)
    return {
        "T_1": next(
            row["execution_time_sec"]
            for row in rows
            if row["phase"] == "INDEXING"
        ),
        **{row["phase"].lower(): row for row in rows},
    }


if __name__ == "__main__":
    run_sequential_benchmark()
