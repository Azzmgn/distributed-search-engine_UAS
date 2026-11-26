"""Scalability benchmark adapter for the active Master runtime."""

import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from benchmarks.runner import (
    BenchmarkRunner,
    DEFAULT_QUERIES,
    DEFAULT_SCALABILITY_WORKERS,
)


def run_scalability_suite(
    worker_variations: Sequence[int] = DEFAULT_SCALABILITY_WORKERS,
    benchmark_runner: Optional[BenchmarkRunner] = None,
    corpus_path: str = "dataset/documents",
    queries: Sequence[str] = DEFAULT_QUERIES,
    output_filepath: str = "benchmarks/scalability_results.csv",
) -> List[Dict[str, Any]]:
    """Run only for worker counts that are actually ONLINE."""
    if benchmark_runner is None:
        raise RuntimeError(
            "Scalability benchmark requires a live Master; use the Master CLI "
            "command 'scalability'."
        )
    return benchmark_runner.run_scalability_suite(
        dataset_path=corpus_path,
        queries=queries,
        worker_variations=worker_variations,
        output_path=output_filepath,
    )


if __name__ == "__main__":
    print(
        "Connect the Workers and run 'scalability' inside the Master CLI. "
        "Unavailable worker counts are recorded as skipped."
    )
