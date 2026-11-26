"""Compare sequential and local multiprocessing on identical inputs."""

import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from benchmarks.runner import BenchmarkRunner, DEFAULT_QUERIES


def load_corpus(corpus_dir: str = "dataset/documents") -> List[Dict[str, str]]:
    """Load every TXT document in stable filename order."""
    return BenchmarkRunner.load_documents(corpus_dir)


def run_benchmark(
    multiplier: int = 1,
    corpus_dir: str = "dataset/documents",
    queries: Optional[List[str]] = None,
    output_filepath: Optional[str] = None,
) -> List[Dict[str, Any]]:
    """Run repeated sequential/parallel index and search phases on one workload."""
    if multiplier < 1:
        raise ValueError("multiplier must be at least one.")

    source_documents = load_corpus(corpus_dir)
    documents = []
    for duplicate in range(multiplier):
        for document in source_documents:
            doc_id = (
                document["doc_id"]
                if duplicate == 0
                else f"{document['doc_id']}_dup{duplicate}"
            )
            documents.append(
                {
                    **document,
                    "doc_id": doc_id,
                    "filename": f"{doc_id}.txt",
                }
            )

    query_workload = queries or list(DEFAULT_QUERIES)
    runner = BenchmarkRunner()
    rows = runner.run_local_phase_benchmarks(
        documents,
        query_workload,
        modes=("sequential", "parallel"),
    )
    output = output_filepath or f"benchmarks/local_parallel_{len(documents)}.csv"
    BenchmarkRunner.save_and_print(rows, output)
    return rows


if __name__ == "__main__":
    run_benchmark(multiplier=1)
    run_benchmark(multiplier=10)
