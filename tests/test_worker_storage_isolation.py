"""Tests for per-Worker document and index storage in one shared package."""

from pathlib import Path
from unittest.mock import MagicMock

from worker.config import WorkerConfig
from worker.indexer import LocalIndexer
from worker.main import handle_index_task
from worker.parallel_processor import ParallelProcessor
from worker.search_engine import LocalSearchEngine


def _index_worker(config, content):
    indexer = LocalIndexer(config)
    client = MagicMock()
    client.generation_id = f"generation-{config.WORKER_ID}"
    handle_index_task(
        {
            "task_id": f"TASK_{config.WORKER_ID}",
            "attempt_id": f"attempt-{config.WORKER_ID}",
            "generation_id": client.generation_id,
            "documents": [
                {
                    "doc_id": "SHARED_DOC_ID",
                    "filename": "shared.txt",
                    "content": content,
                }
            ],
        },
        config,
        client,
        indexer,
        ParallelProcessor(config),
    )
    return indexer


def test_workers_with_distinct_ids_do_not_share_documents_or_indexes(tmp_path):
    documents_root = tmp_path / "dataset" / "documents"
    indexes_root = tmp_path / "indexes"
    worker_one = WorkerConfig(
        WORKER_ID="WORKER_01",
        LOCAL_DATASET_PATH=str(documents_root),
        LOCAL_INDEX_PATH=str(indexes_root),
        MAX_PROCESSES=1,
    )
    worker_two = WorkerConfig(
        WORKER_ID="WORKER_02",
        LOCAL_DATASET_PATH=str(documents_root),
        LOCAL_INDEX_PATH=str(indexes_root),
        MAX_PROCESSES=1,
    )

    indexer_one = _index_worker(worker_one, "apricot worker evidence")
    indexer_two = _index_worker(worker_two, "blueberry worker evidence")

    document_one = Path(worker_one.LOCAL_DATASET_PATH) / "shared.txt"
    document_two = Path(worker_two.LOCAL_DATASET_PATH) / "shared.txt"
    index_path_one = indexer_one.get_default_index_filepath()
    index_path_two = indexer_two.get_default_index_filepath()

    assert worker_one.LOCAL_DATASET_PATH == str(documents_root / "WORKER_01")
    assert worker_two.LOCAL_DATASET_PATH == str(documents_root / "WORKER_02")
    assert worker_one.LOCAL_INDEX_PATH == str(indexes_root / "WORKER_01")
    assert worker_two.LOCAL_INDEX_PATH == str(indexes_root / "WORKER_02")
    assert document_one.read_text(encoding="utf-8") == "apricot worker evidence"
    assert document_two.read_text(encoding="utf-8") == "blueberry worker evidence"
    assert index_path_one != index_path_two
    assert index_path_one.is_file()
    assert index_path_two.is_file()

    loaded_one = LocalIndexer(worker_one)
    loaded_two = LocalIndexer(worker_two)
    assert loaded_one.load_from_disk()
    assert loaded_two.load_from_disk()
    assert LocalSearchEngine(loaded_one).search_query("apricot")[0]["doc_id"] == "SHARED_DOC_ID"
    assert LocalSearchEngine(loaded_two).search_query("blueberry")[0]["doc_id"] == "SHARED_DOC_ID"
    assert LocalSearchEngine(loaded_one).search_query("blueberry") == []
    assert LocalSearchEngine(loaded_two).search_query("apricot") == []


def test_worker_launcher_forwards_cli_args_and_keeps_interactive_mode():
    package_root = Path(__file__).resolve().parents[1] / "deployment" / "worker_package"
    launcher = (package_root / "start_worker.bat").read_text(encoding="utf-8")

    assert 'if not "%~1"=="" (' in launcher
    assert r"worker\main.py %*" in launcher
    assert "set /p" in launcher


def test_worker_env_example_requires_master_host_and_notes_local_simulation():
    package_root = Path(__file__).resolve().parents[1] / "deployment" / "worker_package"
    example = (package_root / ".env.example").read_text(encoding="utf-8")

    assert "\nMASTER_HOST=\n" in example
    assert "127.0.0.1 only when simulating" in example
