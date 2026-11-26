"""Checks that the Master and Worker can be configured and launched separately."""

import subprocess
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.main import parse_arguments as parse_master_arguments
from shared.constants import DEFAULT_MASTER_HOST, DEFAULT_MASTER_PORT
from worker.config import WorkerConfig
from worker.indexer import LocalIndexer
from worker.main import parse_arguments


PROJECT_ROOT = Path(__file__).resolve().parents[1]


def test_master_entrypoint_imports_without_worker_package(tmp_path):
    script = f"""
import sys
from importlib.abc import MetaPathFinder
sys.path.insert(0, {str(PROJECT_ROOT)!r})
class BlockWorkerImports(MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "worker" or fullname.startswith("worker."):
            raise ModuleNotFoundError("Worker package is not deployed")
sys.meta_path.insert(0, BlockWorkerImports())
import master.main
assert not any(name == "worker" or name.startswith("worker.") for name in sys.modules)
"""
    subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )


def test_worker_entrypoint_imports_without_master_package(tmp_path):
    script = f"""
import sys
from importlib.abc import MetaPathFinder
sys.path.insert(0, {str(PROJECT_ROOT)!r})
class BlockMasterImports(MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        if fullname == "master" or fullname.startswith("master."):
            raise ModuleNotFoundError("Master package is not deployed")
sys.meta_path.insert(0, BlockMasterImports())
import worker.main
assert not any(name == "master" or name.startswith("master.") for name in sys.modules)
"""
    subprocess.run(
        [sys.executable, "-c", script],
        cwd=tmp_path,
        check=True,
        capture_output=True,
        text=True,
    )


def test_worker_relative_data_paths_are_independent_of_current_directory(
    tmp_path,
    monkeypatch,
):
    monkeypatch.chdir(tmp_path)
    config = WorkerConfig(
        WORKER_ID="WORKER_PATH_TEST",
        LOCAL_DATASET_PATH="node-data/documents",
        LOCAL_INDEX_PATH="node-data/indexes",
    )

    assert Path(config.LOCAL_DATASET_PATH) == (
        PROJECT_ROOT / "node-data" / "documents" / "WORKER_PATH_TEST"
    ).resolve()
    assert Path(config.LOCAL_INDEX_PATH) == (
        PROJECT_ROOT / "node-data" / "indexes" / "WORKER_PATH_TEST"
    ).resolve()


def test_default_worker_index_path_is_independent_of_current_directory(
    tmp_path,
    monkeypatch,
):
    monkeypatch.chdir(tmp_path)

    indexer = LocalIndexer()

    assert indexer.storage_dir == (PROJECT_ROOT / "indexes").resolve()


def test_worker_cli_uses_environment_for_worker_and_master_settings(monkeypatch):
    monkeypatch.setenv("WORKER_ID", "WORKER_ENV_09")
    monkeypatch.setenv("MASTER_HOST", "192.168.137.1")
    monkeypatch.setenv("MASTER_PORT", "5555")
    monkeypatch.setenv("MAX_PROCESSES", "2")

    config = parse_arguments([])

    assert config.WORKER_ID == "WORKER_ENV_09"
    assert config.MASTER_HOST == "192.168.137.1"
    assert config.MASTER_PORT == 5555
    assert config.MAX_PROCESSES == 2


def test_worker_cli_requires_a_non_local_master_address(monkeypatch):
    monkeypatch.delenv("WORKER_ID", raising=False)
    monkeypatch.delenv("MASTER_HOST", raising=False)

    with pytest.raises(SystemExit):
        parse_arguments(["--worker-id", "WORKER_TEST"])


def test_master_dataset_path_is_independent_of_current_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    coordinator = IndexCoordinator(
        config=MasterConfig(),
        worker_manager=MagicMock(),
        task_scheduler=MagicMock(),
        load_balancer=MagicMock(),
    )

    documents = coordinator.load_dataset("dataset/documents")

    assert len(documents) == len(list((PROJECT_ROOT / "dataset" / "documents").glob("*.txt")))


def test_master_cli_uses_environment_network_settings(monkeypatch):
    monkeypatch.setenv("MASTER_HOST", "0.0.0.0")
    monkeypatch.setenv("MASTER_PORT", "5555")
    monkeypatch.setenv("EXPECTED_WORKERS", "9")

    config = parse_master_arguments([])

    assert config.MASTER_HOST == "0.0.0.0"
    assert config.MASTER_PORT == 5555
    assert config.EXPECTED_WORKERS == 9


def test_master_defaults_to_all_interfaces_and_default_port(monkeypatch):
    monkeypatch.delenv("MASTER_HOST", raising=False)
    monkeypatch.delenv("MASTER_PORT", raising=False)

    config = parse_master_arguments([])

    assert config.MASTER_HOST == DEFAULT_MASTER_HOST
    assert config.MASTER_PORT == DEFAULT_MASTER_PORT
