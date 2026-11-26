"""Unit test untuk IndexCoordinator pada Master.

Test ini hanya menguji logika load/decompose/stats tanpa TCP.
WorkerManager di-mock sehingga tidak ada koneksi jaringan yang dibutuhkan.
"""

import os
import tempfile
from pathlib import Path
from typing import Any, Dict
from unittest.mock import MagicMock

from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from shared.constants import TaskState


def make_config():
    return MasterConfig(MASTER_HOST="127.0.0.1", MASTER_PORT=19999)


def make_mock_worker_manager():
    """Membuat mock WorkerManager yang tidak memerlukan koneksi TCP."""
    mock = MagicMock()
    mock.get_all_workers.return_value = {}
    mock.send_to_worker.return_value = True
    # Atribut callback — IndexCoordinator akan mengisinya
    mock.on_task_result_callback = None
    mock.on_task_error_callback = None
    mock.on_worker_offline_callback = None
    return mock


def make_coordinator(tmp_dir=None):
    cfg = make_config()
    wm = make_mock_worker_manager()
    ts = TaskScheduler(config=cfg)
    lb = DynamicLoadBalancer()
    coord = IndexCoordinator(config=cfg, worker_manager=wm, task_scheduler=ts, load_balancer=lb)
    return coord, wm, ts, lb


def populate_tmp_dir(tmp_dir: str, count: int, prefix="DOC"):
    """Membuat file TXT dummy di direktori sementara."""
    created = []
    for i in range(1, count + 1):
        fname = f"{prefix}{i:03d}.txt"
        fpath = os.path.join(tmp_dir, fname)
        with open(fpath, "w", encoding="utf-8") as f:
            f.write(f"Ini dokumen nomor {i}. Konten unik: id={i}.")
        created.append(fpath)
    return created


# ---------------------------------------------------------------------------
# Test: load_dataset
# ---------------------------------------------------------------------------

class TestLoadDataset:
    def test_load_all_txt_files(self):
        """load_dataset harus memuat semua file .txt dari folder."""
        with tempfile.TemporaryDirectory() as tmp:
            populate_tmp_dir(tmp, 10)
            coord, _, _, _ = make_coordinator()
            docs = coord.load_dataset(tmp)
            assert len(docs) == 10

    def test_loaded_docs_have_required_fields(self):
        """Setiap dokumen harus memiliki field doc_id, filename, dan content."""
        with tempfile.TemporaryDirectory() as tmp:
            populate_tmp_dir(tmp, 3)
            coord, _, _, _ = make_coordinator()
            docs = coord.load_dataset(tmp)
            for doc in docs:
                assert "doc_id" in doc
                assert "filename" in doc
                assert "content" in doc

    def test_no_duplicate_doc_ids(self):
        """Tidak boleh ada doc_id duplikat dalam satu pemuatan."""
        with tempfile.TemporaryDirectory() as tmp:
            populate_tmp_dir(tmp, 20)
            coord, _, _, _ = make_coordinator()
            docs = coord.load_dataset(tmp)
            ids = [d["doc_id"] for d in docs]
            assert len(ids) == len(set(ids))

    def test_skip_duplicate_doc_on_second_call(self):
        """Pemanggilan load_dataset kedua tidak boleh memuat ulang doc_id yang sama."""
        with tempfile.TemporaryDirectory() as tmp:
            populate_tmp_dir(tmp, 5)
            coord, _, _, _ = make_coordinator()
            docs1 = coord.load_dataset(tmp)
            docs2 = coord.load_dataset(tmp)
            # Semua sudah ada di indexed_doc_ids → tidak ada yang dimuat ulang
            assert len(docs2) == 0
            assert len(coord.indexed_doc_ids) == 5

    def test_load_dataset_empty_folder(self):
        """Folder kosong harus mengembalikan list kosong tanpa error."""
        with tempfile.TemporaryDirectory() as tmp:
            coord, _, _, _ = make_coordinator()
            docs = coord.load_dataset(tmp)
            assert docs == []

    def test_load_dataset_nonexistent_path(self):
        """Path yang tidak ada harus mengembalikan list kosong tanpa exception."""
        coord, _, _, _ = make_coordinator()
        docs = coord.load_dataset("/path/yang/tidak/ada/sama/sekali")
        assert docs == []

    def test_ignores_non_txt_files(self):
        """File selain .txt harus diabaikan."""
        with tempfile.TemporaryDirectory() as tmp:
            # 3 file txt
            populate_tmp_dir(tmp, 3)
            # 2 file non-txt
            with open(os.path.join(tmp, "readme.md"), "w") as f:
                f.write("readme")
            with open(os.path.join(tmp, "config.json"), "w") as f:
                f.write("{}")
            coord, _, _, _ = make_coordinator()
            docs = coord.load_dataset(tmp)
            assert len(docs) == 3


# ---------------------------------------------------------------------------
# Test: decompose_into_tasks
# ---------------------------------------------------------------------------

class TestDecomposeIntoTasks:
    def test_20_docs_batch10_creates_2_tasks(self):
        """20 dokumen dengan batch_size=10 harus menghasilkan 2 task."""
        coord, _, ts, _ = make_coordinator()
        docs = [{"doc_id": f"D{i}", "filename": f"D{i}.txt", "content": "x"} for i in range(20)]
        count = coord.decompose_into_tasks(docs, batch_size=10)
        assert count == 2
        stats = ts.get_task_statistics()
        assert stats["total_tasks"] == 2
        assert stats["pending_tasks"] == 2

    def test_20_docs_batch7_creates_3_tasks(self):
        """20 dokumen dengan batch_size=7 → 7+7+6 → 3 task."""
        coord, _, ts, _ = make_coordinator()
        docs = [{"doc_id": f"D{i}", "filename": f"D{i}.txt", "content": "x"} for i in range(20)]
        count = coord.decompose_into_tasks(docs, batch_size=7)
        assert count == 3  # ceil(20/7) = 3

    def test_5_docs_batch10_creates_1_task(self):
        """5 dokumen dengan batch_size=10 harus menghasilkan 1 task."""
        coord, _, ts, _ = make_coordinator()
        docs = [{"doc_id": f"D{i}", "filename": f"D{i}.txt", "content": "x"} for i in range(5)]
        count = coord.decompose_into_tasks(docs, batch_size=10)
        assert count == 1

    def test_empty_docs_returns_zero(self):
        """Daftar dokumen kosong harus mengembalikan 0 task."""
        coord, _, ts, _ = make_coordinator()
        count = coord.decompose_into_tasks([], batch_size=10)
        assert count == 0

    def test_all_task_ids_are_unique(self):
        """Semua task yang dibuat harus memiliki ID yang unik."""
        coord, _, ts, _ = make_coordinator()
        docs = [{"doc_id": f"D{i}", "filename": f"D{i}.txt", "content": "x"} for i in range(20)]
        coord.decompose_into_tasks(docs, batch_size=5)
        all_ids = list(ts.tasks.keys())
        assert len(all_ids) == len(set(all_ids))

    def test_total_docs_preserved_across_batches(self):
        """Jumlah total dokumen dalam semua task harus sama dengan input."""
        coord, _, ts, _ = make_coordinator()
        docs = [{"doc_id": f"D{i}", "filename": f"D{i}.txt", "content": "x"} for i in range(17)]
        coord.decompose_into_tasks(docs, batch_size=5)
        total = sum(task.docs_count for task in ts.tasks.values())
        assert total == 17


# ---------------------------------------------------------------------------
# Test: get_progress_percent dan get_session_stats
# ---------------------------------------------------------------------------

class TestSessionProgress:
    def test_progress_zero_when_no_tasks(self):
        """Tanpa task, persentase harus 0.0."""
        coord, _, ts, _ = make_coordinator()
        assert coord.get_progress_percent() == 0.0

    def test_progress_increases_with_completion(self):
        """Progres harus meningkat setiap kali task diselesaikan."""
        coord, _, ts, _ = make_coordinator()
        docs = [{"doc_id": f"D{i}", "filename": f"D{i}.txt", "content": "x"} for i in range(20)]
        coord.decompose_into_tasks(docs, batch_size=10)

        assert coord.get_progress_percent() == 0.0

        # Selesaikan task pertama
        all_ids = list(ts.tasks.keys())
        ts.assign_task(all_ids[0], "W1")
        ts.mark_task_completed(
            all_ids[0],
            "W1",
            attempt_id=ts.get_task(all_ids[0]).attempt_id,
        )
        assert coord.get_progress_percent() == 50.0

        # Selesaikan task kedua
        ts.assign_task(all_ids[1], "W1")
        ts.mark_task_completed(
            all_ids[1],
            "W1",
            attempt_id=ts.get_task(all_ids[1]).attempt_id,
        )
        assert coord.get_progress_percent() == 100.0

    def test_get_session_stats_has_required_fields(self):
        """get_session_stats harus memiliki field is_indexing, progress_percent, elapsed_time_sec."""
        coord, _, ts, _ = make_coordinator()
        stats = coord.get_session_stats()
        assert "is_indexing" in stats
        assert "progress_percent" in stats
        assert "elapsed_time_sec" in stats
        assert "total_tasks" in stats
        assert "total_docs" in stats


# ---------------------------------------------------------------------------
# Test: callback registration
# ---------------------------------------------------------------------------

class TestCallbackRegistration:
    def test_callbacks_registered_on_init(self):
        """IndexCoordinator harus mendaftarkan callback ke WorkerManager pada saat init."""
        coord, wm, _, _ = make_coordinator()
        # on_task_result_callback, on_task_error_callback, on_worker_offline_callback
        assert wm.on_task_result_callback == coord._handle_task_result
        assert wm.on_task_error_callback == coord._handle_task_error
        assert wm.on_worker_offline_callback == coord._handle_worker_offline

    def test_handle_task_result_marks_completed(self):
        """_handle_task_result harus memanggil mark_task_completed pada TaskScheduler."""
        coord, _, ts, lb = make_coordinator()
        docs = [{"doc_id": "D1", "filename": "D1.txt", "content": "x"}]
        task = ts.create_task(docs)
        ts.assign_task(task.task_id, "W1")

        payload = {
            "task_id": task.task_id,
            "docs_count": 1,
            "duration_sec": 1.5,
            "terms_indexed": 10,
            "attempt_id": task.attempt_id,
        }
        coord._handle_task_result("W1", payload)
        assert ts.get_task(task.task_id).status == TaskState.COMPLETED

    def test_invalid_result_is_requeued_instead_of_counted_as_complete(self):
        coord, _, ts, _ = make_coordinator()
        task = ts.create_task([{"doc_id": "D1", "filename": "D1.txt", "content": "x"}])
        ts.assign_task(task.task_id, "W1")

        coord._handle_task_result(
            "W1",
            {
                "task_id": task.task_id,
                "attempt_id": task.attempt_id,
                "docs_count": 0,
                "status": "COMPLETED",
            },
        )

        assert ts.get_task(task.task_id).status == TaskState.PENDING
        assert ts.get_completed_doc_ids() == set()

    def test_handle_task_error_requeues_task(self):
        """_handle_task_error harus memanggil mark_task_failed pada TaskScheduler."""
        coord, _, ts, _ = make_coordinator()
        task = ts.create_task([{"doc_id": "D1", "filename": "D1.txt", "content": "x"}])
        ts.assign_task(task.task_id, "W1")

        payload = {
            "task_id": task.task_id,
            "attempt_id": task.attempt_id,
            "error": "Timeout",
        }
        coord._handle_task_error("W1", payload)
        # Setelah 1 kegagalan dengan requeue=True, harus kembali PENDING
        assert ts.get_task(task.task_id).status == TaskState.PENDING

    def test_progress_from_assigned_worker_marks_task_running(self):
        coord, _, ts, _ = make_coordinator()
        task = ts.create_task([{"doc_id": "D1", "filename": "D1.txt", "content": "x"}])
        ts.assign_task(task.task_id, "W1")

        coord._handle_task_progress(
            "W1",
            {
                "task_id": task.task_id,
                "attempt_id": task.attempt_id,
                "processed_documents": 0,
                "total_documents": 1,
                "progress_percentage": 0.0,
            },
        )

        assert ts.get_task(task.task_id).status == TaskState.RUNNING

    def test_handle_worker_offline_requeues_tasks(self):
        """_handle_worker_offline harus memanggil handle_worker_disconnect."""
        coord, _, ts, _ = make_coordinator()
        task = ts.create_task([{"doc_id": "D1", "filename": "D1.txt", "content": "x"}])
        ts.assign_task(task.task_id, "WORKER_X")

        coord._handle_worker_offline("WORKER_X")
        assert ts.get_task(task.task_id).status == TaskState.PENDING
