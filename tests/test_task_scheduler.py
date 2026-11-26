"""Unit test untuk TaskScheduler pada Master."""

import threading
import time

from master.task_scheduler import TaskChunk, TaskScheduler
from shared.constants import TaskState


def make_docs(n: int):
    """Helper: buat daftar dokumen palsu sejumlah n."""
    return [{"doc_id": f"DOC{i:03d}", "filename": f"DOC{i:03d}.txt", "content": "test"} for i in range(1, n + 1)]


class TestTaskSchedulerInit:
    def test_initial_state_empty(self):
        """TaskScheduler baru harus memiliki antrean kosong."""
        ts = TaskScheduler()
        assert len(ts.tasks) == 0
        assert len(ts.pending_queue) == 0
        stats = ts.get_task_statistics()
        assert stats["total_tasks"] == 0

    def test_reset_clears_all(self):
        """reset() harus menghapus semua data tugas dan antrean."""
        ts = TaskScheduler()
        ts.create_task(make_docs(5))
        ts.create_task(make_docs(5))
        ts.reset()
        assert len(ts.tasks) == 0
        assert len(ts.pending_queue) == 0
        # Task counter juga direset
        t = ts.create_task(make_docs(1))
        assert t.task_id == "TASK_0001"


class TestTaskCreation:
    def test_create_task_generates_unique_ids(self):
        """Setiap create_task harus menghasilkan task_id yang unik."""
        ts = TaskScheduler()
        ids = {ts.create_task(make_docs(1)).task_id for _ in range(10)}
        assert len(ids) == 10

    def test_create_task_stored_as_pending(self):
        """Task baru harus tersimpan dengan status PENDING."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(5))
        assert task.status == TaskState.PENDING
        assert task.task_id in ts.pending_queue

    def test_create_task_docs_count(self):
        """docs_count harus sesuai dengan jumlah dokumen yang diberikan."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(7))
        assert task.docs_count == 7

    def test_task_id_sequential(self):
        """Task ID harus berurutan: TASK_0001, TASK_0002, dst."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(1))
        t2 = ts.create_task(make_docs(1))
        t3 = ts.create_task(make_docs(1))
        assert t1.task_id == "TASK_0001"
        assert t2.task_id == "TASK_0002"
        assert t3.task_id == "TASK_0003"


class TestTaskQueueOperations:
    def test_get_next_pending_task_returns_first(self):
        """get_next_pending_task harus mengembalikan task PENDING pertama (FIFO)."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(1))
        ts.create_task(make_docs(1))
        result = ts.get_next_pending_task()
        assert result is not None
        assert result.task_id == t1.task_id

    def test_get_next_pending_task_returns_none_when_empty(self):
        """get_next_pending_task harus mengembalikan None saat antrean kosong."""
        ts = TaskScheduler()
        assert ts.get_next_pending_task() is None

    def test_get_next_pending_task_skips_non_pending(self):
        """Jika task berstatus bukan PENDING, get_next_pending_task harus melewatinya."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(1))
        t2 = ts.create_task(make_docs(1))
        # Ambil t1 dan ganti statusnya menjadi non-PENDING secara manual
        # untuk mensimulasikan task yang sudah diambil tetapi ada di queue lama
        ts.assign_task(t1.task_id, "WORKER_01")
        # t2 harus masih bisa diambil
        result = ts.get_next_pending_task()
        assert result is not None
        assert result.task_id == t2.task_id


class TestTaskStatusTransitions:
    def test_assign_task_sets_assigned_status(self):
        """assign_task harus mengubah status menjadi ASSIGNED dan catat worker."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(3))
        success = ts.assign_task(task.task_id, "WORKER_01")
        assert success is True
        updated = ts.get_task(task.task_id)
        assert updated.status == TaskState.ASSIGNED
        assert updated.assigned_worker == "WORKER_01"
        assert updated.assigned_at is not None

    def test_assign_task_invalid_id_returns_false(self):
        """assign_task dengan task_id tidak valid harus mengembalikan False."""
        ts = TaskScheduler()
        result = ts.assign_task("TASK_INVALID", "WORKER_X")
        assert result is False

    def test_mark_task_running(self):
        """mark_task_running harus mengubah status ASSIGNED → RUNNING."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(2))
        ts.assign_task(task.task_id, "WORKER_01")
        result = ts.mark_task_running(
            task.task_id,
            "WORKER_01",
            attempt_id=task.attempt_id,
        )
        assert result is True
        assert ts.get_task(task.task_id).status == TaskState.RUNNING

    def test_mark_task_completed(self):
        """mark_task_completed harus mengubah status menjadi COMPLETED."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(5))
        ts.assign_task(task.task_id, "WORKER_01")
        ts.mark_task_running(
            task.task_id,
            "WORKER_01",
            attempt_id=task.attempt_id,
        )
        result = ts.mark_task_completed(
            task.task_id,
            "WORKER_01",
            {"terms": 100},
            attempt_id=task.attempt_id,
        )
        assert result is True
        updated = ts.get_task(task.task_id)
        assert updated.status == TaskState.COMPLETED
        assert updated.completed_at is not None
        assert updated.result_metadata == {"terms": 100}

    def test_completion_requires_current_worker_and_is_idempotent(self):
        ts = TaskScheduler()
        task = ts.create_task(make_docs(2))
        ts.assign_task(task.task_id, "WORKER_01")

        assert not ts.mark_task_completed(
            task.task_id,
            "WORKER_OLD",
            attempt_id=task.attempt_id,
        )
        assert ts.mark_task_completed(
            task.task_id,
            "WORKER_01",
            attempt_id=task.attempt_id,
        )
        assert not ts.mark_task_completed(
            task.task_id,
            "WORKER_01",
            attempt_id=task.attempt_id,
        )
        assert ts.get_completed_doc_ids() == {"DOC001", "DOC002"}

    def test_mark_task_failed_requeue(self):
        """mark_task_failed dengan requeue=True harus mengembalikan task ke PENDING."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(5))
        ts.assign_task(task.task_id, "WORKER_01")
        ts.mark_task_failed(
            task.task_id,
            error_message="Timeout",
            requeue=True,
            worker_id="WORKER_01",
            attempt_id=task.attempt_id,
        )
        updated = ts.get_task(task.task_id)
        assert updated.status == TaskState.PENDING
        assert updated.retry_count == 1
        # Harus ada di pending_queue lagi
        assert task.task_id in ts.pending_queue

    def test_mark_task_failed_permanent_after_3_retries(self):
        """Setelah 3 retry, task harus menjadi FAILED permanen."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(2))
        ts.assign_task(task.task_id, "WORKER_01")
        for _ in range(3):
            ts.mark_task_failed(
                task.task_id,
                error_message="Error",
                requeue=True,
                worker_id="WORKER_01",
                attempt_id=task.attempt_id,
            )
            # Ambil dari queue dan assign ulang untuk melanjutkan siklus
            next_task = ts.get_next_pending_task()
            if next_task:
                ts.assign_task(next_task.task_id, "WORKER_01")

        # Gagal ke-4 (retry_count sudah 3) → harus FAILED permanen
        ts.mark_task_failed(
            task.task_id,
            error_message="Final Error",
            requeue=True,
            worker_id="WORKER_01",
            attempt_id=task.attempt_id,
        )
        updated = ts.get_task(task.task_id)
        assert updated.status == TaskState.FAILED


class TestWorkerDisconnect:
    def test_handle_worker_disconnect_requeues_assigned_tasks(self):
        """handle_worker_disconnect harus memasukkan kembali task ASSIGNED ke antrean."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(5))
        t2 = ts.create_task(make_docs(5))
        ts.assign_task(t1.task_id, "WORKER_01")
        ts.assign_task(t2.task_id, "WORKER_01")
        ts.get_next_pending_task()  # Kosongkan pending queue
        ts.get_next_pending_task()

        affected = ts.handle_worker_disconnect("WORKER_01")
        assert len(affected) == 2
        assert t1.task_id in affected
        assert t2.task_id in affected
        assert ts.get_task(t1.task_id).status == TaskState.PENDING
        assert ts.get_task(t2.task_id).status == TaskState.PENDING

    def test_handle_worker_disconnect_requeues_running_tasks(self):
        """handle_worker_disconnect harus memasukkan kembali task RUNNING ke antrean."""
        ts = TaskScheduler()
        task = ts.create_task(make_docs(3))
        ts.assign_task(task.task_id, "WORKER_02")
        ts.mark_task_running(
            task.task_id,
            "WORKER_02",
            attempt_id=task.attempt_id,
        )

        affected = ts.handle_worker_disconnect("WORKER_02")
        assert task.task_id in affected
        assert ts.get_task(task.task_id).status == TaskState.PENDING

    def test_handle_worker_disconnect_does_not_affect_other_workers(self):
        """handle_worker_disconnect tidak boleh mempengaruhi task dari Worker lain."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(1))
        t2 = ts.create_task(make_docs(1))
        ts.assign_task(t1.task_id, "WORKER_A")
        ts.assign_task(t2.task_id, "WORKER_B")

        ts.handle_worker_disconnect("WORKER_A")
        # Task WORKER_B tidak boleh berubah
        assert ts.get_task(t2.task_id).status == TaskState.ASSIGNED


class TestTaskStatistics:
    def test_get_task_statistics_counts(self):
        """get_task_statistics harus menghitung status task dengan benar."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(5))  # PENDING
        t2 = ts.create_task(make_docs(3))  # ASSIGNED
        t3 = ts.create_task(make_docs(7))  # RUNNING
        t4 = ts.create_task(make_docs(10))  # COMPLETED

        ts.assign_task(t2.task_id, "W1")
        ts.assign_task(t3.task_id, "W1")
        ts.mark_task_running(
            t3.task_id,
            "W1",
            attempt_id=t3.attempt_id,
        )
        ts.assign_task(t4.task_id, "W2")
        ts.mark_task_completed(t4.task_id, "W2", attempt_id=t4.attempt_id)

        stats = ts.get_task_statistics()
        assert stats["total_tasks"] == 4
        assert stats["pending_tasks"] == 1
        assert stats["assigned_tasks"] == 1
        assert stats["running_tasks"] == 1
        assert stats["completed_tasks"] == 1
        assert stats["total_docs"] == 25
        assert stats["processed_docs"] == 10

    def test_get_worker_task_summary(self):
        """get_worker_task_summary harus merekap statistik per Worker."""
        ts = TaskScheduler()
        t1 = ts.create_task(make_docs(5))
        t2 = ts.create_task(make_docs(5))
        ts.assign_task(t1.task_id, "W_A")
        ts.assign_task(t2.task_id, "W_A")
        ts.mark_task_completed(t1.task_id, "W_A", attempt_id=t1.attempt_id)
        ts.mark_task_failed(
            t2.task_id,
            "Error",
            requeue=False,
            worker_id="W_A",
            attempt_id=t2.attempt_id,
        )

        summary = ts.get_worker_task_summary()
        assert "W_A" in summary
        assert summary["W_A"]["completed_tasks"] == 1
        assert summary["W_A"]["failed_tasks"] == 1
        assert summary["W_A"]["docs_processed"] == 5


class TestThreadSafety:
    def test_concurrent_task_creation(self):
        """Pembuatan task secara bersamaan harus menghasilkan ID yang unik."""
        ts = TaskScheduler()
        created_ids = []
        lock = threading.Lock()

        def create_many():
            for _ in range(20):
                task = ts.create_task(make_docs(1))
                with lock:
                    created_ids.append(task.task_id)

        threads = [threading.Thread(target=create_many) for _ in range(5)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        assert len(created_ids) == 100
        # Semua ID harus unik
        assert len(set(created_ids)) == 100
