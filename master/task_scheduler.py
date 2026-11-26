"""Penjadwal dan dekomposer tugas (Task Scheduler) pada Master.

Tanggung Jawab:
- Membuat dan mengelola unit tugas pemrosesan dokumen (TaskChunk) dengan ID unik.
- Mengelola siklus hidup status tugas: PENDING, ASSIGNED, RUNNING, COMPLETED, FAILED.
- Mencatat Worker ID yang menerima tugas, waktu pengiriman, dan waktu penyelesaian.
- Menyediakan antrean tugas thread-safe untuk konkurensi multi-worker.
- Menangani pemulihan tugas (re-queue) saat Worker terputus atau mengalami kegagalan.
"""

import threading
import time
import uuid
import math
from typing import Any, Callable, Dict, List, Optional

from shared.constants import TaskState
from shared.logger import setup_logger
from master.config import MasterConfig

logger = setup_logger("TaskScheduler")


class TaskChunk:
    """Representasi satu unit tugas pemrosesan kumpulan dokumen."""

    def __init__(self, task_id: str, documents: List[Dict[str, Any]]):
        self.task_id = task_id
        self.documents = documents
        self.docs_count = len(documents)
        self.status = TaskState.PENDING
        self.assigned_worker: Optional[str] = None
        self.assigned_generation_id: Optional[str] = None
        self.attempt_id: Optional[str] = None
        self.created_at = time.time()
        self.assigned_at: Optional[float] = None
        self.running_at: Optional[float] = None
        self.last_progress_at: Optional[float] = None
        self.processed_documents = 0
        self.progress_percentage = 0.0
        self.completed_at: Optional[float] = None
        self.retry_count = 0
        self.result_metadata: Dict[str, Any] = {}
        self.error_message: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        """Mengonversi metadata task menjadi dictionary."""
        duration = (
            round(self.completed_at - self.assigned_at, 4)
            if self.completed_at is not None and self.assigned_at is not None
            else 0.0
        )
        return {
            "task_id": self.task_id,
            "docs_count": self.docs_count,
            "status": self.status,
            "assigned_worker": self.assigned_worker,
            "assigned_generation_id": self.assigned_generation_id,
            "attempt_id": self.attempt_id,
            "created_at": self.created_at,
            "assigned_at": self.assigned_at,
            "running_at": self.running_at,
            "last_progress_at": self.last_progress_at,
            "processed_documents": self.processed_documents,
            "total_documents": self.docs_count,
            "progress_percentage": self.progress_percentage,
            "completed_at": self.completed_at,
            "duration_sec": duration,
            "retry_count": self.retry_count,
            "result_metadata": self.result_metadata,
            "error_message": self.error_message,
        }


class TaskScheduler:
    """Mengelola antrean dan status pemrosesan seluruh chunk tugas dokumen secara thread-safe."""

    def __init__(
        self,
        config: Optional[MasterConfig] = None,
        clock: Optional[Callable[[], float]] = None,
    ):
        self.config = config
        self._clock = clock or time.monotonic
        self.tasks: Dict[str, TaskChunk] = {}
        self.pending_queue: List[str] = []
        self.completed_doc_ids: set[str] = set()
        self._task_counter = 0
        self.lock = threading.Lock()

    def generate_task_id(self) -> str:
        """Menghasilkan ID tugas unik berurutan."""
        self._task_counter += 1
        return f"TASK_{self._task_counter:04d}"

    def create_task(self, documents: List[Dict[str, Any]]) -> TaskChunk:
        """Membuat task baru berisi kumpulan dokumen dan memasukkannya ke antrean PENDING."""
        with self.lock:
            task_id = self.generate_task_id()
            task = TaskChunk(task_id=task_id, documents=documents)
            self.tasks[task_id] = task
            self.pending_queue.append(task_id)
            logger.debug(f"Task '{task_id}' dibuat dengan {len(documents)} dokumen (Status: PENDING).")
            return task

    def get_next_pending_task(self) -> Optional[TaskChunk]:
        """Mengambil tugas PENDING berikutnya dari antrean."""
        with self.lock:
            while self.pending_queue:
                task_id = self.pending_queue.pop(0)
                task = self.tasks.get(task_id)
                if task and task.status == TaskState.PENDING:
                    return task
            return None

    def assign_task(
        self,
        task_id: str,
        worker_id: str,
        generation_id: Optional[str] = None,
    ) -> bool:
        """Menandai tugas dialokasikan kepada Worker tertentu."""
        with self.lock:
            task = self.tasks.get(task_id)
            if not task or task.status != TaskState.PENDING:
                logger.error(f"Gagal assign: Task '{task_id}' tidak ditemukan.")
                return False

            task.status = TaskState.ASSIGNED
            task.assigned_worker = worker_id
            task.assigned_generation_id = generation_id
            task.attempt_id = uuid.uuid4().hex
            task.assigned_at = self._clock()
            task.running_at = None
            task.last_progress_at = None
            task.processed_documents = 0
            task.progress_percentage = 0.0
            task.completed_at = None
            logger.info(f"Task '{task_id}' ({task.docs_count} dokumen) dialokasikan ke Worker '{worker_id}'.")
            return True

    def mark_task_running(
        self,
        task_id: str,
        worker_id: Optional[str] = None,
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> bool:
        """Menandai tugas sedang aktif diproses oleh Worker."""
        with self.lock:
            task = self.tasks.get(task_id)
            if (
                task
                and task.status == TaskState.ASSIGNED
                and task.assigned_worker == worker_id
                and task.assigned_generation_id == generation_id
                and task.attempt_id == attempt_id
            ):
                task.status = TaskState.RUNNING
                now = self._clock()
                task.running_at = now
                task.last_progress_at = now
                return True
            return False

    def record_task_progress(
        self,
        task_id: str,
        worker_id: str,
        generation_id: Optional[str],
        attempt_id: Optional[str],
        processed_documents: Any,
        total_documents: Any,
        progress_percentage: Any,
    ) -> bool:
        """Record monotonic progress only for the current attempt."""
        if (
            type(processed_documents) is not int
            or type(total_documents) is not int
            or not isinstance(progress_percentage, (int, float))
            or isinstance(progress_percentage, bool)
            or not math.isfinite(float(progress_percentage))
        ):
            return False

        with self.lock:
            task = self.tasks.get(task_id)
            if (
                not task
                or task.status not in (TaskState.ASSIGNED, TaskState.RUNNING)
                or task.assigned_worker != worker_id
                or task.assigned_generation_id != generation_id
                or task.attempt_id != attempt_id
                or not attempt_id
                or total_documents != task.docs_count
                or processed_documents < 0
                or processed_documents > total_documents
            ):
                return False

            expected_percentage = (
                100.0 * processed_documents / total_documents
                if total_documents
                else 0.0
            )
            if not math.isclose(
                float(progress_percentage),
                expected_percentage,
                abs_tol=0.01,
            ):
                return False

            now = self._clock()
            if task.status == TaskState.ASSIGNED:
                task.status = TaskState.RUNNING
                task.running_at = now
                task.last_progress_at = now
            elif processed_documents < task.processed_documents:
                return False

            if processed_documents > task.processed_documents:
                task.processed_documents = processed_documents
                task.progress_percentage = float(progress_percentage)
                task.last_progress_at = now
            return True

    def is_active_attempt(
        self,
        task_id: str,
        worker_id: str,
        generation_id: Optional[str],
        attempt_id: Optional[str],
    ) -> bool:
        """Check that a message identifies the currently active assignment."""
        if not attempt_id:
            return False
        with self.lock:
            task = self.tasks.get(task_id)
            return bool(
                task
                and task.status in (TaskState.ASSIGNED, TaskState.RUNNING)
                and task.assigned_worker == worker_id
                and task.assigned_generation_id == generation_id
                and task.attempt_id == attempt_id
            )

    def mark_task_completed(
        self,
        task_id: str,
        worker_id: str,
        result_metadata: Optional[Dict[str, Any]] = None,
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> bool:
        """Menandai tugas telah selesai dikerjakan oleh Worker."""
        with self.lock:
            task = self.tasks.get(task_id)
            if not task:
                logger.warning(f"Task '{task_id}' tidak ditemukan saat menandai selesai.")
                return False
            if (
                task.status not in (TaskState.ASSIGNED, TaskState.RUNNING)
                or task.assigned_worker != worker_id
                or task.assigned_generation_id != generation_id
                or task.attempt_id != attempt_id
            ):
                logger.warning(
                    f"Hasil task '{task_id}' dari Worker '{worker_id}' ditolak "
                    "(task tidak aktif atau bukan pemilik task)."
                )
                return False

            task.status = TaskState.COMPLETED
            task.assigned_worker = worker_id
            task.completed_at = self._clock()
            task.result_metadata = result_metadata or {}
            self.completed_doc_ids.update(
                str(document["doc_id"])
                for document in task.documents
                if document.get("doc_id")
            )
            duration = (
                round(task.completed_at - task.assigned_at, 4)
                if task.assigned_at is not None
                else 0.0
            )
            logger.info(
                f"[TASK COMPLETED] '{task_id}' diselesaikan oleh '{worker_id}' "
                f"dalam {duration}s ({task.docs_count} dokumen)."
            )
            return True

    def _fail_active_task_locked(
        self,
        task: TaskChunk,
        error_message: str,
        requeue: bool,
    ) -> None:
        task.error_message = error_message
        task.retry_count += 1
        task.attempt_id = None

        if requeue and task.retry_count <= 3:
            task.status = TaskState.PENDING
            task.assigned_worker = None
            task.assigned_generation_id = None
            task.assigned_at = None
            task.running_at = None
            task.last_progress_at = None
            task.processed_documents = 0
            task.progress_percentage = 0.0
            task.completed_at = None
            self.pending_queue.append(task.task_id)
            logger.warning(
                f"[TASK RETRY] Task '{task.task_id}' gagal ({error_message}). "
                f"Di-requeue ke antrean PENDING (Retry: {task.retry_count}/3)."
            )
        else:
            task.status = TaskState.FAILED
            logger.error(
                f"[TASK FAILED] Task '{task.task_id}' gagal permanen setelah "
                f"{task.retry_count} percobaan: {error_message}"
            )

    def mark_task_failed(
        self,
        task_id: str,
        error_message: str = "",
        requeue: bool = True,
        worker_id: Optional[str] = None,
        generation_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
    ) -> bool:
        """Menandai tugas gagal dan memasukkannya kembali ke antrean PENDING jika diminta."""
        with self.lock:
            task = self.tasks.get(task_id)
            if not task or task.status not in (TaskState.ASSIGNED, TaskState.RUNNING):
                return False
            if (
                task.assigned_worker != worker_id
                or task.assigned_generation_id != generation_id
                or task.attempt_id != attempt_id
            ):
                return False

            self._fail_active_task_locked(task, error_message, requeue)
            return True

    def expire_timed_out_tasks(
        self,
        timeout_sec: float,
        now: Optional[float] = None,
    ) -> List[Dict[str, Optional[str]]]:
        """Atomically expire active attempts that have not started or progressed."""
        if not math.isfinite(timeout_sec) or timeout_sec < 0:
            raise ValueError("timeout_sec must be finite and non-negative.")
        current_time = self._clock() if now is None else now
        expired: List[Dict[str, Optional[str]]] = []

        with self.lock:
            for task in self.tasks.values():
                if task.status == TaskState.ASSIGNED:
                    reference_time = task.assigned_at
                    reason = "assignment start timeout"
                elif task.status == TaskState.RUNNING:
                    reference_time = task.last_progress_at
                    reason = "task progress timeout"
                else:
                    continue

                if (
                    reference_time is None
                    or current_time - reference_time < timeout_sec
                ):
                    continue

                expired.append(
                    {
                        "task_id": task.task_id,
                        "worker_id": task.assigned_worker,
                        "generation_id": task.assigned_generation_id,
                        "attempt_id": task.attempt_id,
                        "reason": reason,
                    }
                )
                self._fail_active_task_locked(
                    task,
                    f"{reason} after {timeout_sec:g} seconds",
                    requeue=True,
                )
        return expired

    def handle_worker_disconnect(
        self,
        worker_id: str,
        generation_id: Optional[str] = None,
    ) -> List[str]:
        """Menangani seluruh tugas yang sedang dikerjakan Worker yang terputus (re-queue)."""
        affected_tasks = []
        with self.lock:
            for task_id, task in self.tasks.items():
                if (
                    task.assigned_worker == worker_id
                    and (
                        generation_id is None
                        or task.assigned_generation_id == generation_id
                    )
                    and task.status in [
                    TaskState.ASSIGNED,
                    TaskState.RUNNING,
                    ]
                ):
                    task.retry_count += 1
                    task.status = TaskState.PENDING
                    task.assigned_worker = None
                    task.assigned_generation_id = None
                    task.attempt_id = None
                    task.assigned_at = None
                    task.running_at = None
                    task.last_progress_at = None
                    task.processed_documents = 0
                    task.progress_percentage = 0.0
                    task.error_message = f"Worker '{worker_id}' terputus saat pengerjaan."
                    if task.retry_count <= 3:
                        task.status = TaskState.PENDING
                        self.pending_queue.append(task_id)
                        logger.warning(
                            f"Task '{task_id}' dikembalikan ke antrean setelah Worker "
                            f"'{worker_id}' terputus (retry {task.retry_count}/3)."
                        )
                    else:
                        task.status = TaskState.FAILED
                        logger.error(
                            f"Task '{task_id}' gagal permanen setelah Worker "
                            f"'{worker_id}' terputus berulang kali."
                        )
                    affected_tasks.append(task_id)
        return affected_tasks

    def get_task(self, task_id: str) -> Optional[TaskChunk]:
        """Mengambil data task berdasarkan ID."""
        with self.lock:
            return self.tasks.get(task_id)

    def get_all_tasks(self) -> Dict[str, Dict[str, Any]]:
        """Mengembalikan data seluruh task dalam format dictionary."""
        with self.lock:
            return {t_id: task.to_dict() for t_id, task in self.tasks.items()}

    def get_completed_doc_ids(self) -> set[str]:
        """Mengembalikan ID dokumen unik yang telah diselesaikan."""
        with self.lock:
            return set(self.completed_doc_ids)

    def get_task_statistics(self) -> Dict[str, Any]:
        """Mengembalikan rekapitulasi statistik status seluruh tugas."""
        with self.lock:
            stats = {
                "total_tasks": len(self.tasks),
                "pending_tasks": 0,
                "assigned_tasks": 0,
                "running_tasks": 0,
                "completed_tasks": 0,
                "failed_tasks": 0,
                "total_docs": 0,
                "processed_docs": 0,
                "progressed_docs": 0,
                "pending_docs": 0,
            }
            for task in self.tasks.values():
                stats["total_docs"] += task.docs_count
                if task.status == TaskState.PENDING:
                    stats["pending_tasks"] += 1
                    stats["pending_docs"] += task.docs_count
                elif task.status == TaskState.ASSIGNED:
                    stats["assigned_tasks"] += 1
                elif task.status == TaskState.RUNNING:
                    stats["running_tasks"] += 1
                    stats["progressed_docs"] += task.processed_documents
                elif task.status == TaskState.COMPLETED:
                    stats["completed_tasks"] += 1
                    stats["processed_docs"] += task.docs_count
                    stats["progressed_docs"] += task.docs_count
                elif task.status == TaskState.FAILED:
                    stats["failed_tasks"] += 1
            return stats

    def get_worker_task_summary(self) -> Dict[str, Dict[str, Any]]:
        """Mengembalikan rekapitulasi jumlah tugas dan dokumen yang diproses per Worker."""
        with self.lock:
            summary: Dict[str, Dict[str, Any]] = {}
            for task in self.tasks.values():
                w_id = task.assigned_worker
                if not w_id:
                    continue
                if w_id not in summary:
                    summary[w_id] = {
                        "assigned_tasks": 0,
                        "completed_tasks": 0,
                        "failed_tasks": 0,
                        "docs_processed": 0,
                        "total_duration_sec": 0.0,
                    }

                summary[w_id]["assigned_tasks"] += 1
                if task.status == TaskState.COMPLETED:
                    summary[w_id]["completed_tasks"] += 1
                    summary[w_id]["docs_processed"] += task.docs_count
                    duration = (
                        (task.completed_at - task.assigned_at)
                        if (task.completed_at and task.assigned_at)
                        else 0.0
                    )
                    summary[w_id]["total_duration_sec"] += duration
                elif task.status == TaskState.FAILED:
                    summary[w_id]["failed_tasks"] += 1

            for w_id in summary:
                summary[w_id]["total_duration_sec"] = round(summary[w_id]["total_duration_sec"], 4)

            return summary

    def reset(self):
        """Mereset seluruh data tugas dan antrean."""
        with self.lock:
            self.tasks.clear()
            self.pending_queue.clear()
            self.completed_doc_ids.clear()
            self._task_counter = 0
            logger.info("TaskScheduler berhasil di-reset.")
