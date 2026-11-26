"""Koordinator Pengindeksan Dokumen (Index Coordinator) pada Master.

Tanggung Jawab:
- Membaca dokumen teks (.txt) dari direktori dataset korpus Master.
- Memberikan ID unik dan konsisten untuk setiap dokumen serta mencegah duplikasi pengindeksan.
- Mendekomposisi kumpulan dokumen menjadi batch-batch kecil (default 10 dokumen per batch).
- Mengintegrasikan Dynamic Load Balancer untuk mendistribusikan task secara dinamis ke Worker yang paling siap.
- Memantau kemajuan pengindeksan global (persentase, dokumen selesai, dokumen tertunda).
- Menangani kegagalan Worker dan me-requeue task yang terputus.
"""

import os
import threading
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, Set

from shared.logger import setup_logger
from shared.message import MessageFactory
from master.config import MasterConfig
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager

logger = setup_logger("IndexCoordinator")


class IndexCoordinator:
    """Mengoordinasikan alur kerja pengindeksan korpus dokumen terdistribusi."""

    def __init__(
        self,
        config: MasterConfig,
        worker_manager: WorkerManager,
        task_scheduler: TaskScheduler,
        load_balancer: DynamicLoadBalancer,
    ):
        self.config = config
        self.worker_manager = worker_manager
        self.task_scheduler = task_scheduler
        self.load_balancer = load_balancer

        self.is_indexing = False
        self.session_start_time = 0.0
        self.session_end_time = 0.0

        # Pelacakan ID dokumen untuk mencegah duplikasi pengindeksan
        self.indexed_doc_ids: Set[str] = set()
        self.loaded_documents: List[Dict[str, Any]] = []

        self._dispatch_thread: Optional[threading.Thread] = None
        self._watchdog_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._watchdog_stop_event = threading.Event()
        self._dispatch_lock = threading.Lock()
        self._lock = threading.Lock()
        self._worker_ids: Optional[Set[str]] = None

        # Daftarkan callback ke WorkerManager
        self._register_worker_callbacks()

    def _register_worker_callbacks(self):
        """Mendaftarkan handler event dari WorkerManager."""
        self.worker_manager.on_task_result_callback = self._handle_task_result
        self.worker_manager.on_task_progress_callback = self._handle_task_progress
        self.worker_manager.on_task_error_callback = self._handle_task_error
        self.worker_manager.on_worker_offline_callback = self._handle_worker_offline

    def _handle_task_result(
        self,
        worker_id: str,
        payload: Dict[str, Any],
        generation_id: Optional[str] = None,
    ) -> bool:
        """Handler saat menerima laporan INDEX_RESULT dari Worker."""
        task_id = payload.get("task_id", "")
        attempt_id = payload.get("attempt_id")
        duration = payload.get("duration_sec", 0.0)
        task = self.task_scheduler.get_task(task_id)
        if not task:
            logger.warning(f"Hasil task tidak dikenal '{task_id}' dari Worker '{worker_id}'.")
            return False
        if payload.get("generation_id") != generation_id:
            logger.warning(
                f"Hasil task '{task_id}' dari Worker '{worker_id}' memiliki generation "
                "yang tidak cocok dengan sesi TCP."
            )
            return False
        if not self.task_scheduler.is_active_attempt(
            task_id,
            worker_id,
            generation_id,
            attempt_id,
        ):
            logger.warning(
                f"Hasil task '{task_id}' dari Worker '{worker_id}' ditolak karena "
                "attempt bukan assignment aktif."
            )
            return False

        if (
            payload.get("status", "COMPLETED") != "COMPLETED"
            or payload.get("docs_count") != task.docs_count
        ):
            error_message = (
                f"Hasil tidak valid: status={payload.get('status')!r}, "
                f"docs_count={payload.get('docs_count')!r}, expected={task.docs_count}"
            )
            failed = self.task_scheduler.mark_task_failed(
                task_id=task_id,
                error_message=error_message,
                requeue=True,
                worker_id=worker_id,
                generation_id=generation_id,
                attempt_id=attempt_id,
            )
            logger.error(f"[INDEX_RESULT] {error_message} untuk task '{task_id}'.")
            return failed

        # 1. Catat ke TaskScheduler
        completed = self.task_scheduler.mark_task_completed(
            task_id=task_id,
            worker_id=worker_id,
            result_metadata=payload,
            generation_id=generation_id,
            attempt_id=attempt_id,
        )
        if not completed:
            return False

        # 2. Catat riwayat performa ke Load Balancer
        if isinstance(duration, (int, float)) and duration > 0:
            self.load_balancer.record_task_duration(worker_id, duration)
        self.worker_manager.mark_worker_has_index(worker_id, generation_id)

        logger.info(
            f"[COORDINATOR] Progres: {self.get_progress_percent():.1f}% | "
            f"Task '{task_id}' selesai ({payload.get('docs_count')} docs)."
        )
        return True

    def _handle_task_progress(
        self,
        worker_id: str,
        payload: Dict[str, Any],
        generation_id: Optional[str] = None,
    ) -> bool:
        """Record progress only when all attempt identity fields match."""
        if payload.get("generation_id") != generation_id:
            logger.warning(
                f"Progres task dari Worker '{worker_id}' memiliki generation yang tidak cocok."
            )
            return False
        task_id = payload.get("task_id", "")
        attempt_id = payload.get("attempt_id")
        if not self.task_scheduler.is_active_attempt(
            task_id,
            worker_id,
            generation_id,
            attempt_id,
        ):
            logger.warning(
                f"Progres task '{task_id}' dari Worker '{worker_id}' ditolak karena "
                "attempt bukan assignment aktif."
            )
            return False
        return self.task_scheduler.record_task_progress(
            task_id,
            worker_id,
            generation_id,
            attempt_id,
            payload.get("processed_documents"),
            payload.get("total_documents"),
            payload.get(
                "progress_percentage",
                payload.get("progress_percent"),
            ),
        )

    def _handle_task_error(
        self,
        worker_id: str,
        payload: Dict[str, Any],
        generation_id: Optional[str] = None,
    ) -> bool:
        """Handler saat menerima laporan TASK_ERROR dari Worker."""
        if payload.get("generation_id") != generation_id:
            logger.warning(
                f"Error task dari Worker '{worker_id}' memiliki generation yang tidak cocok."
            )
            return False
        task_id = payload.get("task_id", "")
        attempt_id = payload.get("attempt_id")
        if not self.task_scheduler.is_active_attempt(
            task_id,
            worker_id,
            generation_id,
            attempt_id,
        ):
            logger.warning(
                f"Error task '{task_id}' dari Worker '{worker_id}' ditolak karena "
                "attempt bukan assignment aktif."
            )
            return False
        error_msg = payload.get("error", "Unknown error")
        return self.task_scheduler.mark_task_failed(
            task_id=task_id,
            error_message=error_msg,
            requeue=True,
            worker_id=worker_id,
            generation_id=generation_id,
            attempt_id=attempt_id,
        )

    def _handle_worker_offline(
        self,
        worker_id: str,
        generation_id: Optional[str] = None,
    ):
        """Handler saat Worker terputus (re-queue tugas yang sedang berjalan)."""
        affected = self.task_scheduler.handle_worker_disconnect(
            worker_id,
            generation_id=generation_id,
        )
        if affected:
            logger.warning(
                f"[FAULT HANDLING] {len(affected)} task milik Worker '{worker_id}' "
                f"dikembalikan ke antrean PENDING: {affected}"
            )

    def load_dataset(self, dataset_path: str = "dataset/documents") -> List[Dict[str, Any]]:
        """Membaca file teks (.txt) dari folder dataset Master dan menghasilkan list dokumen."""
        path = Path(dataset_path).expanduser()
        if not path.is_absolute():
            path = Path(__file__).resolve().parent.parent / path
        path = path.resolve()
        if not path.exists() or not path.is_dir():
            logger.error(f"Direktori dataset '{dataset_path}' tidak ditemukan.")
            return []

        documents: List[Dict[str, Any]] = []
        # Baca semua file .txt
        txt_files = sorted(path.glob("*.txt"))

        for file_path in txt_files:
            doc_id = file_path.stem
            # Jamin keunikan: hanya masukkan jika belum pernah ada dalam batch ini
            if doc_id in self.indexed_doc_ids:
                continue

            try:
                with open(file_path, "r", encoding="utf-8") as f:
                    content = f.read()
            except UnicodeDecodeError:
                with open(file_path, "r", encoding="latin-1") as f:
                    content = f.read()

            documents.append({
                "doc_id": doc_id,
                "filename": file_path.name,
                "content": content,
            })
            self.indexed_doc_ids.add(doc_id)

        self.loaded_documents = documents
        logger.info(f"Dataset berhasil dimuat: {len(documents)} dokumen unik dari '{dataset_path}'.")
        return documents

    def decompose_into_tasks(
        self,
        documents: List[Dict[str, Any]],
        batch_size: int = 10,
    ) -> int:
        """Memecah kumpulan dokumen menjadi potongan tugas (TaskChunk) kecil."""
        total_docs = len(documents)
        if total_docs == 0:
            return 0
        if batch_size <= 0:
            raise ValueError("batch_size harus lebih besar dari 0.")

        document_ids = [doc.get("doc_id") for doc in documents]
        if len(document_ids) != len(set(document_ids)):
            raise ValueError("Dataset berisi doc_id duplikat; task tidak dibuat.")

        tasks_created = 0
        for i in range(0, total_docs, batch_size):
            batch = documents[i : i + batch_size]
            self.task_scheduler.create_task(documents=batch)
            tasks_created += 1

        logger.info(
            f"Dekomposisi selesai: {total_docs} dokumen dipecah menjadi {tasks_created} tasks "
            f"(Batch size: {batch_size} dokumen/task)."
        )
        return tasks_created

    def start_indexing_session(
        self,
        dataset_path: str = "dataset/documents",
        batch_size: int = 10,
        worker_ids: Optional[Set[str]] = None,
    ) -> bool:
        """Memulai sesi pengindeksan korpus secara terdistribusi dan dinamis."""
        if batch_size <= 0:
            logger.error("Ukuran batch harus lebih besar dari 0.")
            return False
        if worker_ids is not None and not worker_ids:
            logger.error("Daftar Worker target tidak boleh kosong.")
            return False

        with self._lock:
            if self.is_indexing:
                logger.warning("Sesi indexing sedang berjalan. Harap tunggu hingga selesai.")
                return False
            if self._dispatch_thread and self._dispatch_thread.is_alive():
                self._stop_event.set()
                self._dispatch_thread.join(timeout=2.0)
                if self._dispatch_thread.is_alive():
                    logger.error("Dispatch loop sesi sebelumnya belum berhenti.")
                    return False
            if self._watchdog_thread and self._watchdog_thread.is_alive():
                self._watchdog_stop_event.set()
                self._watchdog_thread.join(timeout=2.0)
                if self._watchdog_thread.is_alive():
                    logger.error("Task timeout watchdog sesi sebelumnya belum berhenti.")
                    return False

            # Reset sesi sebelumnya
            self.task_scheduler.reset()
            self.indexed_doc_ids.clear()

            # 1. Muat dataset
            docs = self.load_dataset(dataset_path)
            if not docs:
                logger.error("Tidak ada dokumen yang ditemukan untuk diindeks.")
                return False

            # 2. Dekomposisi tugas menjadi batch
            task_count = self.decompose_into_tasks(docs, batch_size=batch_size)
            if task_count == 0:
                return False

            self.is_indexing = True
            self.session_start_time = time.time()
            self.session_end_time = 0.0
            self._worker_ids = set(worker_ids) if worker_ids is not None else None
            self._stop_event.clear()
            self._watchdog_stop_event.clear()

            # 3. Jalankan dynamic dispatch loop di background thread
            self._watchdog_thread = threading.Thread(
                target=self._task_watchdog_loop,
                name="TaskTimeoutWatchdog",
                daemon=True,
            )
            self._watchdog_thread.start()
            self._dispatch_thread = threading.Thread(
                target=self._dynamic_dispatch_loop,
                name="MasterDispatchLoop",
                daemon=True,
            )
            self._dispatch_thread.start()
            logger.info("Sesi pengindeksan terdistribusi resmi DIMULAI.")
            return True

    def _dynamic_dispatch_loop(self):
        """Loop penjadwalan dinamis: memilih worker paling siap dan mengirimkan task berikutnya."""
        logger.info("Loop dynamic dispatching aktif. Memantau ketersediaan Worker...")

        while self.is_indexing and not self._stop_event.is_set():
            # Cek status statistik antrean
            stats = self.task_scheduler.get_task_statistics()
            pending_count = stats["pending_tasks"]
            running_count = stats["assigned_tasks"] + stats["running_tasks"]

            # Jika semua task sudah selesai (tidak ada pending & tidak ada running)
            if pending_count == 0 and running_count == 0:
                self.session_end_time = time.time()
                self.is_indexing = False
                self._watchdog_stop_event.set()
                total_duration = round(self.session_end_time - self.session_start_time, 4)
                if stats["failed_tasks"]:
                    logger.error(
                        f"[SELESAI DENGAN KEGAGALAN] Dokumen: "
                        f"{stats['processed_docs']}/{stats['total_docs']} | "
                        f"Task gagal: {stats['failed_tasks']} | Durasi: {total_duration}s"
                    )
                else:
                    logger.info(
                        f"========================================================\n"
                        f" [SELESAI] SELURUH DOKUMEN BERHASIL DIINDEKS!\n"
                        f" Total Dokumen : {stats['processed_docs']}/{stats['total_docs']}\n"
                        f" Total Tasks   : {stats['completed_tasks']}/{stats['total_tasks']}\n"
                        f" Durasi Sesi   : {total_duration} detik\n"
                        f"========================================================"
                    )
                break

            # Jika masih ada pending task, cari Worker yang paling siap via Load Balancer
            if pending_count > 0:
                all_workers = self.worker_manager.get_all_workers()
                if self._worker_ids is not None:
                    all_workers = {
                        worker_id: info
                        for worker_id, info in all_workers.items()
                        if worker_id in self._worker_ids
                    }
                best_worker_id = self.load_balancer.select_best_worker(all_workers)

                if best_worker_id:
                    generation_id = all_workers[best_worker_id].get("generation_id")
                    if not generation_id:
                        logger.error(
                            f"Worker '{best_worker_id}' tidak memiliki generation ID aktif."
                        )
                        time.sleep(0.2)
                        continue
                    task = self.task_scheduler.get_next_pending_task()
                    if task:
                        with self._dispatch_lock:
                            if not self.task_scheduler.assign_task(
                                task.task_id,
                                best_worker_id,
                                generation_id=generation_id,
                            ):
                                continue
                            attempt_id = task.attempt_id

                            # Kirim pesan INDEX_TASK via TCP
                            task_msg = MessageFactory.create_index_task(
                                task_id=task.task_id,
                                documents=task.documents,
                                generation_id=generation_id,
                                attempt_id=attempt_id,
                            )
                            success = self.worker_manager.send_to_worker(
                                best_worker_id,
                                task_msg,
                                expected_generation_id=generation_id,
                            )
                            if not success:
                                # Jika pengiriman gagal (misal worker drop tiba-tiba), re-queue task
                                logger.warning(
                                    f"Gagal mengirim task '{task.task_id}' ke Worker '{best_worker_id}'. Re-queue task."
                                )
                                self.task_scheduler.mark_task_failed(
                                    task_id=task.task_id,
                                    error_message="Gagal transmisi TCP socket",
                                    requeue=True,
                                    worker_id=best_worker_id,
                                    generation_id=generation_id,
                                    attempt_id=attempt_id,
                                )
                    else:
                        time.sleep(0.1)
                else:
                    # Semua worker sedang sibuk atau belum ada worker siap
                    time.sleep(0.2)
            else:
                # Menunggu task yang sedang running selesai
                time.sleep(0.2)

    def stop_session(self):
        """Menghentikan sesi pengindeksan secara paksa."""
        self.is_indexing = False
        self._stop_event.set()
        self._watchdog_stop_event.set()
        if (
            self._watchdog_thread
            and self._watchdog_thread.is_alive()
            and threading.current_thread() != self._watchdog_thread
        ):
            self._watchdog_thread.join(timeout=2.0)
        logger.info("Sesi pengindeksan dihentikan oleh pengguna.")

    def _task_watchdog_loop(self):
        timeout_sec = self.config.TASK_TIMEOUT
        poll_interval = min(0.5, max(0.01, timeout_sec / 10.0))
        while self.is_indexing and not self._watchdog_stop_event.wait(poll_interval):
            self._process_task_timeouts()

    def _process_task_timeouts(self):
        """Expire timed-out task attempts and cancel their Worker-side execution."""
        with self._dispatch_lock:
            timed_out = self.task_scheduler.expire_timed_out_tasks(
                self.config.TASK_TIMEOUT
            )
            for attempt in timed_out:
                worker_id = attempt["worker_id"]
                generation_id = attempt["generation_id"]
                attempt_id = attempt["attempt_id"]
                if not worker_id or not generation_id or not attempt_id:
                    logger.error(
                        f"Timeout task '{attempt['task_id']}' tanpa identitas assignment lengkap."
                    )
                    continue
                logger.warning(
                    f"[TASK_TIMEOUT] Task '{attempt['task_id']}' Worker '{worker_id}' "
                    f"attempt '{attempt_id}' terkena {attempt['reason']}."
                )
                self.worker_manager.cancel_task(
                    worker_id=worker_id,
                    task_id=str(attempt["task_id"]),
                    attempt_id=attempt_id,
                    generation_id=generation_id,
                )

    def get_progress_percent(self) -> float:
        """Mengembalikan persentase progres dokumen yang telah diproses."""
        stats = self.task_scheduler.get_task_statistics()
        total = stats.get("total_docs", 0)
        processed = stats.get("progressed_docs", stats.get("processed_docs", 0))
        if total <= 0:
            return 0.0
        return round((processed / total) * 100.0, 2)

    def get_session_stats(self) -> Dict[str, Any]:
        """Mengembalikan rekapitulasi data sesi pengindeksan saat ini."""
        stats = self.task_scheduler.get_task_statistics()
        now = time.time()
        elapsed = (
            (self.session_end_time - self.session_start_time)
            if self.session_end_time > 0
            else (now - self.session_start_time if self.is_indexing else 0.0)
        )

        return {
            "is_indexing": self.is_indexing,
            "progress_percent": self.get_progress_percent(),
            "elapsed_time_sec": round(elapsed, 2),
            **stats,
        }
