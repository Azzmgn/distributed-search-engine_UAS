"""Pengelola pemrosesan paralel multiprocessing pada Worker.

Tanggung Jawab:
- Memanfaatkan multi-core CPU pada komputer Worker secara maksimal.
- Menghindari keterbatasan Python Global Interpreter Lock (GIL) melalui multiprocessing.
- Memproses dokumen pada beberapa subproses dan melaporkan setiap dokumen selesai.
- Menyediakan 2 mode pemrosesan:
  1. 'sequential': pemrosesan 1 proses sebagai baseline pengukuran UAS.
  2. 'parallel': pemrosesan paralel multi-core menggunakan ProcessPoolExecutor.
- Memastikan kompatibilitas penuh dengan sistem operasi Windows (safe top-level worker function).
"""

import os
import time
from concurrent.futures import ProcessPoolExecutor, as_completed
from typing import Any, Callable, Dict, List, Optional, Tuple

from shared.logger import setup_logger
from worker.config import WorkerConfig
from worker.document_processor import DocumentProcessor

logger = setup_logger("ParallelProcessor")


# Top-level worker function agar dapat di-pickle oleh multiprocessing metode 'spawn' pada Windows
def _worker_process_single_doc(doc_tuple: Tuple[str, str, Optional[str]]) -> Dict[str, Any]:
    """Fungsi pekerja top-level untuk memproses satu dokumen pada subproses terpisah."""
    doc_id, content, filename = doc_tuple
    processor = DocumentProcessor()
    return processor.process_document(doc_id=doc_id, content=content, filename=filename)


class ProcessingCancelledError(Exception):
    """Raised when the caller cancels an in-progress document batch."""


class ParallelProcessor:
    """Mengelola pool proses untuk komputasi paralel lokal."""

    def __init__(self, config: Optional[WorkerConfig] = None):
        self.config = config

        # Tentukan jumlah prosesor (minimal 1)
        configured_max = config.MAX_PROCESSES if config else 0
        detected_cores = os.cpu_count() or 1
        self.num_workers = max(1, configured_max if configured_max > 0 else detected_cores)

    def process_sequential(
        self,
        documents: List[Dict[str, Any]],
        progress_callback: Optional[Callable[[int, int], Optional[bool]]] = None,
    ) -> List[Dict[str, Any]]:
        """Memproses dokumen secara sekuensial murni (1 proses)."""
        processor = DocumentProcessor()
        results = []
        for completed_count, doc in enumerate(documents, start=1):
            doc_id = doc.get("doc_id", "")
            content = doc.get("content", "")
            filename = doc.get("filename")
            results.append(
                processor.process_document(doc_id=doc_id, content=content, filename=filename)
            )
            if (
                progress_callback
                and progress_callback(completed_count, len(documents)) is False
            ):
                raise ProcessingCancelledError("Document batch cancelled.")
        return results

    def process_parallel(
        self,
        documents: List[Dict[str, Any]],
        progress_callback: Optional[Callable[[int, int], Optional[bool]]] = None,
    ) -> List[Dict[str, Any]]:
        """Process documents concurrently and report each completed document."""
        total_docs = len(documents)
        if total_docs == 0:
            return []

        # Siapkan payload ringan berupa tuple (doc_id, content, filename) untuk menghindari overhead IPC
        items: List[Tuple[str, str, Optional[str]]] = [
            (doc.get("doc_id", ""), doc.get("content", ""), doc.get("filename"))
            for doc in documents
        ]

        # Tentukan worker count aktual (jangan lebih banyak dari jumlah dokumen)
        actual_workers = min(self.num_workers, total_docs)

        # Jika hanya 1 dokumen atau 1 worker, proses langsung tanpa overhead fork/spawn
        if actual_workers <= 1:
            return self.process_sequential(documents, progress_callback)

        results_by_index: Dict[int, Dict[str, Any]] = {}
        executor = ProcessPoolExecutor(max_workers=actual_workers)
        futures = {
            executor.submit(_worker_process_single_doc, item): index
            for index, item in enumerate(items)
        }
        completed_count = 0
        try:
            for future in as_completed(futures):
                results_by_index[futures[future]] = future.result()
                completed_count += 1
                if (
                    progress_callback
                    and progress_callback(completed_count, total_docs) is False
                ):
                    for pending_future in futures:
                        pending_future.cancel()
                    raise ProcessingCancelledError("Document batch cancelled.")
        except Exception:
            for pending_future in futures:
                pending_future.cancel()
            raise
        finally:
            executor.shutdown(wait=True, cancel_futures=True)

        return [results_by_index[index] for index in range(total_docs)]

    def process_documents(
        self,
        documents: List[Dict[str, Any]],
        mode: str = "parallel",
        progress_callback: Optional[Callable[[int, int], Optional[bool]]] = None,
    ) -> Tuple[List[Dict[str, Any]], float]:
        """Entry point pemrosesan dokumen dengan pilihan mode 'parallel' atau 'sequential'.

        Returns:
            Tuple[List[Dict[str, Any]], float]: (Daftar hasil pemrosesan dokumen, Durasi waktu dalam detik)
        """
        start_time = time.perf_counter()

        if mode.lower() == "sequential":
            results = self.process_sequential(documents, progress_callback)
        else:
            results = self.process_parallel(documents, progress_callback)

        elapsed_time = time.perf_counter() - start_time
        return results, elapsed_time
