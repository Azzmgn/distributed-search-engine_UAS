"""Unit test dan komparasi performa untuk ParallelProcessor (Sequential vs Multiprocessing)."""

import os
import unittest
from pathlib import Path
from typing import Any, Dict, List

from worker.config import WorkerConfig
from worker.indexer import LocalIndexer
from worker.parallel_processor import ProcessingCancelledError, ParallelProcessor


class TestParallelProcessor(unittest.TestCase):
    """Pengujian eksekusi sequential vs parallel multiprocessing dan perbandingan konsistensi hasil."""

    @classmethod
    def setUpClass(cls):
        # Baca 20 dokumen sampel yang telah dibuat
        cls.corpus_dir = Path("dataset/documents")
        cls.documents: List[Dict[str, Any]] = []

        if cls.corpus_dir.exists():
            for file_path in sorted(cls.corpus_dir.glob("DOC*.txt")):
                with open(file_path, "r", encoding="utf-8") as f:
                    cls.documents.append({
                        "doc_id": file_path.stem,
                        "filename": file_path.name,
                        "content": f.read(),
                    })

    def test_sequential_and_parallel_consistency(self):
        """Memverifikasi bahwa mode sequential dan parallel menghasilkan Inverted Index yang persis identik."""
        self.assertGreaterEqual(len(self.documents), 20, "Harus tersedia minimal 20 dokumen sampel.")

        config = WorkerConfig(WORKER_ID="WORKER_TEST_PARALLEL", MAX_PROCESSES=4)
        processor = ParallelProcessor(config=config)

        # 1. Jalankan mode Sequential
        results_seq, time_seq = processor.process_documents(self.documents, mode="sequential")
        indexer_seq = LocalIndexer(config=config)
        indexer_seq.add_documents_batch(results_seq)

        # 2. Jalankan mode Parallel
        results_par, time_par = processor.process_documents(self.documents, mode="parallel")
        indexer_par = LocalIndexer(config=config)
        indexer_par.add_documents_batch(results_par)

        # 3. Bandingkan Total Dokumen dan Unique Terms
        self.assertEqual(indexer_seq.get_total_documents(), indexer_par.get_total_documents())
        self.assertEqual(indexer_seq.get_unique_terms_count(), indexer_par.get_unique_terms_count())

        # 4. Verifikasi bahwa setiap term dan postings list bernilai sama persis
        for term, postings_seq in indexer_seq.index.items():
            self.assertIn(term, indexer_par.index)
            self.assertEqual(postings_seq, indexer_par.index[term])

        print(f"\n[BENCHMARK HASIL]")
        print(f"Total Dokumen Diproses : {len(self.documents)} dokumen")
        print(f"Waktu Sequential (1 CPU): {time_seq:.4f} detik")
        print(f"Waktu Parallel ({processor.num_workers} Cores)  : {time_par:.4f} detik")
        if time_par > 0:
            speedup = time_seq / time_par
            print(f"Speedup Lokal          : {speedup:.2f}x")

    def test_documents_less_than_processes(self):
        """Menguji kasus ketika jumlah dokumen lebih sedikit daripada jumlah proses worker (misal 2 docs, 4 cores)."""
        few_docs = self.documents[:2]
        config = WorkerConfig(WORKER_ID="WORKER_FEW", MAX_PROCESSES=4)
        processor = ParallelProcessor(config=config)

        results, _ = processor.process_documents(few_docs, mode="parallel")
        self.assertEqual(len(results), 2)
        self.assertEqual(results[0]["doc_id"], few_docs[0]["doc_id"])
        self.assertEqual(results[1]["doc_id"], few_docs[1]["doc_id"])

    def test_empty_and_corrupt_documents(self):
        """Menguji penanganan input dokumen kosong atau tidak valid."""
        processor = ParallelProcessor()

        # Input kosong
        empty_res, _ = processor.process_documents([], mode="parallel")
        self.assertEqual(empty_res, [])

        # Dokumen dengan konten kosong
        docs_with_empty = [
            {"doc_id": "EMPTY_01", "content": "", "filename": "empty.txt"},
            {"doc_id": "NORMAL_01", "content": "Komputasi paralel sistem terdistribusi.", "filename": "normal.txt"},
        ]
        res, _ = processor.process_documents(docs_with_empty, mode="parallel")
        self.assertEqual(len(res), 2)
        self.assertEqual(res[0]["tokens_count"], 0)
        self.assertGreater(res[1]["tokens_count"], 0)

    def test_parallel_processing_reports_each_completed_document(self):
        documents = [
            {
                "doc_id": f"PROGRESS_{number}",
                "filename": f"{number}.txt",
                "content": f"parallel progress document {number}",
            }
            for number in range(6)
        ]
        processor = ParallelProcessor(
            WorkerConfig(WORKER_ID="WORKER_PROGRESS", MAX_PROCESSES=3)
        )
        reports = []
        results, _ = processor.process_documents(
            documents,
            progress_callback=lambda completed, total: reports.append((completed, total)),
        )

        self.assertEqual([result["doc_id"] for result in results], [
            document["doc_id"] for document in documents
        ])
        self.assertEqual(reports, [(number, len(documents)) for number in range(1, 7)])

    def test_parallel_processing_stops_reporting_when_cancelled(self):
        documents = [
            {
                "doc_id": f"CANCEL_{number}",
                "filename": f"{number}.txt",
                "content": f"parallel cancellation document {number}",
            }
            for number in range(6)
        ]
        processor = ParallelProcessor(
            WorkerConfig(WORKER_ID="WORKER_CANCEL", MAX_PROCESSES=3)
        )
        reports = []

        def cancel_after_first(completed, total):
            reports.append((completed, total))
            return False

        with self.assertRaises(ProcessingCancelledError):
            processor.process_documents(
                documents,
                progress_callback=cancel_after_first,
            )
        self.assertEqual(len(reports), 1)


if __name__ == "__main__":
    unittest.main()
