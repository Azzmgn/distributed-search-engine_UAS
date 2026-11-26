"""Unit test untuk LocalIndexer (Pembangunan Inverted Index, DF, Penyimpanan & Pembacaan Disk)."""

import json
import shutil
import tempfile
import unittest
from pathlib import Path

from worker.config import WorkerConfig
from worker.indexer import LocalIndexer


class TestLocalIndexer(unittest.TestCase):
    """Pengujian struktur inverted index, frekuensi dokumen, dan penyimpanan disk."""

    def setUp(self):
        self.temp_dir = tempfile.mkdtemp()
        self.config = WorkerConfig(
            WORKER_ID="WORKER_TEST_INDEX",
            LOCAL_INDEX_PATH=self.temp_dir,
        )
        self.indexer = LocalIndexer(config=self.config)

    def tearDown(self):
        shutil.rmtree(self.temp_dir, ignore_errors=True)

    def test_inverted_index_structure(self):
        """Memverifikasi struktur format konseptual inverted index: {term: {doc_id: freq}}."""
        self.indexer.add_document("DOC001", {"sistem": 3, "terdistribusi": 2})
        self.indexer.add_document("DOC002", {"sistem": 1, "paralel": 4})

        expected_sistem = {"DOC001": 3, "DOC002": 1}
        expected_terdistribusi = {"DOC001": 2}
        expected_paralel = {"DOC002": 4}

        self.assertEqual(self.indexer.get_postings("sistem"), expected_sistem)
        self.assertEqual(self.indexer.get_postings("terdistribusi"), expected_terdistribusi)
        self.assertEqual(self.indexer.get_postings("paralel"), expected_paralel)

    def test_document_frequency_and_counts(self):
        """Menguji perhitungan total dokumen dan Document Frequency (DF)."""
        self.indexer.add_document("DOC001", {"komputasi": 2, "paralel": 1})
        self.indexer.add_document("DOC002", {"komputasi": 1, "jaringan": 3})
        self.indexer.add_document("DOC003", {"komputasi": 5, "socket": 2})

        self.assertEqual(self.indexer.get_total_documents(), 3)
        self.assertEqual(self.indexer.get_unique_terms_count(), 4)

        # 'komputasi' ada di 3 dokumen, 'paralel' ada di 1 dokumen
        self.assertEqual(self.indexer.get_document_frequency("komputasi"), 3)
        self.assertEqual(self.indexer.get_document_frequency("paralel"), 1)
        self.assertEqual(self.indexer.get_document_frequency("kata_tidak_ada"), 0)

    def test_save_and_load_index_disk(self):
        """Menguji proses persistensi Inverted Index ke file JSON dan pembacaan kembali."""
        self.indexer.add_document("DOC001", {"python": 2, "multiprocessing": 1})
        self.indexer.add_document("DOC002", {"python": 3, "socket": 1})

        saved_path = self.indexer.save_to_disk()
        self.assertTrue(Path(saved_path).exists())

        # Buat instance indexer baru dan muat dari disk
        indexer_loaded = LocalIndexer(config=self.config)
        success = indexer_loaded.load_from_disk(saved_path)

        self.assertTrue(success)
        self.assertEqual(indexer_loaded.get_total_documents(), 2)
        self.assertEqual(indexer_loaded.get_document_frequency("python"), 2)
        self.assertEqual(indexer_loaded.get_postings("python"), {"DOC001": 2, "DOC002": 3})

    def test_handle_empty_and_corrupt_index_file(self):
        """Menguji penanganan file indeks yang kosong atau rusak."""
        indexer = LocalIndexer(config=self.config)

        # File tidak ada
        self.assertFalse(indexer.load_from_disk(self.temp_dir + "/non_existent.json"))

        # File rusak (invalid JSON)
        corrupt_path = Path(self.temp_dir) / "corrupt_index.json"
        with open(corrupt_path, "w", encoding="utf-8") as f:
            f.write("INI BUKAN JSON {{{{")

        self.assertFalse(indexer.load_from_disk(str(corrupt_path)))


if __name__ == "__main__":
    unittest.main()
