"""Unit test untuk DocumentProcessor (Tokenisasi, Stopwords, Normalisasi, TF)."""

import unittest
from worker.document_processor import DocumentProcessor


class TestDocumentProcessor(unittest.TestCase):
    """Pengujian fungsionalitas pembersihan dan pemrosesan teks dokumen."""

    def setUp(self):
        self.processor = DocumentProcessor()

    def test_lowercase_and_tokenization(self):
        """Menguji konversi lowercase dan ekstraksi token alfanumerik tanpa tanda baca."""
        text = "Sistem Terdistribusi, Pemrosesan Paralel! Multiprocessing di Python."
        tokens = self.processor.clean_and_tokenize(text)

        # Kata stopwords seperti 'di' harus hilang
        self.assertNotIn("di", tokens)

        # Token harus lowercase
        self.assertIn("sistem", tokens)
        self.assertIn("terdistribusi", tokens)
        self.assertIn("pemrosesan", tokens)
        self.assertIn("paralel", tokens)
        self.assertIn("multiprocessing", tokens)
        self.assertIn("python", tokens)

    def test_stopwords_removal_indonesian_and_english(self):
        """Menguji pembersihan kata-kata stopwords bahasa Indonesia dan Inggris."""
        id_text = "ini adalah sebuah sistem yang dibangun untuk komputasi terdistribusi"
        id_tokens = self.processor.clean_and_tokenize(id_text)
        self.assertEqual(id_tokens, ["sistem", "dibangun", "komputasi", "terdistribusi"])

        en_text = "this is a distributed search engine with high performance and fault tolerance"
        en_tokens = self.processor.clean_and_tokenize(en_text)
        self.assertEqual(en_tokens, ["distributed", "search", "engine", "high", "performance", "fault", "tolerance"])

    def test_term_frequency_calculation(self):
        """Menguji kalkulasi frekuensi kemunculan setiap term."""
        tokens = ["sistem", "paralel", "sistem", "terdistribusi", "sistem"]
        tf = self.processor.calculate_term_frequencies(tokens)

        self.assertEqual(tf["sistem"], 3)
        self.assertEqual(tf["paralel"], 1)
        self.assertEqual(tf["terdistribusi"], 1)

    def test_process_document_metadata_preservation(self):
        """Memverifikasi bahwa doc_id dan filename dipertahankan dalam hasil pemrosesan."""
        content = "Arsitektur Master-Worker menghubungkan sembilan Worker fisik."
        result = self.processor.process_document(
            doc_id="DOC001",
            content=content,
            filename="master_worker.txt",
        )

        self.assertEqual(result["doc_id"], "DOC001")
        self.assertEqual(result["filename"], "master_worker.txt")
        self.assertGreater(result["tokens_count"], 0)
        self.assertIn("master-worker", result["term_frequencies"])

    def test_empty_and_whitespace_documents(self):
        """Menguji penanganan dokumen kosong atau hanya berisi spasi dan tanda baca."""
        empty_tokens = self.processor.clean_and_tokenize("")
        self.assertEqual(empty_tokens, [])

        punct_tokens = self.processor.clean_and_tokenize("!@#$%^&*()_+=-{}[]:;'\"<>,.?/")
        self.assertEqual(punct_tokens, [])


if __name__ == "__main__":
    unittest.main()
