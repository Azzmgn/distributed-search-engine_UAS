"""Pembuat dan pengelola Inverted Index lokal pada Worker.

Format Konseptual Indeks:
{
    "sistem": {
        "DOC001": 3,
        "DOC002": 1
    },
    "terdistribusi": {
        "DOC001": 2
    }
}

Tanggung Jawab:
- Membangun struktur data Inverted Index dari term frequencies hasil preprocessing.
- Menghitung total dokumen terindeks.
- Menghitung Document Frequency (DF) untuk setiap term.
- Menyimpan Inverted Index ke file JSON lokal di folder `indexes/`.
- Membaca kembali indeks yang tersimpan di disk.
- Menangani file indeks kosong atau corrupt secara aman.
"""

import json
import os
import threading
from copy import deepcopy
from pathlib import Path
from typing import Any, Dict, List, Optional

from shared.logger import setup_logger
from worker.config import WorkerConfig

logger = setup_logger("LocalIndexer")


class LocalIndexer:
    """Mengelola Inverted Index lokal di penyimpanan komputer Worker."""

    def __init__(self, config: Optional[WorkerConfig] = None):
        self.config = config
        # Inverted Index: { token: { doc_id: term_frequency } }
        self.index: Dict[str, Dict[str, int]] = {}
        # Metadata dokumen: { doc_id: { "filename": str, "tokens_count": int } }
        self.doc_metadata: Dict[str, Dict[str, Any]] = {}
        self._lock = threading.RLock()

        # Direktori penyimpanan indeks lokal (default: indexes/)
        self.storage_dir = (
            Path(config.LOCAL_INDEX_PATH)
            if config
            else Path(__file__).resolve().parent.parent / "indexes"
        )
        self.storage_dir.mkdir(parents=True, exist_ok=True)

    def add_document(
        self,
        doc_id: str,
        term_frequencies: Dict[str, int],
        metadata: Optional[Dict[str, Any]] = None,
    ):
        """Menambahkan satu dokumen beserta term frequencies ke Inverted Index."""
        if not doc_id:
            return

        with self._lock:
            self.doc_metadata[doc_id] = metadata or {
                "tokens_count": sum(term_frequencies.values()) if term_frequencies else 0
            }

            for term, freq in term_frequencies.items():
                if term not in self.index:
                    self.index[term] = {}
                self.index[term][doc_id] = freq

    def add_documents_batch(self, processed_docs: List[Dict[str, Any]]):
        """Menambahkan kumpulan dokumen hasil preprocessing sekaligus."""
        with self._lock:
            for doc in processed_docs:
                doc_id = doc.get("doc_id")
                term_freqs = doc.get("term_frequencies", {})
                metadata = {
                    "filename": doc.get("filename"),
                    "tokens_count": doc.get("tokens_count", 0),
                    "snippet": doc.get("snippet", ""),
                }
                self.add_document(doc_id=doc_id, term_frequencies=term_freqs, metadata=metadata)

    def get_total_documents(self) -> int:
        """Mengembalikan total jumlah dokumen yang telah diindeks."""
        with self._lock:
            return len(self.doc_metadata)

    def get_unique_terms_count(self) -> int:
        """Mengembalikan jumlah token unik dalam indeks."""
        with self._lock:
            return len(self.index)

    def get_document_frequency(self, term: str) -> int:
        """Menghitung Document Frequency (DF): jumlah dokumen yang memuat term tertentu."""
        term_lower = term.lower().strip()
        with self._lock:
            if term_lower in self.index:
                return len(self.index[term_lower])
            return 0

    def get_postings(self, term: str) -> Dict[str, int]:
        """Mengambil daftar posting dokumen dan frekuensi kemunculan untuk term tertentu."""
        term_lower = term.lower().strip()
        with self._lock:
            return dict(self.index.get(term_lower, {}))

    def get_index_snapshot(self) -> Dict[str, Any]:
        """Mengambil snapshot indeks yang konsisten untuk pencarian saat indexing berlangsung."""
        with self._lock:
            return {
                "index": deepcopy(self.index),
                "documents": deepcopy(self.doc_metadata),
            }

    def get_default_index_filepath(self) -> Path:
        """Mengembalikan path file default untuk penyimpanan indeks worker ini."""
        worker_id = self.config.WORKER_ID if self.config else "default"
        return self.storage_dir / f"index_{worker_id}.json"

    def save_to_disk(self, filepath: Optional[str] = None) -> str:
        """Menyimpan Inverted Index dan metadata dokumen ke file JSON di disk lokal."""
        target_path = Path(filepath) if filepath else self.get_default_index_filepath()
        target_path.parent.mkdir(parents=True, exist_ok=True)

        snapshot = self.get_index_snapshot()
        payload = {
            "worker_id": self.config.WORKER_ID if self.config else "UNKNOWN",
            "total_documents": len(snapshot["documents"]),
            "unique_terms": len(snapshot["index"]),
            "documents": snapshot["documents"],
            "index": snapshot["index"],
        }

        try:
            with open(target_path, "w", encoding="utf-8") as f:
                json.dump(payload, f, indent=2, ensure_ascii=False)
            logger.info(
                f"Inverted Index berhasil disimpan ke {target_path} "
                f"({self.get_total_documents()} dokumen, {self.get_unique_terms_count()} term unik)"
            )
            return str(target_path)
        except OSError as err:
            logger.error(f"Gagal menyimpan Inverted Index ke {target_path}: {err}")
            raise

    def load_from_disk(self, filepath: Optional[str] = None) -> bool:
        """Membaca Inverted Index dari file JSON disk lokal secara aman."""
        target_path = Path(filepath) if filepath else self.get_default_index_filepath()

        if not target_path.exists() or not target_path.is_file():
            logger.warning(f"File indeks tidak ditemukan pada {target_path}. Indeks tetap kosong.")
            return False

        try:
            with open(target_path, "r", encoding="utf-8") as f:
                data = json.load(f)

            if not isinstance(data, dict):
                logger.error(f"Format file indeks {target_path} tidak valid (bukan JSON dictionary).")
                return False

            with self._lock:
                self.index = data.get("index", {})
                self.doc_metadata = data.get("documents", {})

            logger.info(
                f"Inverted Index berhasil dimuat dari {target_path} "
                f"({self.get_total_documents()} dokumen, {self.get_unique_terms_count()} term unik)"
            )
            return True
        except (json.JSONDecodeError, UnicodeDecodeError) as err:
            logger.error(f"File indeks {target_path} rusak atau bukan JSON valid: {err}")
            return False
        except OSError as err:
            logger.error(f"Gagal membaca file indeks {target_path}: {err}")
            return False
