"""Konfigurasi untuk Komputer Worker (PC 2-10).

Dapat diatur melalui environment variable, argumen CLI, atau nilai default file ini.
Setiap Worker fisik cukup memodifikasi WORKER_ID agar unik (contoh: WORKER_01 s.d. WORKER_09)
dan alamat IP Master sesuai hotspot Master.
"""

import os
from dataclasses import dataclass
from pathlib import Path
from shared.constants import (
    DEFAULT_HEARTBEAT_INTERVAL,
    DEFAULT_MASTER_PORT,
    DEFAULT_RECONNECT_DELAY,
)

_PACKAGE_ROOT = Path(__file__).resolve().parent.parent


def _resolve_worker_path(value: str, worker_id: str) -> str:
    path = Path(value).expanduser()
    if not path.is_absolute():
        path = _PACKAGE_ROOT / path
    return str((path / worker_id).resolve())


@dataclass
class WorkerConfig:
    """Struktur data konfigurasi Worker Node."""

    # Identitas Unik Worker (Wajib unik untuk setiap komputer fisik)
    WORKER_ID: str = os.getenv("WORKER_ID", "WORKER_01")

    # Alamat IP Komputer Master (Contoh Hotspot: 192.168.137.1)
    MASTER_HOST: str = os.getenv("MASTER_HOST", "")

    # Port TCP Master (Default: 5000)
    MASTER_PORT: int = int(os.getenv("MASTER_PORT", DEFAULT_MASTER_PORT))

    # Interval pengiriman detak jantung ke Master (detik)
    HEARTBEAT_INTERVAL: float = float(os.getenv("HEARTBEAT_INTERVAL", DEFAULT_HEARTBEAT_INTERVAL))

    # Jeda waktu sebelum mencoba reconnect saat koneksi putus (detik)
    RECONNECT_DELAY: float = float(os.getenv("RECONNECT_DELAY", DEFAULT_RECONNECT_DELAY))

    # Port lokal Worker jika dibutuhkan
    WORKER_PORT: int = int(os.getenv("WORKER_PORT", 5001))

    # Maksimum proses paralel multiprocessing (0 = otomatis sesuai jumlah CPU Cores)
    MAX_PROCESSES: int = int(os.getenv("MAX_PROCESSES", 0))

    # Path penyimpanan lokal untuk dokumen yang dialokasikan Master
    LOCAL_DATASET_PATH: str = os.getenv("LOCAL_DATASET_PATH", "dataset/documents")

    # Path penyimpanan file Inverted Index lokal
    LOCAL_INDEX_PATH: str = os.getenv("LOCAL_INDEX_PATH", "indexes")

    def __post_init__(self):
        self.LOCAL_DATASET_PATH = _resolve_worker_path(
            self.LOCAL_DATASET_PATH,
            self.WORKER_ID,
        )
        self.LOCAL_INDEX_PATH = _resolve_worker_path(
            self.LOCAL_INDEX_PATH,
            self.WORKER_ID,
        )


# Instance default konfigurasi
default_worker_config = WorkerConfig()
