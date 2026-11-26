"""Konfigurasi untuk Komputer Master (PC 1).

Menyediakan pengaturan parameter jaringan, timeout, dan toleransi sistem.
Dapat disesuaikan melalui environment variables atau parameter CLI saat startup.
"""

import math
import os
from dataclasses import dataclass
from shared.constants import (
    DEFAULT_EXPECTED_WORKERS,
    DEFAULT_HEARTBEAT_INTERVAL,
    DEFAULT_HEARTBEAT_TIMEOUT,
    DEFAULT_MASTER_HOST,
    DEFAULT_MASTER_PORT,
    DEFAULT_TASK_TIMEOUT,
)


@dataclass
class MasterConfig:
    """Struktur data konfigurasi Master Node."""

    # Bind host untuk TCP Server (Default: 0.0.0.0 agar mendengarkan seluruh interface)
    MASTER_HOST: str = os.getenv("MASTER_HOST", DEFAULT_MASTER_HOST)

    # Port TCP yang dibuka untuk komunikasi dengan Worker (Default: 5000)
    MASTER_PORT: int = int(os.getenv("MASTER_PORT", DEFAULT_MASTER_PORT))

    # Jumlah Worker fisik target dalam jaringan
    EXPECTED_WORKERS: int = int(os.getenv("EXPECTED_WORKERS", DEFAULT_EXPECTED_WORKERS))

    # Interval heartbeat yang diharapkan dari Worker (detik)
    HEARTBEAT_INTERVAL: float = float(os.getenv("HEARTBEAT_INTERVAL", DEFAULT_HEARTBEAT_INTERVAL))

    # Batas toleransi Worker dianggap mati/OFFLINE jika tidak ada heartbeat (Default: 9.0s)
    HEARTBEAT_TIMEOUT: float = float(os.getenv("HEARTBEAT_TIMEOUT", DEFAULT_HEARTBEAT_TIMEOUT))

    # Batas waktu mulai assignment dan jeda progres aktif sebelum retry (detik)
    TASK_TIMEOUT: float = float(os.getenv("TASK_TIMEOUT", DEFAULT_TASK_TIMEOUT))

    def __post_init__(self):
        if not math.isfinite(self.TASK_TIMEOUT) or self.TASK_TIMEOUT <= 0:
            raise ValueError("TASK_TIMEOUT must be a finite positive number.")


# Instance default konfigurasi
default_config = MasterConfig()
