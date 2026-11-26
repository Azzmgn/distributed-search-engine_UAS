"""Pemantau sumber daya sistem (CPU, RAM, dan Core) pada Worker.

Tanggung Jawab:
- Mendeteksi nama hostname komputer Worker.
- Membaca jumlah Core CPU fisik dan logis.
- Mengukur kapasitas RAM total dan persentase RAM terpakai.
- Mengukur persentase penggunaan CPU secara berkala.
- Menyediakan snapshot metrik untuk dilaporkan dalam Register & Heartbeat ke Master.
"""

import os
import platform
import socket
from typing import Any, Dict

try:
    import psutil
except ImportError:
    psutil = None


class ResourceMonitor:
    """Mengukur utilisasi hardware perangkat lokal komputer Worker."""

    @staticmethod
    def get_hostname() -> str:
        """Mengambil nama host komputer."""
        try:
            return socket.gethostname()
        except Exception:
            return platform.node() or "unknown-host"

    @classmethod
    def get_hardware_specs(cls) -> Dict[str, Any]:
        """Mengambil spesifikasi statis perangkat komputer Worker."""
        cpu_count_logical = os.cpu_count() or 1
        cpu_count_physical = (
            psutil.cpu_count(logical=False) if psutil else cpu_count_logical
        ) or cpu_count_logical

        total_ram_mb = (
            round(psutil.virtual_memory().total / (1024 * 1024))
            if psutil
            else 2048
        )

        initial_cpu = psutil.cpu_percent(interval=0.1) if psutil else 0.0
        initial_ram = psutil.virtual_memory().percent if psutil else 0.0

        return {
            "hostname": cls.get_hostname(),
            "cpu_cores_logical": cpu_count_logical,
            "cpu_cores_physical": cpu_count_physical,
            "ram_total_mb": total_ram_mb,
            "cpu_percent": initial_cpu,
            "ram_percent": initial_ram,
            "os": f"{platform.system()} {platform.release()}",
            "python_version": platform.python_version(),
        }

    @staticmethod
    def get_current_metrics() -> Dict[str, Any]:
        """Mengambil metrik dinamis penggunaan CPU dan RAM saat ini."""
        cpu_percent = psutil.cpu_percent(interval=None) if psutil else 0.0
        ram_percent = psutil.virtual_memory().percent if psutil else 0.0

        return {
            "cpu_percent": cpu_percent,
            "ram_percent": ram_percent,
        }
