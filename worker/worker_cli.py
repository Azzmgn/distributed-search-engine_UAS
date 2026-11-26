"""Antarmuka terminal status dan banner untuk Komputer Worker (PC 2-10)."""

from worker.config import WorkerConfig
from worker.resource_monitor import ResourceMonitor


class WorkerCLI:
    """Tampilan status dan banner untuk Worker Node."""

    def __init__(self, config: WorkerConfig):
        self.config = config

    def display_banner(self):
        """Menampilkan banner identitas dan hardware perangkat lokal."""
        specs = ResourceMonitor.get_hardware_specs()
        print("=" * 80)
        print(f"     DISTRIBUTED SEARCH ENGINE - WORKER NODE: {self.config.WORKER_ID}")
        print(f"     Target Master : {self.config.MASTER_HOST}:{self.config.MASTER_PORT}")
        print(f"     Hostname      : {specs['hostname']}")
        print(f"     Hardware      : {specs['cpu_cores_logical']} Cores ({specs['cpu_cores_physical']} Fisik) | RAM: {specs['ram_total_mb']} MB")
        print(f"     OS Platform   : {specs['os']}")
        print(f"     Heartbeat     : Setiap {self.config.HEARTBEAT_INTERVAL}s | Auto-Reconnect: {self.config.RECONNECT_DELAY}s")
        print("=" * 80)
        print("Worker aktif dan siap beroperasi. Tekan Ctrl+C untuk menghentikan program.\n")
