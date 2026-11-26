"""Entry point utama untuk menjalankan aplikasi Master pada PC 1.

Tanggung Jawab:
- Parsing argumen CLI (--host, --port, --heartbeat-timeout).
- Menginisialisasi konfigurasi Master.
- Menjalankan Master TCP Server (WorkerManager).
- Menjalankan Heartbeat Timeout Monitor (FaultToleranceManager).
- Membuka Command Line Interface (MasterCLI) interaktif.
"""

import argparse
import os
import sys
from pathlib import Path

# Pastikan root direktori proyek ada di sys.path agar import shared berfungsi
ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

from shared.constants import DEFAULT_MASTER_HOST, DEFAULT_MASTER_PORT, DEFAULT_HEARTBEAT_TIMEOUT
from master.config import MasterConfig
from master.fault_tolerance import FaultToleranceManager
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager
from master.cli import MasterCLI
from master.search_coordinator import SearchCoordinator


def parse_arguments(argv=None) -> MasterConfig:
    """Membaca parameter dari argumen terminal CLI."""
    parser = argparse.ArgumentParser(
        description="Distributed Search Engine - Master Node Controller (PC 1)"
    )
    parser.add_argument(
        "--host",
        type=str,
        default=os.getenv("MASTER_HOST", DEFAULT_MASTER_HOST),
        help="Alamat IP bind Master TCP Server (default: 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=os.getenv("MASTER_PORT", DEFAULT_MASTER_PORT),
        help="Port TCP Master (default: 5000)",
    )
    parser.add_argument(
        "--heartbeat-timeout",
        type=float,
        default=os.getenv("HEARTBEAT_TIMEOUT", DEFAULT_HEARTBEAT_TIMEOUT),
        help="Batas waktu toleransi heartbeat sebelum Worker dianggap OFFLINE (default: 9.0s)",
    )
    parser.add_argument(
        "--expected-workers",
        type=int,
        default=os.getenv("EXPECTED_WORKERS", 9),
        help="Target jumlah worker fisik (default: 9)",
    )

    args = parser.parse_args(argv)

    return MasterConfig(
        MASTER_HOST=args.host,
        MASTER_PORT=args.port,
        HEARTBEAT_TIMEOUT=args.heartbeat_timeout,
        EXPECTED_WORKERS=args.expected_workers,
    )


def main():
    """Fungsi utama peluncur Master Node."""
    config = parse_arguments()

    # 1. Inisialisasi Server WorkerManager
    worker_manager = WorkerManager(config=config)
    worker_manager.start_server()

    # 2. Inisialisasi Fault Tolerance Heartbeat Monitor
    fault_tolerance = FaultToleranceManager(
        config=config,
        worker_manager=worker_manager,
    )
    fault_tolerance.start_heartbeat_monitor()

    # 3. Inisialisasi Task Scheduler, Load Balancer, dan Index Coordinator
    task_scheduler = TaskScheduler(config=config)
    load_balancer = DynamicLoadBalancer()
    index_coordinator = IndexCoordinator(
        config=config,
        worker_manager=worker_manager,
        task_scheduler=task_scheduler,
        load_balancer=load_balancer,
    )
    search_coordinator = SearchCoordinator(worker_manager=worker_manager)

    # 4. Jalankan Terminal CLI Interaktif
    cli = MasterCLI(
        config=config,
        worker_manager=worker_manager,
        task_scheduler=task_scheduler,
        load_balancer=load_balancer,
        index_coordinator=index_coordinator,
        search_coordinator=search_coordinator,
    )
    try:
        cli.start()
    finally:
        # Bersihkan background thread dan koneksi saat keluar
        if index_coordinator.is_indexing:
            index_coordinator.stop_session()
        fault_tolerance.stop_heartbeat_monitor()
        worker_manager.stop_server()


if __name__ == "__main__":
    main()
