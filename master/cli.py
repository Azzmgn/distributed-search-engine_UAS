"""Antarmuka Command Line Interface (CLI) interaktif untuk Komputer Master (PC 1).

Tanggung Jawab:
- Menampilkan status koneksi seluruh Worker fisik.
- Menyediakan perintah terminal untuk:
  - `status` / `list`: tabel status seluruh Worker terhubung.
  - `index [path] [batch_size]`: memulai proses pengindeksan korpus dokumen secara terdistribusi.
  - `tasks`: menampilkan status seluruh task chunk (PENDING, ASSIGNED, COMPLETED, FAILED).
  - `distribution`: menampilkan rekapitulasi alokasi beban per Worker.
  - `progress`: menampilkan persentase dokumen selesai, tertunda, dan durasi proses.
  - `summary`: ringkasan cepat status sistem.
  - `help`: panduan perintah.
  - `clear`: membersihkan layar.
  - `exit` / `quit`: menghentikan Master.
"""

import os
import sys
import time
from typing import TYPE_CHECKING, Any, Dict, Optional

from shared.constants import TaskState, WorkerStatus
from master.config import MasterConfig
from master.index_coordinator import IndexCoordinator
from master.load_balancer import DynamicLoadBalancer
from master.search_coordinator import SearchCoordinator
from master.task_scheduler import TaskScheduler
from master.worker_manager import WorkerManager

if TYPE_CHECKING:
    from benchmarks.runner import BenchmarkRunner


class MasterCLI:
    """Antarmuka CLI interaktif Master Node Controller."""

    def __init__(
        self,
        config: MasterConfig,
        worker_manager: WorkerManager,
        task_scheduler: Optional[TaskScheduler] = None,
        load_balancer: Optional[DynamicLoadBalancer] = None,
        index_coordinator: Optional[IndexCoordinator] = None,
        search_coordinator: Optional[SearchCoordinator] = None,
        benchmark_runner: Optional["BenchmarkRunner"] = None,
    ):
        self.config = config
        self.worker_manager = worker_manager
        self.task_scheduler = task_scheduler
        self.load_balancer = load_balancer
        self.index_coordinator = index_coordinator
        self.search_coordinator = search_coordinator
        self.benchmark_runner = benchmark_runner
        self.is_running = True

    def display_banner(self):
        """Menampilkan banner informasi sistem Master."""
        print("=" * 85)
        print("     DISTRIBUTED SEARCH ENGINE - MASTER CONTROLLER (PC 1)")
        print(f"     Bind Address : {self.config.MASTER_HOST}:{self.config.MASTER_PORT}")
        print(f"     Target Nodes : {self.config.EXPECTED_WORKERS} Worker Komputer Fisik")
        print("=" * 85)
        print("Ketik 'help' untuk daftar perintah, atau 'index' untuk memulai indexing dataset.")

    def show_help(self):
        """Menampilkan daftar perintah terminal."""
        print("\nDAFTAR PERINTAH MASTER CLI:")
        print("  status / list              : Menampilkan tabel status seluruh Worker terdaftar")
        print("  index [dir] [batch_size]   : Memulai pengindeksan dokumen (default: dataset/documents batch=10)")
        print("  search <kata kunci>        : Mencari dokumen pada indeks Worker yang tersedia")
        print("  benchmark [dir] [query...] : Bandingkan Sequential, Local Parallel, dan Worker aktif")
        print("  scalability [dir] [query...]: Uji skala Worker 1, 2, 4, 6, dan 9")
        print("  tasks                      : Menampilkan status seluruh unit task pengindeksan")
        print("  distribution               : Menampilkan alokasi beban dan statistik per Worker")
        print("  progress                   : Menampilkan progres persentase dokumen dan durasi proses")
        print("  summary                    : Menampilkan ringkasan singkat sistem")
        print("  clear                      : Membersihkan tampilan layar terminal")
        print("  help                       : Menampilkan panduan perintah ini")
        print("  exit / quit                : Menghentikan Master dan keluar dari aplikasi")

    def show_status(self):
        """Menampilkan tabel status Worker yang terhubung."""
        workers = self.worker_manager.get_all_workers()
        now = time.time()

        print("\n" + "=" * 115)
        print(
            f"{'WORKER ID':<15} | {'ALAMAT IP':<21} | {'STATUS':<9} | {'CORES':<6} | "
            f"{'RAM (MB)':<9} | {'CPU %':<7} | {'RAM %':<7} | {'ACTIVE':<7} | {'LAST HEARTBEAT'}"
        )
        print("-" * 115)

        if not workers:
            print("  Belum ada Worker yang terhubung. Menunggu koneksi dari PC 2-10...")
        else:
            for w_id in sorted(workers.keys()):
                w = workers[w_id]
                specs = w.get("specs", {})
                metrics = w.get("metrics", {})
                status = w.get("status", WorkerStatus.OFFLINE)
                cores = specs.get("cpu_cores_logical", "-")
                ram = specs.get("ram_total_mb", "-")
                cpu_p = metrics.get("cpu_percent", 0.0)
                ram_p = metrics.get("ram_percent", 0.0)
                active = w.get("active_tasks_count", 0)

                diff = now - w["last_heartbeat_time"]
                heartbeat_str = f"{diff:.1f}s lalu" if diff < 60 else f"{int(diff//60)}m lalu"

                if status == WorkerStatus.OFFLINE:
                    heartbeat_str = "DISCONNECTED"

                print(
                    f"{w_id:<15} | {w['address']:<21} | {status:<9} | {str(cores):<6} | "
                    f"{str(ram):<9} | {f'{cpu_p}%':<7} | {f'{ram_p}%':<7} | {str(active):<7} | {heartbeat_str}"
                )

        online_count = self.worker_manager.get_online_workers_count()
        print("=" * 115)
        print(f"Total Worker Terdaftar: {len(workers)} | Status ONLINE: {online_count}/{self.config.EXPECTED_WORKERS}\n")

    def start_indexing(self, args: list):
        """Memulai proses pengindeksan dokumen terdistribusi."""
        if not self.index_coordinator:
            print("[ERROR] IndexCoordinator belum diinisialisasi pada Master.")
            return

        if len(args) > 2:
            print("[ERROR] Format perintah: index [dir] [batch_size]")
            return

        dataset_path = args[0] if len(args) > 0 else "dataset/documents"
        try:
            batch_size = int(args[1]) if len(args) > 1 else 10
        except ValueError:
            print("[ERROR] batch_size harus berupa bilangan bulat positif.")
            return
        if batch_size <= 0:
            print("[ERROR] batch_size harus berupa bilangan bulat positif.")
            return

        online_workers = self.worker_manager.get_online_workers_count()
        if online_workers == 0:
            print("[WARNING] Tidak ada Worker yang berstatus ONLINE! Harap hubungkan Worker terlebih dahulu.")
            return

        print(f"\n[CLI] Memulai pengindeksan korpus dari '{dataset_path}'...")
        print(f"[CLI] Batch size: {batch_size} dokumen/task | Worker Aktif: {online_workers}")

        success = self.index_coordinator.start_indexing_session(
            dataset_path=dataset_path,
            batch_size=batch_size,
        )

        if success:
            print("[CLI] Sesi indexing berhasil diluncurkan! Ketik 'progress' atau 'tasks' untuk memantau.")
        else:
            print("[ERROR] Gagal memulai sesi indexing.")

    def show_tasks(self):
        """Menampilkan daftar seluruh unit tugas (tasks)."""
        if not self.task_scheduler:
            print("[ERROR] TaskScheduler belum tersedia.")
            return

        tasks = self.task_scheduler.get_all_tasks()
        if not tasks:
            print("\n[INFO] Belum ada task yang dibuat. Jalankan perintah 'index' untuk memulai.")
            return

        print("\n" + "=" * 105)
        print(
            f"{'TASK ID':<12} | {'STATUS':<11} | {'WORKER':<15} | {'DOCS':<6} | "
            f"{'DURASI (s)':<11} | {'RETRY':<6} | {'KETERANGAN'}"
        )
        print("-" * 105)

        for t_id in sorted(tasks.keys()):
            t = tasks[t_id]
            worker_display = t["assigned_worker"] or "-"
            duration_str = f"{t['duration_sec']:.3f}" if t["duration_sec"] > 0 else "-"
            notes = t["error_message"] or ("Selesai" if t["status"] == TaskState.COMPLETED else "-")

            print(
                f"{t_id:<12} | {t['status']:<11} | {worker_display:<15} | {t['docs_count']:<6} | "
                f"{duration_str:<11} | {t['retry_count']:<6} | {notes}"
            )

        stats = self.task_scheduler.get_task_statistics()
        print("=" * 105)
        print(
            f"Rekap: Total {stats['total_tasks']} Tasks | Selesai: {stats['completed_tasks']} | "
            f"Pending: {stats['pending_tasks']} | Running/Assigned: {stats['assigned_tasks'] + stats['running_tasks']} | "
            f"Gagal: {stats['failed_tasks']}\n"
        )

    def show_distribution(self):
        """Menampilkan alokasi beban kerja dan hasil pemrosesan per Worker."""
        if not self.task_scheduler:
            print("[ERROR] TaskScheduler belum tersedia.")
            return

        summary = self.task_scheduler.get_worker_task_summary()
        workers = self.worker_manager.get_all_workers()

        print("\n" + "=" * 115)
        print("                 DISTRIBUSI BEBAN KERJA PER WORKER (DYNAMIC LOAD BALANCING)")
        print("=" * 115)
        print(
            f"{'WORKER ID':<15} | {'STATUS':<8} | {'CORES':<6} | {'ASSIGNED':<9} | "
            f"{'COMPLETED':<10} | {'FAILED':<7} | {'DOCS PROCESSED':<15} | {'TOTAL DURATION'}"
        )
        print("-" * 115)

        if not workers and not summary:
            print("  Belum ada data distribusi tugas.")
        else:
            all_ids = sorted(set(list(workers.keys()) + list(summary.keys())))
            for w_id in all_ids:
                w_stat = summary.get(w_id, {
                    "assigned_tasks": 0,
                    "completed_tasks": 0,
                    "failed_tasks": 0,
                    "docs_processed": 0,
                    "total_duration_sec": 0.0,
                })
                w_info = workers.get(w_id, {})
                status = w_info.get("status", WorkerStatus.OFFLINE)
                cores = w_info.get("specs", {}).get("cpu_cores_logical", "-")
                tot_dur = f"{w_stat['total_duration_sec']:.3f}s"

                print(
                    f"{w_id:<15} | {status:<8} | {str(cores):<6} | {w_stat['assigned_tasks']:<9} | "
                    f"{w_stat['completed_tasks']:<10} | {w_stat['failed_tasks']:<7} | "
                    f"{w_stat['docs_processed']:<15} | {tot_dur}"
                )

        print("=" * 115 + "\n")

    def show_progress(self):
        """Menampilkan progres pengindeksan saat ini."""
        if not self.index_coordinator:
            print("[ERROR] IndexCoordinator belum tersedia.")
            return

        stats = self.index_coordinator.get_session_stats()
        total_docs = stats.get("total_docs", 0)
        processed_docs = stats.get("processed_docs", 0)
        progressed_docs = stats.get("progressed_docs", processed_docs)
        pending_docs = stats.get("pending_docs", 0)
        failed_tasks = stats.get("failed_tasks", 0)
        pct = stats.get("progress_percent", 0.0)
        elapsed = stats.get("elapsed_time_sec", 0.0)
        is_indexing = stats.get("is_indexing", False)

        # Bar visual
        bar_len = 30
        filled_len = int(round(bar_len * (pct / 100.0)))
        bar = "#" * filled_len + "-" * (bar_len - filled_len)

        if is_indexing:
            status_str = "SEDANG BERJALAN..."
        elif failed_tasks:
            status_str = f"GAGAL ({failed_tasks} task)"
        else:
            status_str = "SELESAI" if total_docs > 0 and pending_docs == 0 else "IDLE"

        print("\n" + "=" * 65)
        print("              PROGRES DOKUMEN INDEXING")
        print("=" * 65)
        print(f" Status Sesi        : {status_str}")
        print(f" Progress           : [{bar}] {pct:.1f}%")
        print(f" Total Dokumen      : {total_docs} dokumen")
        print(f" Dokumen Selesai    : {processed_docs} dokumen")
        print(f" Dokumen Terprogres : {progressed_docs} dokumen")
        print(f" Dokumen Tertunda   : {pending_docs} dokumen")
        print(f" Durasi Waktu       : {elapsed:.2f} detik")
        print("=" * 65 + "\n")

    def show_summary(self):
        """Menampilkan ringkasan cepat status worker dan indexing."""
        online_count = self.worker_manager.get_online_workers_count()
        workers = self.worker_manager.get_all_workers()
        print(f"[SUMMARY] Worker ONLINE: {online_count}/{self.config.EXPECTED_WORKERS} (Total terdaftar: {len(workers)})")
        if self.index_coordinator:
            stats = self.index_coordinator.get_session_stats()
            print(
                f"[SUMMARY] Indexing: {stats.get('progressed_docs', stats['processed_docs'])}/"
                f"{stats['total_docs']} dokumen "
                f"({stats['progress_percent']:.1f}%) | Durasi: {stats['elapsed_time_sec']}s"
            )

    def search(self, query: str):
        """Menjalankan pencarian terdistribusi dan mencetak Top 10 hasil."""
        if not self.search_coordinator:
            print("[ERROR] SearchCoordinator belum tersedia.")
            return
        if not query.strip():
            print("[ERROR] Gunakan format: search <kata kunci>")
            return

        result = self.search_coordinator.execute_search(query, top_k=10)
        print("\n" + "=" * 85)
        print(f" Query               : {result['query']}")
        print(
            f" Worker merespons    : {result['workers_responded']}/"
            f"{result['workers_targeted']}"
        )
        print(f" Dokumen cocok       : {result['total_matches']}")
        print(f" Waktu pencarian     : {result['elapsed_time_sec']:.4f} detik")
        if result["unavailable_workers"]:
            print(
                " Worker tidak tersedia: "
                + ", ".join(result["unavailable_workers"])
            )
        if result["workers_without_index"]:
            print(
                " Worker tanpa indeks : "
                + ", ".join(result["workers_without_index"])
            )
        if result["worker_errors"]:
            for worker_id, error in sorted(result["worker_errors"].items()):
                print(f" Error {worker_id}: {error}")
        print(f" Ranking             : {result['ranking_scope']}")
        print("-" * 85)

        if not result["results"]:
            print("Tidak ada dokumen yang cocok.")
        else:
            for rank, document in enumerate(result["results"], start=1):
                print(
                    f"{rank:>2}. {document['doc_id']} | {document['filename']} "
                    f"| skor {document['score']:.6f}"
                )
                snippet = document.get("snippet", "").strip()
                if snippet:
                    print(f"    {snippet}")
        print("=" * 85 + "\n")

    def run_benchmark(self, args: list):
        """Membandingkan metode lokal dengan distribusi TCP Worker yang aktif."""
        benchmark_runner = self._get_benchmark_runner()
        if not benchmark_runner:
            return
        from benchmarks.runner import DEFAULT_QUERIES

        dataset_path = args[0] if args else "dataset/documents"
        queries = [" ".join(args[1:])] if len(args) > 1 else DEFAULT_QUERIES
        if any(not query.strip() for query in queries):
            print("[ERROR] Query benchmark tidak boleh kosong.")
            return
        try:
            benchmark_runner.run_comparison(
                dataset_path=dataset_path,
                queries=queries,
            )
        except (OSError, ValueError, RuntimeError) as err:
            print(f"[ERROR] Benchmark gagal: {err}")

    def _get_benchmark_runner(self):
        if self.benchmark_runner:
            return self.benchmark_runner
        try:
            from benchmarks.runner import BenchmarkRunner
        except ImportError as err:
            print(f"[ERROR] Komponen benchmark opsional tidak tersedia: {err}")
            return None

        self.benchmark_runner = BenchmarkRunner(
            worker_manager=self.worker_manager,
            index_coordinator=self.index_coordinator,
            search_coordinator=self.search_coordinator,
        )
        return self.benchmark_runner

    def run_scalability_benchmark(self, args: list):
        """Menjalankan benchmark hanya untuk jumlah Worker yang benar-benar online."""
        benchmark_runner = self._get_benchmark_runner()
        if not benchmark_runner:
            return
        from benchmarks.runner import (
            DEFAULT_QUERIES,
            DEFAULT_SCALABILITY_WORKERS,
        )

        dataset_path = args[0] if args else "dataset/documents"
        queries = [" ".join(args[1:])] if len(args) > 1 else DEFAULT_QUERIES
        if any(not query.strip() for query in queries):
            print("[ERROR] Query benchmark tidak boleh kosong.")
            return
        try:
            benchmark_runner.run_scalability_suite(
                dataset_path=dataset_path,
                queries=queries,
                worker_variations=DEFAULT_SCALABILITY_WORKERS,
            )
        except (OSError, ValueError, RuntimeError) as err:
            print(f"[ERROR] Scalability benchmark gagal: {err}")

    def start(self):
        """Menjalankan loop interaksi CLI."""
        self.display_banner()
        while self.is_running:
            try:
                line = input("Master> ").strip()
                if not line:
                    continue

                parts = line.split()
                cmd = parts[0].lower()
                args = parts[1:]

                if cmd in ["status", "list"]:
                    self.show_status()
                elif cmd in ["index", "start_index"]:
                    self.start_indexing(args)
                elif cmd == "tasks":
                    self.show_tasks()
                elif cmd in ["distribution", "dist"]:
                    self.show_distribution()
                elif cmd == "progress":
                    self.show_progress()
                elif cmd == "search":
                    self.search(" ".join(args))
                elif cmd == "benchmark":
                    self.run_benchmark(args)
                elif cmd == "scalability":
                    self.run_scalability_benchmark(args)
                elif cmd == "summary":
                    self.show_summary()
                elif cmd == "help":
                    self.show_help()
                elif cmd == "clear":
                    os.system("cls" if os.name == "nt" else "clear")
                    self.display_banner()
                elif cmd in ["exit", "quit"]:
                    print("[CLI] Menghentikan Master Controller...")
                    self.is_running = False
                else:
                    print(f"[WARNING] Perintah '{cmd}' tidak dikenali. Ketik 'help' untuk panduan.")
            except (KeyboardInterrupt, EOFError):
                print("\n[CLI] Sinyal penghentian diterima. Menutup Master...")
                self.is_running = False
                break
