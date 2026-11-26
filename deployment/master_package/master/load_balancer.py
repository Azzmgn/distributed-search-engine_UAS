"""Dynamic Load Balancer pada Master.

Tanggung Jawab:
- Memperhitungkan profil perangkat Worker yang heterogen (Core CPU & RAM).
- Memantau kondisi beban dinamis saat ini (CPU utilization %, RAM utilization %, Active Tasks).
- Menghitung Skor Kesiapan (Readiness Score) yang terukur dan mudah dijelaskan untuk laporan UAS.
- Memilih Worker paling optimal untuk menerima batch task berikutnya secara dinamis.
- Mencegah alokasi tugas ke Worker yang OFFLINE atau yang telah mencapai batas maksimal tugas aktif.
"""

from typing import Any, Dict, List, Optional
from shared.constants import WorkerStatus
from shared.logger import setup_logger

logger = setup_logger("DynamicLoadBalancer")


class DynamicLoadBalancer:
    """Mengatur strategi penyeimbangan beban dinamis ke Worker berdasarkan kapasitas dan beban aktual."""

    def __init__(self, max_active_tasks_per_worker: int = 1):
        # Batas maksimal tugas aktif yang boleh dikerjakan 1 Worker secara simultan
        self.max_active_tasks = max_active_tasks_per_worker
        # Riwayat rata-rata durasi pengerjaan task per worker: {worker_id: [duration1, duration2, ...]}
        self.processing_history: Dict[str, List[float]] = {}

    def record_task_duration(self, worker_id: str, duration_sec: float):
        """Mencatat durasi penyelesaian tugas Worker untuk pemantauan historis."""
        if worker_id not in self.processing_history:
            self.processing_history[worker_id] = []
        self.processing_history[worker_id].append(duration_sec)

    def get_average_duration(self, worker_id: str) -> float:
        """Mengembalikan rata-rata durasi pemrosesan worker."""
        history = self.processing_history.get(worker_id, [])
        if not history:
            return 0.0
        return sum(history) / len(history)

    def calculate_readiness_score(
        self,
        worker_id: str,
        worker_info: Dict[str, Any],
        max_cores: int = 8,
        max_ram: int = 16384,
    ) -> float:
        """Menghitung skor kesiapan (Readiness Score) suatu Worker.

        Formula Matematis UAS:
        1. Capacity Base Score (C_i):
           C_i = 0.6 * (Cores_i / Cores_max) + 0.4 * (RAM_i / RAM_max)

        2. Resource Availability (A_i):
           Idle_CPU = max(0.05, (100 - CPU_percent) / 100)
           Idle_RAM = max(0.05, (100 - RAM_percent) / 100)
           A_i = 0.7 * Idle_CPU + 0.3 * Idle_RAM

        3. Task Load Penalty (L_i):
           L_i = 1 / (1 + active_tasks)

        4. Total Readiness Score (S_i):
           S_i = C_i * A_i * L_i
        """
        specs = worker_info.get("specs", {})
        metrics = worker_info.get("metrics", {})
        status = worker_info.get("status", WorkerStatus.OFFLINE)
        active_tasks = worker_info.get("active_tasks_count", 0)

        # 1. Validasi Kelayakan: Worker wajib ONLINE dan belum mencapai batas aktif task
        if status != WorkerStatus.ONLINE:
            return 0.0

        if active_tasks >= self.max_active_tasks:
            return 0.0

        cores = specs.get("cpu_cores_logical", 1) or 1
        ram_mb = specs.get("ram_total_mb", 1024) or 1024

        cpu_percent = metrics.get("cpu_percent", 0.0)
        ram_percent = metrics.get("ram_percent", 0.0)

        # 2. Capacity Score (0.1 - 1.0)
        norm_cores = min(1.0, cores / max(1, max_cores))
        norm_ram = min(1.0, ram_mb / max(1, max_ram))
        capacity_score = 0.6 * norm_cores + 0.4 * norm_ram

        # 3. Availability Score (0.05 - 1.0)
        idle_cpu = max(0.05, (100.0 - cpu_percent) / 100.0)
        idle_ram = max(0.05, (100.0 - ram_percent) / 100.0)
        availability_score = 0.7 * idle_cpu + 0.3 * idle_ram

        # 4. Load Penalty
        load_factor = 1.0 / (1.0 + active_tasks)

        # 5. Skor Akhir
        readiness_score = capacity_score * availability_score * load_factor
        return round(readiness_score, 4)

    def select_best_worker(
        self,
        all_workers: Dict[str, Dict[str, Any]],
    ) -> Optional[str]:
        """Memilih Worker terbaik (skor tertinggi) yang siap menerima tugas baru.

        Args:
            all_workers: Dictionary snapshot status seluruh worker dari WorkerManager.

        Returns:
            worker_id terpilih, atau None jika tidak ada worker yang memenuhi syarat.
        """
        if not all_workers:
            return None

        # Cari nilai maksimum Cores dan RAM di antara worker yang terhubung untuk normalisasi
        max_cores = 1
        max_ram = 1024
        for w in all_workers.values():
            specs = w.get("specs", {})
            cores = specs.get("cpu_cores_logical", 1)
            ram = specs.get("ram_total_mb", 1024)
            if cores and cores > max_cores:
                max_cores = cores
            if ram and ram > max_ram:
                max_ram = ram

        best_worker_id: Optional[str] = None
        best_score = -1.0

        scores_summary: Dict[str, float] = {}

        for worker_id, w_info in all_workers.items():
            score = self.calculate_readiness_score(
                worker_id=worker_id,
                worker_info=w_info,
                max_cores=max_cores,
                max_ram=max_ram,
            )
            scores_summary[worker_id] = score

            if score > 0.0 and score > best_score:
                best_score = score
                best_worker_id = worker_id

        if best_worker_id:
            logger.debug(
                f"[LOAD BALANCER] Terpilih: '{best_worker_id}' (Skor Kesiapan: {best_score}). "
                f"Seluruh skor: {scores_summary}"
            )

        return best_worker_id
