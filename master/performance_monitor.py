"""Monitor dan Pengukur Performa Komputasi Sistem Terdistribusi.

Tanggung Jawab:
- Mencatat waktu mulai dan selesai setiap fase komputasi.
- Menghitung metrik evaluasi standar UAS:
  * Execution Time (T_p)
  * Speedup (S_p = T_1 / T_p)
  * Efficiency (E_p = S_p / p)
  * Throughput (dokumen/detik)
  * Recovery Time saat terjadi kegagalan worker
- Menyimpan hasil metrik untuk laporan pengujian.
"""

from typing import Any, Dict


class PerformanceMonitor:
    """Mengumpulkan dan menghitung metrik performa sistem terdistribusi."""

    def __init__(self):
        self.sequential_baseline_time: float = 0.0
        self.metrics_history: list = []

    def set_sequential_baseline(self, duration_sec: float):
        """Menyimpan waktu eksekusi sekuensial (T_1) sebagai patokan speedup."""
        self.sequential_baseline_time = duration_sec

    def calculate_metrics(self, distributed_time_sec: float, active_workers_count: int, total_docs: int) -> Dict[str, Any]:
        """Menghitung Speedup, Efficiency, dan Throughput."""
        speedup = (
            self.sequential_baseline_time / distributed_time_sec
            if distributed_time_sec > 0 and self.sequential_baseline_time > 0
            else 0.0
        )
        efficiency = (
            (speedup / active_workers_count) * 100
            if active_workers_count > 0
            else 0.0
        )
        throughput = (
            total_docs / distributed_time_sec
            if distributed_time_sec > 0
            else 0.0
        )

        return {
            "execution_time_sec": distributed_time_sec,
            "speedup": round(speedup, 2),
            "efficiency_percent": round(efficiency, 2),
            "throughput_docs_per_sec": round(throughput, 2),
            "workers_count": active_workers_count,
            "total_docs": total_docs,
        }
