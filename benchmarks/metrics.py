"""Perhitungan metrik evaluasi komputasi paralel dan sistem terdistribusi.

Menyediakan fungsi baku untuk menghitung:
- Speedup: S_p = T_1 / T_p
- Efficiency: E_p = S_p / p
- Throughput: Docs / T_p
- Output exporter ke format JSON dan CSV
"""

import csv
import json
import os
from typing import Any, Dict, List


def calculate_speedup(t_sequential: float, t_parallel: float) -> float:
    """Menghitung nilai Speedup."""
    if t_parallel <= 0 or t_sequential <= 0:
        return 0.0
    return round(t_sequential / t_parallel, 3)


def calculate_efficiency(speedup: float, num_workers: int) -> float:
    """Menghitung persentase Efisiensi sistem."""
    if num_workers <= 0:
        return 0.0
    return round((speedup / num_workers) * 100, 2)


def calculate_throughput(total_items: int, duration_sec: float) -> float:
    """Menghitung throughput (item per detik)."""
    if duration_sec <= 0:
        return 0.0
    return round(total_items / duration_sec, 2)


def export_benchmark_results(results: List[Dict[str, Any]], output_filepath: str):
    """Menyimpan hasil pengujian ke file JSON atau CSV."""
    parent_dir = os.path.dirname(os.path.abspath(output_filepath))
    os.makedirs(parent_dir, exist_ok=True)
    extension = os.path.splitext(output_filepath)[1].lower()
    if extension == ".json":
        with open(output_filepath, "w", encoding="utf-8") as f:
            json.dump(results, f, indent=2, ensure_ascii=False)
    elif extension == ".csv":
        fieldnames = list(dict.fromkeys(
            key for row in results for key in row.keys()
        ))
        with open(output_filepath, "w", newline="", encoding="utf-8") as f:
            if not fieldnames:
                return
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(results)
    else:
        raise ValueError("Format hasil benchmark harus .csv atau .json.")
