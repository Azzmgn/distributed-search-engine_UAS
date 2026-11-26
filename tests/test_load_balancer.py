"""Unit test untuk DynamicLoadBalancer pada Master (API baru: Readiness Score)."""

from master.load_balancer import DynamicLoadBalancer
from shared.constants import WorkerStatus


# ---------------------------------------------------------------------------
# Helper: membuat snapshot info Worker untuk digunakan dalam test
# ---------------------------------------------------------------------------

def make_worker_info(
    status=WorkerStatus.ONLINE,
    cores=4,
    ram_mb=8192,
    cpu_percent=20.0,
    ram_percent=40.0,
    active_tasks_count=0,
):
    return {
        "status": status,
        "specs": {
            "cpu_cores_logical": cores,
            "ram_total_mb": ram_mb,
        },
        "metrics": {
            "cpu_percent": cpu_percent,
            "ram_percent": ram_percent,
        },
        "active_tasks_count": active_tasks_count,
    }


# ---------------------------------------------------------------------------
# Test: Inisialisasi
# ---------------------------------------------------------------------------

class TestLoadBalancerInit:
    def test_default_initialization(self):
        """Inisialisasi default harus mempunyai max_active_tasks=1 dan processing_history kosong."""
        balancer = DynamicLoadBalancer()
        assert balancer.max_active_tasks == 1
        assert isinstance(balancer.processing_history, dict)
        assert len(balancer.processing_history) == 0

    def test_custom_max_active_tasks(self):
        """max_active_tasks_per_worker harus tersimpan ke self.max_active_tasks."""
        balancer = DynamicLoadBalancer(max_active_tasks_per_worker=3)
        assert balancer.max_active_tasks == 3


# ---------------------------------------------------------------------------
# Test: Riwayat Durasi
# ---------------------------------------------------------------------------

class TestTaskDurationHistory:
    def test_record_and_get_average_duration(self):
        """record_task_duration harus menyimpan riwayat; get_average_duration menghitung rata-rata."""
        balancer = DynamicLoadBalancer()
        balancer.record_task_duration("WORKER_01", 2.0)
        balancer.record_task_duration("WORKER_01", 4.0)
        avg = balancer.get_average_duration("WORKER_01")
        assert avg == 3.0

    def test_get_average_duration_no_history(self):
        """Worker tanpa riwayat harus mengembalikan 0.0."""
        balancer = DynamicLoadBalancer()
        assert balancer.get_average_duration("WORKER_BARU") == 0.0

    def test_multiple_workers_history(self):
        """Riwayat setiap Worker disimpan secara terpisah."""
        balancer = DynamicLoadBalancer()
        balancer.record_task_duration("W1", 1.0)
        balancer.record_task_duration("W2", 5.0)
        assert balancer.get_average_duration("W1") == 1.0
        assert balancer.get_average_duration("W2") == 5.0


# ---------------------------------------------------------------------------
# Test: calculate_readiness_score
# ---------------------------------------------------------------------------

class TestReadinessScore:
    def test_offline_worker_score_is_zero(self):
        """Worker OFFLINE harus mendapatkan skor 0.0."""
        balancer = DynamicLoadBalancer()
        info = make_worker_info(status=WorkerStatus.OFFLINE)
        score = balancer.calculate_readiness_score("W_OFFLINE", info)
        assert score == 0.0

    def test_worker_at_max_active_tasks_score_is_zero(self):
        """Worker yang sudah mencapai batas tugas aktif harus mendapatkan skor 0.0."""
        balancer = DynamicLoadBalancer(max_active_tasks_per_worker=1)
        info = make_worker_info(active_tasks_count=1)
        score = balancer.calculate_readiness_score("W_FULL", info)
        assert score == 0.0

    def test_online_worker_has_positive_score(self):
        """Worker ONLINE dengan sumber daya tersedia harus mendapatkan skor > 0."""
        balancer = DynamicLoadBalancer()
        info = make_worker_info()
        score = balancer.calculate_readiness_score("W_OK", info)
        assert score > 0.0

    def test_higher_cpu_load_lowers_score(self):
        """CPU yang lebih tinggi harus menghasilkan skor lebih rendah."""
        balancer = DynamicLoadBalancer()
        low_cpu = make_worker_info(cpu_percent=10.0)
        high_cpu = make_worker_info(cpu_percent=90.0)
        score_low = balancer.calculate_readiness_score("W1", low_cpu)
        score_high = balancer.calculate_readiness_score("W2", high_cpu)
        assert score_low > score_high

    def test_more_cores_gives_higher_score(self):
        """Worker dengan lebih banyak core harus mendapat skor lebih tinggi."""
        balancer = DynamicLoadBalancer()
        few_cores = make_worker_info(cores=1)
        many_cores = make_worker_info(cores=16)
        score_few = balancer.calculate_readiness_score("W_FEW", few_cores, max_cores=16)
        score_many = balancer.calculate_readiness_score("W_MANY", many_cores, max_cores=16)
        assert score_many > score_few

    def test_score_bounded_between_0_and_1(self):
        """Skor kesiapan harus berada di antara 0.0 dan 1.0."""
        balancer = DynamicLoadBalancer()
        info = make_worker_info(cores=8, ram_mb=16384, cpu_percent=0.0, ram_percent=0.0)
        score = balancer.calculate_readiness_score("W", info, max_cores=8, max_ram=16384)
        assert 0.0 <= score <= 1.0

    def test_active_tasks_reduce_score(self):
        """Tugas aktif yang lebih banyak harus mengurangi skor (Load Penalty)."""
        balancer = DynamicLoadBalancer(max_active_tasks_per_worker=5)
        no_task = make_worker_info(active_tasks_count=0)
        with_task = make_worker_info(active_tasks_count=3)
        score_0 = balancer.calculate_readiness_score("W0", no_task)
        score_3 = balancer.calculate_readiness_score("W3", with_task)
        assert score_0 > score_3


# ---------------------------------------------------------------------------
# Test: select_best_worker
# ---------------------------------------------------------------------------

class TestSelectBestWorker:
    def test_returns_none_for_empty_workers(self):
        """Jika tidak ada worker, harus mengembalikan None."""
        balancer = DynamicLoadBalancer()
        assert balancer.select_best_worker({}) is None

    def test_returns_none_if_all_offline(self):
        """Jika semua worker OFFLINE, harus mengembalikan None."""
        balancer = DynamicLoadBalancer()
        workers = {
            "W1": make_worker_info(status=WorkerStatus.OFFLINE),
            "W2": make_worker_info(status=WorkerStatus.OFFLINE),
        }
        assert balancer.select_best_worker(workers) is None

    def test_selects_the_only_online_worker(self):
        """Jika hanya 1 worker ONLINE, worker itu harus dipilih."""
        balancer = DynamicLoadBalancer()
        workers = {
            "W_ONLINE": make_worker_info(status=WorkerStatus.ONLINE),
            "W_OFFLINE": make_worker_info(status=WorkerStatus.OFFLINE),
        }
        result = balancer.select_best_worker(workers)
        assert result == "W_ONLINE"

    def test_selects_worker_with_better_resources(self):
        """Worker dengan CPU lebih rendah harus dipilih atas yang lebih tinggi."""
        balancer = DynamicLoadBalancer()
        workers = {
            "W_IDLE": make_worker_info(cpu_percent=5.0),
            "W_BUSY": make_worker_info(cpu_percent=85.0),
        }
        result = balancer.select_best_worker(workers)
        assert result == "W_IDLE"

    def test_returns_none_if_all_at_max_tasks(self):
        """Jika semua worker sudah penuh task, harus mengembalikan None."""
        balancer = DynamicLoadBalancer(max_active_tasks_per_worker=1)
        workers = {
            "W1": make_worker_info(active_tasks_count=1),
            "W2": make_worker_info(active_tasks_count=1),
        }
        assert balancer.select_best_worker(workers) is None

    def test_selects_worker_with_no_active_tasks_over_busy(self):
        """Worker tanpa task aktif harus dipilih dari yang sudah ada task."""
        balancer = DynamicLoadBalancer(max_active_tasks_per_worker=2)
        workers = {
            "W_FREE": make_worker_info(active_tasks_count=0),
            "W_1TASK": make_worker_info(active_tasks_count=1),
        }
        result = balancer.select_best_worker(workers)
        assert result == "W_FREE"
