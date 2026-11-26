# Distributed Search Engine Berbasis Master–Worker

Dokumentasi proyek Ujian Akhir Semester (UAS) mata kuliah **Komputasi Paralel dan Terdistribusi**.

## Daftar Isi

- [A. Project Overview](#a-project-overview)
- [B. Main Features](#b-main-features)
- [C. System Architecture](#c-system-architecture)
- [D. System Workflow](#d-system-workflow)
- [E. Fault Tolerance Mechanism](#e-fault-tolerance-mechanism)
- [F. Technology Stack](#f-technology-stack)
- [G. Project Structure](#g-project-structure)
- [H. Requirements](#h-requirements)
- [I. Installation and Setup](#i-installation-and-setup)
- [J. Configuration](#j-configuration)
- [K. Running the Application](#k-running-the-application)
- [L. Command Line Interface](#l-command-line-interface)
- [M. Benchmark and Evaluation](#m-benchmark-and-evaluation)
- [N. Testing](#n-testing)
- [O. Deployment](#o-deployment)
- [P. Limitations](#p-limitations)
- [Q. Future Development](#q-future-development)
- [R. Author / Project Information](#r-author--project-information)

## A. Project Overview

**Distributed Search Engine Berbasis Arsitektur Master–Worker Menggunakan Python** adalah aplikasi temu balik informasi untuk dokumen teks yang membagi proses pengindeksan dan pencarian antar satu Master dan beberapa Worker.

Permasalahan yang diselesaikan:

- Pengindeksan korpus dapat memanfaatkan lebih dari satu node komputasi.
- Beban pemrosesan dapat didistribusikan secara dinamis.
- Indeks tetap tersedia secara lokal pada Worker.
- Kegagalan koneksi atau task dapat ditangani tanpa kehilangan dokumen.

Konsep komputasi yang diterapkan:

- **Komputasi paralel lokal:** Worker menggunakan `multiprocessing` untuk memproses beberapa dokumen secara bersamaan.
- **Komputasi terdistribusi:** Master membagi batch dokumen dan mengirimnya kepada Worker melalui TCP Socket.
- **Sistem temu balik informasi:** Worker membangun Inverted Index dan melakukan pencarian BM25; Master menggabungkan dan mengurutkan hasil.

## B. Main Features

1. **Arsitektur Master–Worker.** Master mengoordinasikan task, sedangkan Worker memproses dokumen dan menyimpan indeks lokal.
2. **Task Decomposition.** Dataset TXT dibagi menjadi batch task.
3. **Multiprocessing.** Worker mendukung pemrosesan paralel berdasarkan jumlah proses yang dikonfigurasi.
4. **Distributed Processing.** Master mengirim `INDEX_TASK` melalui TCP JSON framing.
5. **Dynamic Load Balancing.** Pemilihan Worker mempertimbangkan core CPU, RAM, persentase CPU/RAM, status, dan jumlah task aktif.
6. **TCP Socket Communication.** Protokol memakai 4-byte length prefix, JSON UTF-8, dan koneksi TCP persistent.
7. **Registrasi dan Heartbeat.** Worker mengirim registrasi, metadata perangkat, dan heartbeat berkala.
8. **Inverted Index.** Setiap Worker membangun posting term, metadata dokumen, dan menyimpan indeks ke JSON.
9. **Pencarian BM25.** Setiap Worker melakukan pencarian lokal; Master menggabungkan dan mengurutkan kandidat berdasarkan skor terbaik.
10. **Fault Tolerance.** Disediakan deteksi Worker offline, timeout task, requeue, reconnect, dan retry.
11. **Generation dan Attempt Identity.** `generation_id` membedakan sesi koneksi; `attempt_id` membedakan percobaan task.
12. **Task Progress.** Worker mengirim progres awal dan setelah setiap dokumen selesai diproses.
13. **Task Timeout.** Watchdog Master mendeteksi task `ASSIGNED` yang tidak mulai atau task `RUNNING` yang tidak memiliki progres baru.
14. **Benchmark dan Evaluasi.** Tersedia sequential, local parallel, distributed, dan scalability benchmark.

## C. System Architecture

### Tanggung Jawab Master

- Membaca file TXT dari direktori dataset.
- Mengubah dokumen menjadi batch task.
- Menjadwalkan status `PENDING`, `ASSIGNED`, `RUNNING`, `COMPLETED`, dan `FAILED`.
- Memilih Worker melalui dynamic load balancer.
- Menyediakan worker registration dan heartbeat monitor.
- Memvalidasi `generation_id`, `attempt_id`, worker owner, dan status task.
- Melakukan timeout, requeue, retry, dan pembatalan attempt.
- Mengirim query dan menggabungkan hasil pencarian Worker.
- Menyediakan CLI interaktif.

### Tanggung Jawab Worker

- Membaca konfigurasi dan menghubungi Master.
- Mengirim metadata perangkat dan capability protokol.
- Mengirim heartbeat secara independen.
- Menerima `INDEX_TASK`, `TASK_CANCEL`, dan `SEARCH_TASK`.
- Menyimpan dokumen batch pada direktori milik Worker.
- Memproses dokumen melalui `multiprocessing` atau mode sequential.
- Membentuk Inverted Index lokal.
- Mengirim `INDEX_PROGRESS`, `INDEX_RESULT`, atau `TASK_ERROR`.
- Melaksanakan pencarian BM25 pada indeks lokal.

```mermaid
flowchart LR
    M["Master\nTCP Server\nScheduler\nLoad Balancer\nSearch Aggregator"]

    W1["Worker 01"]
    W2["Worker 02"]
    W3["Worker 03"]
    W4["Worker 04"]
    W5["Worker 05"]
    W6["Worker 06"]
    W7["Worker 07"]
    W8["Worker 08"]
    W9["Worker 09"]

    W1 <-->|"TCP Socket + JSON\nREGISTER / HEARTBEAT\nINDEX_TASK / RESULT / PROGRESS"| M
    W2 <-->|TCP Socket| M
    W3 <-->|TCP Socket| M
    W4 <-->|TCP Socket| M
    W5 <-->|TCP Socket| M
    W6 <-->|TCP Socket| M
    W7 <-->|TCP Socket| M
    W8 <-->|TCP Socket| M
    W9 <-->|TCP Socket| M
```

## D. System Workflow

```mermaid
sequenceDiagram
    participant U as Pengguna
    participant M as Master
    participant W as Worker

    U->>M: Jalankan Master
    M->>M: Buka TCP listener
    W->>M: Koneksi TCP
    W->>M: REGISTER + hardware specs + capabilities
    M-->>W: REGISTER_ACK + generation_id
    W->>M: Heartbeat berkala
    U->>M: index dataset batch_size
    M->>M: Baca TXT dan buat task batch
    M->>M: Pilih Worker via load balancer
    M->>W: INDEX_TASK + attempt_id + generation_id
    W->>W: Selesaikan dokumen dan simpan indeks lokal
    W-->>M: INDEX_PROGRESS
    W-->>M: INDEX_RESULT atau TASK_ERROR
    M->>M: Validasi dan perbarui status task
    U->>M: search kata kunci
    M->>W: SEARCH_TASK
    W-->>M: Hasil BM25 lokal
    M->>M: Gabungkan, deduplikasi, dan urutkan hasil
    M-->>U: Top 10 hasil
```

Alur ringkas:

1. Master membuka TCP server.
2. Worker melakukan koneksi dan registrasi.
3. Master mengirim generation baru untuk setiap sesi registrasi.
4. Master memuat dataset TXT.
5. Dataset dibagi menjadi task berdasarkan `batch_size`.
6. Dynamic load balancer memilih Worker yang tersedia.
7. Worker memproses batch dan menyimpan indeks pada direktori lokalnya.
8. Progress dan hasil dikirim ke Master.
9. Search broadcast dikirim ke Worker yang ONLINE dan memiliki indeks.
10. Master menggabungkan hasil berdasarkan `doc_id` dan skor terbaik.

## E. Fault Tolerance Mechanism

### Heartbeat dan Offline Detection

- Worker mengirim heartbeat sesuai `HEARTBEAT_INTERVAL`, default 3 detik.
- Master menandai Worker OFFLINE jika tidak menerima heartbeat lebih lama dari `HEARTBEAT_TIMEOUT`, default 9 detik.
- Penutupan session lama tidak boleh mengubah status session baru yang memakai worker ID sama.

### Generation ID

Setiap registrasi TCP menghasilkan `generation_id` UUID dari Master dan dikirim melalui `REGISTER_ACK`. Pesan yang melewati callback diproses hanya jika payload cocok dengan generation session TCP aktif. Dengan demikian, hasil atau cleanup dari koneksi lama tidak memengaruhi sesi reconnect baru.

### Attempt ID

Setiap assignment baru menghasilkan `attempt_id` UUID baru. `INDEX_TASK`, `INDEX_PROGRESS`, `INDEX_RESULT`, dan `TASK_ERROR` membawa attempt yang sama. Master menolak pesan lama jika task, Worker, generation, atau attempt tidak cocok dengan assignment aktif.

### Retry dan Requeue

- Disediakan maksimal retry 3 setelah percobaan awal, sesuai implementasi `retry_count`.
- Timeout, disconnect, atau kegagalan yang dapat direqueue mengembalikan task ke `PENDING`.
- Assignment lama dinonaktifkan sebelum assignment baru dibuat.
- Hasil attempt lama tidak dapat menyelesaikan task pengganti.

### Task Timeout

Task timeout menggunakan `TASK_TIMEOUT`, default 60 detik:

- Task `ASSIGNED` yang belum pernah masuk `RUNNING` timeout sejak `assigned_at`.
- Task `RUNNING` timeout jika tidak ada progres valid sejak `last_progress_at`.
- Perhitungan durasi memakai monotonic clock.
- Watchdog berjalan terpisah dari heartbeat monitor.

Implementasi mengirim `TASK_CANCEL` kepada attempt aktif setelah timeout. Namun, satu dokumen tunggal belum memiliki checkpoint internal. Jika satu dokumen memerlukan waktu lebih lama dari `TASK_TIMEOUT`, task dapat timeout meskipun proses indexing untuk dokumen tersebut masih berjalan.

## F. Technology Stack

| Teknologi | Fungsi |
|---|---|
| Python 3.13.12 pada Windows | Runtime yang teruji pada lingkungan pengembangan |
| TCP Socket | Komunikasi antar Master dan Worker |
| JSON UTF-8 | Format payload protokol |
| 4-byte length prefix | Mengatasi fragmentasi dan sticky packets TCP |
| `threading` | Listener Master, heartbeat, listener Worker, dan callback |
| `multiprocessing` | Pemrosesan dokumen secara paralel pada Worker |
| Inverted Index JSON | Penyimpanan posting term dan metadata dokumen lokal |
| BM25 (`k1=1.5`, `b=0.75`) | Pemeringkatan hasil pencarian lokal |
| `psutil>=5.9.0` | Spesifikasi hardware dan benchmark resource |
| `pytest>=7.4.0` | Unit, integration, fault tolerance, dan deployment test |
| CSV | Ekspor data benchmark |

Tidak ada dependency ORM, database server, atau library TF-IDF eksternal yang digunakan.

## G. Project Structure

```text
UASKPT/
├── master/                 # Runtime Master sumber
├── worker/                 # Runtime Worker sumber
├── shared/                 # Framing, message, konstanta, logger, exception
├── dataset/documents/      # Dataset TXT utama; 24 dokumen TXT aktif
├── dataset/metadata/       # Direktori metadata
├── indexes/                # Output index lokal sumber pengujian
├── benchmarks/             # Benchmark sequential, parallel, distributed, scalability
├── tests/                  # Unit dan integration test pytest
├── deployment/
│   ├── master_package/     # Paket Master mandiri
│   └── worker_package/     # Paket Worker mandiri
├── docs/                   # Dokumentasi pendukung proyek
├── scripts/                # Setup root master dan worker untuk Windows
├── requirements.txt        # Ringkasan dependency
├── requirements-master.txt # Dependency Master dan benchmark
├── requirements-worker.txt # Dependency Worker
├── requirements-dev.txt    # Dependency pytest
└── .env.example            # Template konfigurasi gabungan
```

File utama:

- `master/main.py`: entry point Master.
- `master/worker_manager.py`: listener TCP, registrasi, reconnect, dan pengiriman pesan.
- `master/task_scheduler.py`: task state, retry, attempt, dan timestamp timeout.
- `master/index_coordinator.py`: membaca dataset, dispatch, watchdog, dan result coordinator.
- `master/load_balancer.py`: pemilihan Worker dinamis.
- `master/search_coordinator.py`: broadcast dan agregasi hasil pencarian.
- `master/cli.py`: perintah interaktif Master.
- `worker/main.py`: lifecycle, listener, task, cancellation, dan search handler.
- `worker/parallel_processor.py`: pemrosesan sequential/parallel dengan progres per dokumen.
- `worker/worker_registration.py`: registrasi hardware dan capability.
- `worker/network_client.py`: koneksi TCP dan reconnect socket.
- `worker/indexer.py`: Inverted Index dan penyimpanan JSON.
- `worker/search_engine.py`: pencarian BM25.
- `shared/protocol.py`: framing 4-byte dan JSON.
- `shared/message.py`: konstruksi pesan protokol.

### Paket Deployment

**Master package:** `deployment/master_package/` berisi `master/`, `shared/`, dataset, `requirements.txt`, `.env.example`, `setup_master.bat`, dan `start_master.bat`. Master package adalah paket mandiri dan tidak mengimpor package Worker.

**Worker package:** `deployment/worker_package/` berisi `worker/`, `shared/`, `requirements.txt`, `.env.example`, `setup_worker.bat`, dan `start_worker.bat`. Worker package adalah paket mandiri dan tidak mengimpor package Master.

## H. Requirements

- Windows 10/11 direkomendasikan dan telah digunakan pada pengujian.
- Python 3.13.12 telah digunakan pada suite pengujian.
- Python 3.10 atau lebih baru kompatibel sebagai target dokumentasi; sebaiknya Python 3.13 digunakan untuk reproduksi hasil.
- Master membutuhkan `psutil` untuk metrik benchmark.
- Worker membutuhkan `psutil` untuk spesifikasi dan metrik perangkat.
- Pytest diperlukan untuk suite otomatis.
- Koneksi LAN atau Wi-Fi antara Master dan seluruh Worker.
- Port TCP 5000 terbuka pada firewall Master secara default.

**Spesifikasi minimum tidak ditetapkan secara formal.** Sesuaikan CPU, RAM, dan penyimpanan dengan ukuran dataset, jumlah task, dan jumlah proses multiprocessing. Jangan menetapkan nilai spesifikasi sebagai syarat UAS.

## I. Installation and Setup

### 1. Master Installation

PowerShell:

```powershell
cd "deployment\master_package"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Alternatif CMD:

```bat
cd deployment\master_package
setup_master.bat
Copy-Item .env.example .env
```

Pastikan dataset tersedia pada `deployment/master_package/dataset/documents/` atau sediakan path yang sesuai pada argument CLI `index`.

### 2. Worker Installation

PowerShell pada setiap PC Worker:

```powershell
cd "deployment\worker_package"
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
Copy-Item .env.example .env
```

Alternatif CMD:

```bat
cd deployment\worker_package
setup_worker.bat
```

Pada `.env` atau argumen CLI, isi `MASTER_HOST` dengan alamat LAN/hostname Master, `WORKER_ID` dengan ID unik, dan `MAX_PROCESSES` sesuai CPU.

**Firewall:** izinkan aplikasi Python atau port TCP 5000 pada firewall Windows Master. Untuk port lain, sesuaikan `MASTER_PORT` pada Master dan setiap Worker.

## J. Configuration

### Master

| Variabel | Default | Keterangan |
|---|---:|---|
| `MASTER_HOST` | `0.0.0.0` | Bind semua interface. Untuk Master package bisa diubah sesuai interface. |
| `MASTER_PORT` | `5000` | Port TCP listener. |
| `EXPECTED_WORKERS` | `9` | Target jumlah Worker pada tampilan CLI. |
| `HEARTBEAT_INTERVAL` | `3.0` | Interval referensi heartbeat. |
| `HEARTBEAT_TIMEOUT` | `9.0` | Waktu toleransi sebelum status Worker OFFLINE. |
| `TASK_TIMEOUT` | `60` | Timeout assignment mulai dan inactivity progres task. |

Contoh Master:

```env
MASTER_HOST=0.0.0.0
MASTER_PORT=5000
EXPECTED_WORKERS=9
HEARTBEAT_INTERVAL=3.0
HEARTBEAT_TIMEOUT=9.0
TASK_TIMEOUT=60
```

### Worker

| Variabel/Argumen | Default | Keterangan |
|---|---:|---|
| `WORKER_ID` / `--worker-id` | — | Wajib unik. |
| `MASTER_HOST` / `--master-host` | kosong | Wajib alamat IP/hostname Master. |
| `MASTER_PORT` / `--port` | `5000` | Port TCP Master. |
| `HEARTBEAT_INTERVAL` | `3.0` | Interval heartbeat. |
| `RECONNECT_DELAY` | `3.0` | Jeda reconnect. |
| `MAX_PROCESSES` / `--processes` | `0` | `0` memakai CPU yang tersedia; angka positif membatasi process pool. |

Contoh Worker:

```env
MASTER_HOST=192.168.1.10
MASTER_PORT=5000
WORKER_ID=WORKER_01
HEARTBEAT_INTERVAL=3.0
RECONNECT_DELAY=3.0
MAX_PROCESSES=1
LOCAL_DATASET_PATH=dataset/documents
LOCAL_INDEX_PATH=indexes
```

`192.168.1.10` adalah alamat placeholder. Ganti dengan IP Master aktual.

### Batch Size

`batch_size` dikirim sebagai argumen CLI `index`, bukan environment variable. Nilai harus berupa bilangan bulat positif.

## K. Running the Application

### Menjalankan Master dari Sumber Utama

```powershell
python -m master.main --host 0.0.0.0 --port 5000 --heartbeat-timeout 9 --expected-workers 9
```

### Menjalankan Master dari Paket Deployment

```powershell
cd deployment\master_package
.\.venv\Scripts\python.exe master\main.py --host 0.0.0.0 --port 5000 --expected-workers 9
```

Alternatif:

```bat
cd deployment\master_package
start_master.bat
```

### Menjalankan Worker dari Sumber Utama

```powershell
python -m worker.main --worker-id WORKER_01 --master-host 192.168.1.10 --port 5000 --processes 1
```

Jalankan beberapa PC dengan ID berbeda:

```powershell
python -m worker.main --worker-id WORKER_02 --master-host 192.168.1.10 --port 5000 --processes 1
python -m worker.main --worker-id WORKER_03 --master-host 192.168.1.10 --port 5000 --processes 1
```

### Menjalankan Worker dari Paket Deployment

```powershell
cd deployment\worker_package
.\.venv\Scripts\python.exe worker\main.py --worker-id WORKER_01 --master-host 192.168.1.10 --port 5000 --processes 1
```

Alternatif menggunakan `.env`:

```bat
cd deployment\worker_package
start_worker.bat
```

Untuk pengujian fisik, jalankan satu Master pada satu PC dan Worker pada PC berbeda. Menjalankan sembilan proses Worker pada satu laptop hanya menguji konkurensi lokal dan bukan sembilan PC fisik.

## L. Command Line Interface

CLI Master dijalankan interaktif setelah Master aktif.

| Perintah | Sintaks | Fungsi | Output |
|---|---|---|---|
| `help` | `help` | Menampilkan daftar perintah | Daftar command |
| `status` / `list` | `status` | Menampilkan daftar Worker, generation, status, CPU, RAM, task aktif, dan heartbeat | Tabel Worker |
| `index` / `start_index` | `index [dir] [batch_size]` | Membaca dataset dan membuat task terdistribusi | Konfirmasi sesi dan progres |
| `progress` | `progress` | Menampilkan persentase dan jumlah dokumen | Progress bar/status |
| `tasks` | `tasks` | Menampilkan task beserta status, Worker, retry, dan durasi | Tabel task |
| `distribution` / `dist` | `distribution` | Menampilkan beban dan hasil per Worker | Statistik distribusi |
| `search` | `search <kata kunci>` | Mengirim query ke seluruh Worker berindeks | Top 10 hasil BM25 |
| `benchmark` | `benchmark [dir] [query...]` | Membandingkan sequential, local parallel, dan distributed | CSV dan ringkasan |
| `scalability` | `scalability [dir] [query...]` | Menguji variasi Worker yang tersedia: 1, 2, 4, 6, dan 9 | CSV dan ringkasan |
| `summary` | `summary` | Menampilkan ringkasan Worker dan indexing | Ringkasan singkat |
| `clear` | `clear` | Membersihkan layar dan menampilkan banner | — |
| `exit` / `quit` | `exit` | Menghentikan Master | Konfirmasi penutupan |

Contoh:

```text
Master> index dataset/documents 3
Master> progress
Master> tasks
Master> distribution
Master> search terdistribusi
Master> benchmark dataset/documents sistem terdistribusi
Master> scalability dataset/documents sistem terdistribusi
```

## M. Benchmark and Evaluation

Benchmark memakai workload yang sama untuk membandingkan pendekatan:

1. **Sequential Processing:** baseline satu proses.
2. **Local Parallel Processing:** multiprocessing pada satu node.
3. **Distributed Processing:** Worker terhubung yang menjalankan task Master.

Variasi scalability yang didefinisikan: 1, 2, 4, 6, dan 9 Worker. Variasi yang tidak cukup jumlah Worker akan dicatat sebagai `SKIPPED_INSUFFICIENT_WORKERS`.

Metrik:

- Execution Time.
- Speedup: `T_sequential / T_parallel`.
- Efficiency: `(speedup / jumlah_Worker) × 100%`.
- Throughput dokumen/detik.
- Throughput query/detik.
- CPU utilization rata-rata.
- Peak RAM utilization.
- Search worker responded/targeted.
- Kesamaan hasil pencarian dengan baseline sequential.

Benchmark lokal melakukan satu warm-up minimum dan lima pengulangan. Implementasi menggunakan median dari lima pengulangan ketika seluruh pengulangan berhasil. Distributed benchmark hanya dijalankan pada Master yang benar-benar memiliki Worker aktif.

Hasil aktual tersedia pada:

- `benchmarks/benchmark_results_20261123_212714_355582.csv`: hasil index/search 1 warm-up dan 5 pengulangan median.
- `benchmarks/scalability_results.csv`: hasil 1 dan 2 Worker; 4, 6, dan 9 Worker tidak tersedia pada pengujian tersebut.
- `benchmarks/benchmark_results.csv`: ringkasan lama sequential, local parallel, dan distributed.

Angka benchmark tidak boleh digeneralisasi sebagai performa fisik yang final karena ukuran dataset yang digunakan kecil dan beberapa hasil berasal dari satu laptop simulasi atau Worker terbatas.

## N. Testing

Jalankan seluruh suite dari root proyek:

```powershell
python -m pytest -v
```

Atau aktifkan virtual environment terlebih dahulu:

```powershell
.\.venv\Scripts\Activate.ps1
python -m pytest -v
```

Cakupan test aktual:

- `test_protocol.py`: framing dan JSON.
- `test_tcp_integration.py` dan `test_live_heartbeat_reconnect.py`: TCP, heartbeat, dan reconnect.
- `test_task_scheduler.py` dan `test_index_coordinator.py`: task, dispatch, dan status.
- `test_dynamic_indexing_integration.py`: indexing terdistribusi.
- `test_attempt_id.py`: perlindungan stale attempt.
- `test_generation_id.py`: identitas sesi reconnect.
- `test_task_progress_timeout.py`: progres dan watchdog timeout.
- `test_fault_tolerance_integration.py`: fault tolerance.
- `test_parallel_processor.py`: processing parallel/sequential.
- `test_search_engine.py`, `test_search_coordinator.py`, dan `test_search_cli.py`: BM25 dan agregasi.
- `test_load_balancer.py`: score pemilihan Worker.
- `test_worker_storage_isolation.py`: isolation konfigurasi/deployment.
- `test_deployment_independence.py`: Master/Worker tidak saling mengimpor.
- `test_benchmarks.py`: benchmark dan CSV.

Hasil suite terbaru yang tersedia: **156 PASS, 0 FAIL**, dengan durasi sekitar **31 detik** pada lingkungan Python 3.13.12/Windows 11.

## O. Deployment

### Deployment Satu Laptop

Satu Master dan beberapa proses Worker dapat dijalankan pada satu laptop untuk:

- Pengujian protocol.
- Reconnect.
- Fault tolerance.
- Task timeout.
- Isolasi package.

Setiap proses Worker harus memiliki `WORKER_ID` unik. Direktori dataset dan index dikonfigurasi relative terhadap package dan ditambahkan `WORKER_ID`.

### Deployment Satu Master dan Sembilan Worker

```mermaid
flowchart TB
    M["Komputer Master\n0.0.0.0:5000"]
    N["LAN / Wi-Fi"]

    M --- N
    N --- W1["Worker 01"]
    N --- W2["Worker 02"]
    N --- W3["Worker 03"]
    N --- W4["Worker 04"]
    N --- W5["Worker 05"]
    N --- W6["Worker 06"]
    N --- W7["Worker 07"]
    N --- W8["Worker 08"]
    N --- W9["Worker 09"]
```

Setiap Worker menggunakan directori penyimpanan sendiri, misalnya `dataset/documents/WORKER_ID/` dan `indexes/WORKER_ID/`. Master tidak mengakses filesystem Worker.

### Troubleshooting

- **IP Master salah:** isi `MASTER_HOST` dengan IPv4 aktual Master, bukan alamat placeholder.
- **Port ditolak:** pastikan Master mendengarkan port yang sama pada setiap Worker.
- **Firewall memblokir:** buka TCP port pada Windows Firewall Master.
- **Worker gagal registrasi:** cocokkan capability generation/attempt/progress; pastikan Worker package yang sinkron digunakan.
- **Worker tidak ditemukan:** cek status dan log `REGISTER`.
- **Worker OFFLINE:** cek interval dan konektivitas heartbeat.
- **Heartbeat timeout:** naikkan `HEARTBEAT_TIMEOUT` hanya untuk lingkungan yang memang lambat; default 9 detik.
- **Task timeout:** cek apakah Worker menjalankan dokumen besar atau proses stuck; tahap ini belum memiliki checkpoint dalam satu dokumen.
- **Reconnect:** Worker harus mendapat generation baru; pesan dari sesi lama harus ditolak.
- **Task retry:** cek `retry_count`, `attempt_id`, status task, dan Worker pengganti.

## P. Limitations

- Pengujian sembilan Worker yang tersedia adalah simulasi sembilan proses pada satu laptop, belum sembilan PC fisik.
- Pengujian LAN fisik dengan sembilan komputer tidak dibuktikan oleh suite dokumentasi ini.
- Tidak ada checkpoint dari tengah pemrosesan satu dokumen.
- Task timeout dapat terjadi pada satu dokumen yang memerlukan waktu lebih lama dari batas timeout.
- Status task in-memory; status tidak disimpan secara persisten.
- Master menghentikan pencarian setelah timeout Worker, sehingga Worker yang lambat dapat dianggap tidak tersedia.
- Search result ranking pada setiap Worker memakai BM25 lokal, sedangkan Master menggabungkan skor lokal tanpa normalisasi skor global.
- `performance_monitor.py` merupakan modul standalone dan saat ini tidak direferensikan oleh runtime Master; modul ini tidak disalin ke Master deployment package.
- File dataset atau indeks yang tersimpan dari pengujian lama dapat memengaruhi hasil lokal jika tidak dipisahkan.
- Spesifikasi minimum perangkat belum tersedia dan tidak dapat ditetapkan secara factual.
- `benchmarks/benchmark_results.csv` adalah ringkasan lama; gunakan CSV terbaru dan sertai jumlah pengulangan saat melaporkan hasil.

## Q. Future Development

Rencana pengembangan yang relevan dan belum harus dianggap fitur:

- Persistensi state task dan scheduler.
- Recovery setelah Master restart.
- Checkpoint per dokumen atau chunk internal yang lebih kecil.
- Normalisasi skor BM25 lintas Worker.
- Kontrol ukuran payload dan kompresi JSON.
- Kerja sama dengan lebih banyak data dan Workload yang lebih besar.
- Pengujian LAN/Wi-Fi pada sembilan komputer fisik.
- Otomasi deployment Windows.
- Dashboard monitoring pengganti CLI.

## R. Author / Project Information

**Nama proyek:** Distributed Search Engine Master–Worker  
**Mata kuliah:** Komputasi Paralel dan Terdistribusi  
**Nama anggota:** `[Belum diisi]`  
**NIM:** `[Belum diisi]`  
**Dosen pengampu:** `[Belum diisi]`  
**Institusi:** `[Belum diisi]`  
**Tahun:** 2026

Informasi identitas peserta dan dosen sengaja tidak ditulis tanpa bukti.
