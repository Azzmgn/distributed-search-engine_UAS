# Panduan Deployment: Komputer Worker (PC 2 s.d. PC 10)

Petunjuk instalasi dan pengoperasian seragam untuk kesembilan Komputer Worker fisik.

---

## 1. Persyaratan Sistem
- Sistem Operasi: Windows 10 / 11 64-bit.
- Python 3.10 atau versi lebih baru.
- Kartu jaringan Wi-Fi untuk terhubung ke hotspot Master.

---

## 2. Koneksi ke Jaringan Hotspot Master

1. Nyalakan Wi-Fi pada komputer Worker.
2. Cari dan hubungkan ke SSID Hotspot Master:
   * **SSID:** `UAS_KPT_NET`
   * **Password:** `kpt2026uas`
3. Pastikan koneksi berhasil dan uji keterjangkauan Master:
   ```cmd
   ping 192.168.137.1
   ```
   Pastikan terdapat balasan `Reply from 192.168.137.1: bytes=32 time=...`.

---

## 3. Instalasi Paket Worker

1. Salin `worker/`, `shared/`, `requirements-worker.txt`, serta `scripts/setup_worker.bat`
   ke komputer Worker.
2. Buka Command Prompt pada komputer Worker dan masuk ke folder proyek:
   ```cmd
   cd UASKPT
   ```
3. Jalankan skrip setup otomatis:
   ```cmd
   scripts\setup_worker.bat
   ```

---

## 4. Menjalankan Worker dengan Identitas Unik

Setiap komputer Worker menggunakan kode yang sama persis, namun **wajib menggunakan `--worker-id` yang berbeda**:

* **PC 2 (Worker 1):**
  ```cmd
  python worker/main.py --worker-id WORKER_01 --master-host 192.168.137.1 --port 5555
  ```
* **PC 3 (Worker 2):**
  ```cmd
  python worker/main.py --worker-id WORKER_02 --master-host 192.168.137.1 --port 5555
  ```
* **PC 4 (Worker 3):**
  ```cmd
  python worker/main.py --worker-id WORKER_03 --master-host 192.168.137.1 --port 5555
  ```
* **PC 5 (Worker 4):**
  ```cmd
  python worker/main.py --worker-id WORKER_04 --master-host 192.168.137.1 --port 5555
  ```
* **PC 6 (Worker 5):**
  ```cmd
  python worker/main.py --worker-id WORKER_05 --master-host 192.168.137.1 --port 5555
  ```
* **PC 7 (Worker 6):**
  ```cmd
  python worker/main.py --worker-id WORKER_06 --master-host 192.168.137.1 --port 5555
  ```
* **PC 8 (Worker 7):**
  ```cmd
  python worker/main.py --worker-id WORKER_07 --master-host 192.168.137.1 --port 5555
  ```
* **PC 9 (Worker 8):**
  ```cmd
  python worker/main.py --worker-id WORKER_08 --master-host 192.168.137.1 --port 5555
  ```
* **PC 10 (Worker 9):**
  ```cmd
  python worker/main.py --worker-id WORKER_09 --master-host 192.168.137.1 --port 5555
  ```

Path dataset dan indeks relatif diselesaikan terhadap root paket Worker, bukan working
directory terminal. Lokasi alternatif dapat diberikan melalui `LOCAL_DATASET_PATH` dan
`LOCAL_INDEX_PATH`. `MASTER_HOST` dan `WORKER_ID` juga dapat diberikan lewat environment;
tanpa konfigurasi alamat Master, Worker meminta `--master-host` dan tidak mencoba localhost.

---

## 5. Indikator Keberhasilan pada Terminal Worker
Saat berhasil, terminal Worker akan menampilkan:
1. Header identitas Worker dan spesifikasi core CPU yang terdeteksi otomatis.
2. Pesan `[HANDSHAKE_ACK] Terhubung sukses dengan Master Node (192.168.137.1:5555)`.
3. Log heartbeat rutin setiap 3 detik.
