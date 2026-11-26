# Arsitektur Sistem Terdistribusi (Distributed Search Engine)

Dokumentasi ini menjelaskan rancangan arsitektur Master–Worker yang menghubungkan 10 komputer fisik melalui jaringan Wi-Fi Hotspot lokal.

---

## 1. Topologi Jaringan Fisik

Sistem menggunakan topologi **Star Network** nirkabel:
- **Pusat Jaringan (Central Gateway):** Komputer Master (PC 1) yang mengaktifkan fitur *Mobile Hotspot* Windows.
- **Node Klien (Edge Nodes):** Sembilan komputer Worker (PC 2 hingga PC 10) yang terhubung sebagai klien DHCP ke hotspot Master.

```
                         [ PC 1: MASTER NODE ]
                    IP: 192.168.137.1 | Port: 5555
                                  │
         ┌────────────────────────┼────────────────────────┐
         │ (Wi-Fi)                │ (Wi-Fi)                │ (Wi-Fi)
         ▼                        ▼                        ▼
[ PC 2: WORKER 01 ]      [ PC 3: WORKER 02 ]      [ PC 10: WORKER 09 ]
IP: 192.168.137.11       IP: 192.168.137.12       IP: 192.168.137.19
Local Cores: 4           Local Cores: 8           Local Cores: 2
Local Index: Stored      Local Index: Stored      Local Index: Stored
```

---

## 2. Prinsip Pemisahan Komponen

### A. Komputer Master (PC 1)
- **Tanggung Jawab:**
  1. Bertindak sebagai server TCP yang mendengarkan koneksi pada port `5555`.
  2. Menerima registrasi dari 9 Worker dan mencatat profil kapasitas (CPU Cores & RAM).
  3. Mengelola siklus hidup Worker dan memantau heartbeat setiap 3 detik.
  4. Mendekomposisi dataset dokumen menjadi chunk tugas (*Task Chunks*).
  5. Menyeimbangkan pembagian beban tugas secara dinamis (*Dynamic Load Balancing*).
  6. Menangani kegagalan (*Fault Tolerance*): re-queue dan redistribusi chunk jika Worker mati.
  7. Mem-broadcast query pencarian ke seluruh Worker aktif.
  8. Menggabungkan hasil pencarian lokal dari seluruh Worker (*K-Way Merge Sort*) dan menampilkan Global Top-K di terminal CLI.
- **Batasan:** Master **tidak pernah** melakukan parsing teks dokumen, tidak membuat inverted index, dan tidak mengakses filesystem komputer Worker secara langsung.

### B. Komputer Worker (PC 2–10)
- **Tanggung Jawab:**
  1. Menghubungkan soket TCP ke IP Master.
  2. Mengirimkan handshake dengan payload spesifikasi hardware lokal.
  3. Mengirimkan sinyal heartbeat secara periodik di background thread.
  4. Menerima task chunk dokumen melalui soket TCP dari Master.
  5. Mengeksekusi tokenisasi, stopword removal, dan kalkulasi term frequency menggunakan `multiprocessing` pada seluruh core CPU lokal.
  6. Membangun dan memperbarui Inverted Index lokal pada folder `indexes/`.
  7. Mengeksekusi pencarian lokal saat menerima query pencarian dan mengembalikan skor TF-IDF/BM25 ke Master.
- **Batasan:** Worker **tidak pernah** mengoordinasikan worker lain, tidak menerima koneksi dari worker lain, dan tidak memiliki akses ke dataset master secara keseluruhan.

---

## 3. Alur Komunikasi End-to-End

```
Worker (PC 2-10)                                 Master (PC 1)
       │                                               │
       ├─── 1. TCP Connect (Port 5555) ───────────────>│
       ├─── 2. HANDSHAKE_REQ (Specs: Cores, RAM) ─────>│
       │<── 3. HANDSHAKE_ACK (Heartbeat: 3s) ──────────┤
       │                                               │
   [ Loop Heartbeat: Setiap 3 Detik ]                  │
       ├─── 4. HEARTBEAT (CPU%, RAM%, Status) ────────>│
       │<── 5. HEARTBEAT_ACK ──────────────────────────┤
       │                                               │
   [ Distribusi Indexing Dokumen ]                     │
       │<── 6. ASSIGN_INDEX_TASK (Doc Chunk) ──────────┤
       │    (Pemrosesan Multiprocessing Lokal)         │
       ├─── 7. TASK_COMPLETED (Terms count, Time) ────>│
       │                                               │
   [ Eksekusi Query Pencarian ]                        │
       │<── 8. SEARCH_QUERY (Keywords, Top-K) ─────────┤
       │    (Pencarian Inverted Index Lokal)           │
       ├─── 9. SEARCH_RESULT (Local Top-K Hits) ──────>│
       │                                               │
```
