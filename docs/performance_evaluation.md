# Panduan Evaluasi Kinerja (Performance Evaluation)

Dokumentasi ini menjelaskan metodologi pengujian, formula metrik, dan skenario evaluasi sesuai ketentuan UAS Komputasi Paralel dan Sistem Terdistribusi.

---

## 1. Formula Metrik Evaluasi

### A. Execution Time (\(T\))
Waktu indexing dan search diukur terpisah. Nilai utama tiap fase adalah median dari lima pengulangan terukur setelah satu warm-up:
$$T_{\text{median}} = \operatorname{median}(T_1, \ldots, T_5) \quad (\text{satuan: detik})$$

### B. Speedup (\(S_p\))
Indexing dibandingkan hanya dengan baseline sequential indexing; search dibandingkan hanya dengan baseline sequential search:
$$S_p = \frac{T_{\text{sequential, phase}}}{T_{\text{method, phase}}}$$
Kedua waktu pada rumus berasal dari median untuk fase yang sama.

### C. Efficiency (\(E_p\))
Mengukur persentase efisiensi pemanfaatan sumber daya komputasi paralel:
$$E_p = \frac{S_p}{p} \times 100\% = \frac{T_1}{p \cdot T_p} \times 100\%$$

### D. Throughput (\(X\))
Banyaknya dokumen yang dapat diproses dan diindeks per satuan waktu:
$$X = \frac{N_{\text{dokumen}}}{T_p} \quad (\text{satuan: dokumen/detik})$$

### E. CPU dan RAM
CPU/RAM lokal mengagregasi proses benchmark dan child process multiprocessing. CPU distributed adalah rata-rata metrik heartbeat Worker yang terlibat; RAM adalah jumlah perkiraan penggunaan RAM Worker tersebut. Nilai dapat kosong jika metrik heartbeat atau `psutil` tidak tersedia.

## Menjalankan Benchmark

Jalankan Master, lalu jalankan Worker yang ingin diukur. Di terminal Master:

```text
benchmark [dataset_dir] [query...]
scalability [dataset_dir] [query...]
```

Contoh:

```text
benchmark dataset/documents sistem terdistribusi
scalability dataset/documents sistem terdistribusi
```

`benchmark` membandingkan sequential, multiprocessing lokal, dan semua Worker ONLINE yang tersedia. `scalability` menguji 1, 2, 4, 6, dan 9 Worker. Jumlah yang tidak tersedia ditandai `SKIPPED` dan metrik performanya dibiarkan kosong; hasil tidak diestimasi.

Kedua perintah menulis CSV ke `benchmarks/benchmark_results.csv` dan `benchmarks/scalability_results.csv`. Tabel/CSV memiliki baris terpisah untuk fase `INDEXING` dan `SEARCH`, berisi waktu median serta waktu tiap pengulangan. Ketiga metode memakai dokumen dan query yang sama. Index lokal mengukur preprocessing, pembangunan inverted index, dan penyimpanan file; index distributed mengukur alur TCP dan penyimpanan Worker. Search tidak memasukkan waktu indexing.

Setiap metode menjalankan satu warm-up dan lima pengulangan default. Median hanya ditampilkan jika kelima pengulangan fase selesai; sample time tetap dicatat saat fase gagal tetapi tidak digunakan sebagai hasil performa. Pengulangan lokal memakai indeks yang sama setelah warm-up; pengulangan distributed juga memperbarui indeks dengan ID dokumen yang sama. Jadi hasil indexing adalah **warm re-index**, bukan cold-start. Gunakan indeks Worker yang kosong atau berisi tepat korpus uji sebelum benchmark. Jika hasil doc ID search berbeda dari baseline, status menjadi `RESULT_MISMATCH` dan speedup tidak dihitung.

Untuk fase search, `actual_workers` dan `search_workers_responded` adalah jumlah Worker yang benar-benar merespons (minimum per query/pengulangan); `search_workers_targeted` adalah jumlah Worker terpilih yang ONLINE dan memiliki index. Search dikirim ke seluruh Worker terpilih yang memenuhi kondisi itu. Respons yang kurang menghasilkan status `PARTIAL_SEARCH` dan speedup/efficiency search kosong, bukan klaim performa lengkap.

Efisiensi indexing memakai jumlah Worker aktual. Efisiensi search memakai jumlah Worker yang merespons. Jika jumlah Worker berubah antarpengulangan, status `VARIABLE_WORKERS` mencegah perhitungan efficiency yang menyesatkan.

CPU lokal menjumlahkan pemakaian proses utama dan child process, lalu menormalkannya terhadap jumlah logical CPU. CPU/RAM distributed hanya menggunakan sampel heartbeat baru selama fase dan diagregasi per pasangan hostname/alamat host agar beberapa Worker lokal pada mesin yang sama tidak menggandakan RAM sistem; CPU dikosongkan untuk fase terlalu singkat untuk pengukuran yang berarti, dan RAM/CPU dikosongkan jika heartbeat baru tidak tertangkap. CSV menyimpan nilai kosong, bukan menyalin metrik lama.

CSV dari runner versi sebelumnya memakai satu pengulangan gabungan dan kolom `queries_responded` menghitung query, bukan Worker. File historis tersebut tidak diubah atau dianggap valid untuk perbandingan median; jalankan kembali benchmark untuk menghasilkan format baru. Waktu multiprocessing/distributed yang lebih lambat tetap dilaporkan apa adanya, termasuk overhead proses dan TCP pada dataset kecil.

Skrip lokal dapat dijalankan mandiri:

```powershell
python benchmarks/sequential.py
python benchmarks/local_parallel.py
```

Distributed benchmark membutuhkan Master dan koneksi Worker hidup, sehingga adapter `distributed_test.py` dan `scalability_test.py` dijalankan dari CLI Master. Untuk hasil yang dapat dibandingkan, gunakan dataset dan query yang sama, serta indeks Worker yang bersih atau berisi tepat korpus tersebut. Indeks Worker yang telah berisi dokumen lain dapat memengaruhi hasil pencarian; kolom `query_results_match_sequential` membantu mendeteksi perbedaan hasil.
