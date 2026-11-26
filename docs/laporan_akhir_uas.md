# RANCANG BANGUN DISTRIBUTED SEARCH ENGINE BERBASIS ARSITEKTUR MASTER–WORKER MENGGUNAKAN PYTHON

## Pemetaan awal persyaratan dan bukti proyek

| Persyaratan | Bukti yang tersedia | Catatan untuk penulisan |
|---|---|---|
| Arsitektur Master–Worker, TCP/JSON, task decomposition, pencarian terdistribusi | Modul `master/`, `worker/`, `shared/`; dokumentasi `docs/architecture.md` dan `docs/communication_protocol.md` | Implementasi dapat dijelaskan dari source code. Nilai port perlu dipastikan: konfigurasi program default 5000, sedangkan `.env.example` dan dokumentasi lama menyebut 5555. |
| Inverted Index dan pemeringkatan | `worker/indexer.py`, `worker/search_engine.py`, `master/search_coordinator.py` | Penjelasan algoritma pada BAB IV akan mengikuti perilaku kode aktual. |
| Multiprocessing dan load balancing | `worker/parallel_processor.py`, `master/load_balancer.py`, serta tes terkait | Keberadaan tes menunjukkan skenario otomatis yang disiapkan; status lulus perlu didukung keluaran eksekusi tes. |
| Fault tolerance, heartbeat, retry/requeue, generation/attempt ID | `master/fault_tolerance.py`, `master/task_scheduler.py`, `master/worker_manager.py`, tes integrasi relevan | Bedakan implementasi dan simulasi otomatis dari eksperimen fisik. |
| Dataset 24 TXT | `dataset/documents/` memuat 24 file TXT langsung di direktori tersebut | Terdapat pula fixture/subdirektori; hitungan ini khusus berkas yang ditemukan langsung pada direktori dataset yang dipakai benchmark runner. |
| Benchmark | CSV benchmark dan `docs/performance_evaluation.md` | CSV bertanggal 23 November 2026 melaporkan 24 dokumen, 2 Worker untuk distributed, serta satu warm-up dan lima pengulangan. Data scalability terbaru hanya tersedia untuk 1 dan 2 Worker; 4, 6, dan 9 berstatus dilewati karena Worker online tidak cukup. |
| Pengujian 10 komputer fisik | README dan dokumentasi arsitektur menyebut target 1 Master + 9 Worker; CSV mencatat 2 Worker aktual | Belum ditemukan bukti log/screenshot atau hasil yang membuktikan eksperimen 10 komputer fisik telah dilakukan. Klaim fisik ditahan sampai ada bukti. |
| Spesifikasi perangkat dan konfigurasi aktual | Template deployment dan konfigurasi kode tersedia | Model perangkat, CPU/RAM, OS, alamat IP tiap node, dan jumlah proses aktual harus dilengkapi dari catatan pengujian, bukan disimpulkan dari contoh dokumentasi. |

## Kerangka laporan yang direncanakan

1. **BAB I Pendahuluan** — latar belakang dan tujuan proyek.
2. **BAB II Studi Pustaka** — komputasi paralel/terdistribusi, Master–Worker, pembagian tugas, multiprocessing, TCP/JSON, penjadwalan dan penyeimbangan beban, toleransi kesalahan, heartbeat dan pemulihan tugas, temu balik informasi, inverted index, BM25, serta metrik evaluasi yang digunakan.
3. **BAB III Metodologi** — rancangan eksperimen, arsitektur/topologi yang benar-benar teruji, alur kerja, konfigurasi yang tersedia dan placeholder spesifikasi, skenario benchmark dan pengujian.
4. **BAB IV Hasil dan Pembahasan** — implementasi berdasarkan kode, pengujian otomatis/simulasi/fisik secara terpisah, data CSV, analisis hasil dan batasan.
5. **BAB V Kesimpulan** — capaian yang dapat didukung bukti dan saran pengembangan.

---

# BAB I. PENDAHULUAN

## 1.1 Latar Belakang

Dokumen digital digunakan dalam berbagai kegiatan akademik dan organisasi, sehingga kebutuhan untuk menemukan informasi yang relevan di dalam kumpulan dokumen menjadi semakin penting. Pencarian berbasis kata kunci perlu melakukan lebih dari sekadar memeriksa keberadaan kata: sistem juga perlu mengorganisasi istilah dokumen dan menyajikan dokumen menurut tingkat relevansinya. Pada koleksi yang besar atau terus bertambah, proses membaca, memproses, dan mencari seluruh dokumen dapat membutuhkan sumber daya komputasi dan waktu yang semakin besar.

Pemrosesan sekuensial pada satu proses merupakan pendekatan yang sederhana, tetapi seluruh pekerjaan dikerjakan bergantian pada satu alur eksekusi. Komputasi paralel menawarkan cara untuk menjalankan bagian-bagian pekerjaan yang independen secara bersamaan, misalnya memproses beberapa dokumen pada beberapa inti prosesor. Namun, peningkatan jumlah proses tidak otomatis membuat pekerjaan lebih cepat. Bagian yang tidak dapat diparalelkan, biaya pembuatan proses, dan koordinasi dapat membatasi percepatan yang diperoleh; hal ini sejalan dengan analisis batas percepatan oleh Amdahl [1].

Komputasi terdistribusi memperluas pemrosesan ke beberapa komputer yang berkomunikasi melalui jaringan. Pendekatan ini dapat memanfaatkan sumber daya dari lebih dari satu mesin, tetapi membawa tantangan tambahan: pekerjaan harus dibagi dan dijadwalkan, data perlu dikirim melalui jaringan, serta kegagalan koneksi atau node perlu ditangani. Model pemrosesan terdistribusi seperti MapReduce memperlihatkan bagaimana pekerjaan dapat dibagi menjadi unit-unit paralel dan dikoordinasikan pada sekumpulan komputer [2]. Dalam proyek ini, pembagian tersebut diwujudkan dengan arsitektur *Master–Worker*: Master mengelola registrasi, penjadwalan task, pemantauan, serta agregasi; Worker memproses dokumen dan melayani pencarian pada indeks lokalnya.

Sistem yang dibangun menggunakan Python dan komunikasi TCP dengan pesan JSON yang dibingkai menggunakan prefiks panjang empat byte. Task pengindeksan dapat diarahkan ke Worker, sedangkan Worker menggunakan pemrosesan lokal berbasis `multiprocessing`. Kebutuhan akan pembagian beban dinamis muncul karena kapasitas dan keadaan Worker dapat berbeda. Sistem juga menyediakan mekanisme pemantauan heartbeat, timeout, percobaan ulang, dan penjadwalan ulang task untuk menghadapi Worker yang berhenti merespons. Karena itu, keberhasilan sistem tidak hanya ditentukan oleh algoritma pencarian, tetapi juga oleh koordinasi dan pemulihan pekerjaan.

Pada sisi temu balik informasi, proyek menyimpan istilah dalam *inverted index* agar dokumen yang memuat istilah query dapat ditemukan tanpa memindai seluruh teks secara langsung pada setiap pencarian. Hasil pencarian kemudian diberi skor relevansi. BM25 merupakan model pemeringkatan probabilistik yang memperhitungkan frekuensi istilah dalam dokumen dan panjang dokumen [3]. Implementasi aktual dan kesesuaian antara algoritma tersebut dengan kode akan dijelaskan berdasarkan pemeriksaan modul pencarian pada bab implementasi.

Proyek ini menyediakan tiga pendekatan yang dapat dibandingkan, yaitu pemrosesan sekuensial, paralel lokal, dan terdistribusi. Hasil benchmark yang tersedia mencakup 24 dokumen dan pengujian terdistribusi dengan dua Worker aktual. Pada berkas scalability, skenario empat, enam, dan sembilan Worker berstatus dilewati karena jumlah Worker online tidak mencukupi. Dengan demikian, hasil yang ada belum mendukung klaim pengujian pada sembilan Worker fisik. Ukuran korpus yang kecil juga membuat biaya proses dan komunikasi dapat lebih besar daripada pekerjaan pengindeksan itu sendiri, sehingga kinerja harus dibahas berdasarkan angka terukur, bukan diasumsikan selalu meningkat ketika Worker ditambahkan.

Pengembangan sistem ini relevan dengan mata kuliah Komputasi Paralel dan Terdistribusi karena menggabungkan pemecahan pekerjaan, pemrosesan multiprocessing pada node, komunikasi antarnode, penjadwalan beban, pemantauan kesehatan, serta pengukuran kinerja. Proyek ini menjadi sarana untuk mengamati manfaat dan biaya koordinasi secara langsung: pemrosesan dapat dibagi, tetapi hasil akhirnya tetap dipengaruhi overhead jaringan, karakteristik dataset, dan kapasitas node yang benar-benar tersedia.

## 1.2 Tujuan

Tujuan proyek ini adalah sebagai berikut.

1. Membangun aplikasi *Distributed Search Engine* menggunakan arsitektur *Master–Worker*.
2. Mengimplementasikan *Task Decomposition* untuk membagi dokumen menjadi pekerjaan pengindeksan.
3. Menerapkan `multiprocessing` pada Worker untuk memproses dokumen secara paralel di satu node.
4. Mengimplementasikan komunikasi TCP dan pemrosesan dokumen pada beberapa Worker.
5. Menerapkan *Dynamic Load Balancing* berdasarkan kapasitas, ketersediaan sumber daya, dan beban Worker.
6. Menerapkan mekanisme *Fault Tolerance* yang mencakup pemantauan heartbeat, timeout, retry, requeue, reconnect, serta identifikasi sesi dan percobaan task.
7. Mengimplementasikan pencarian dokumen menggunakan *Inverted Index* dan pemeringkatan BM25 sesuai perilaku implementasi.
8. Mengevaluasi kinerja pemrosesan sekuensial, paralel lokal, dan terdistribusi menggunakan data benchmark yang benar-benar tersedia.

## Daftar pustaka awal BAB I

[1] G. M. Amdahl, “Validity of the Single Processor Approach to Achieving Large Scale Computing Capabilities,” *Proceedings of the AFIPS Spring Joint Computer Conference*, vol. 30, pp. 483–485, 1967. [https://doi.org/10.1145/1465482.1465560](https://doi.org/10.1145/1465482.1465560).

[2] J. Dean dan S. Ghemawat, “MapReduce: Simplified Data Processing on Large Clusters,” dalam *Proceedings of the 6th Symposium on Operating Systems Design and Implementation (OSDI)*, 2004, pp. 137–150. [https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/](https://research.google/pubs/mapreduce-simplified-data-processing-on-large-clusters/).

[3] S. E. Robertson dan S. Walker, “Some Simple Effective Approximations to the 2-Poisson Model for Probabilistic Weighted Retrieval,” dalam *Proceedings of the 17th Annual International ACM SIGIR Conference on Research and Development in Information Retrieval*, 1994, pp. 232–241. [PDF prosiding](https://www.staff.city.ac.uk/~sbrp622/papers/robertson_walker_sigir94.pdf).
