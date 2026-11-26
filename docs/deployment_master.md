# Panduan Deployment: Komputer Master (PC 1)

Petunjuk langkah-demi-langkah instalasi dan pengoperasian khusus untuk Komputer Master (PC 1).

---

## 1. Persyaratan Sistem
- Sistem Operasi: Windows 10 / 11 64-bit.
- Python 3.10 atau versi lebih baru.
- Perangkat Wi-Fi yang mendukung fitur Windows Mobile Hotspot.
- Hak akses Administrator untuk konfigurasi firewall.

---

## 2. Persiapan Jaringan (Mobile Hotspot)

1. Buka **Settings** Windows \(\to\) **Network & Internet** \(\to\) **Mobile Hotspot**.
2. Konfigurasikan:
   * **Network name (SSID):** `UAS_KPT_NET`
   * **Network password:** `kpt2026uas`
   * **Share over:** Wi-Fi
3. Aktifkan saklar **Mobile Hotspot** ke posisi **ON**.
4. Buka PowerShell / Command Prompt dan jalankan:
   ```cmd
   ipconfig
   ```
5. Temukan adapter hotspot (biasanya bernama *Local Area Connection\*...* atau *Wi-Fi Direct*). Catat alamat IPv4 (standar Windows: `192.168.137.1`).

---

## 3. Konfigurasi Firewall Windows Defender

Buka PowerShell sebagai Administrator dan jalankan perintah berikut untuk mengizinkan koneksi TCP masuk pada port `5555`:
```powershell
netsh advfirewall firewall add rule name="DistributedSearchMaster" dir=in action=allow protocol=TCP localport=5555
```

---

## 4. Instalasi dan Menjalankan Master

1. Masuk ke direktori proyek pada PC 1:
   ```cmd
   cd d:\KULIAH\KULIAH SEM 5\KPT\UASKPT
   ```
2. Jalankan skrip setup:
   ```cmd
   scripts\setup_master.bat
   ```
3. Konfigurasi dapat diberikan melalui environment variable atau opsi CLI:
   ```env
   MASTER_HOST=192.168.137.1
   MASTER_PORT=5555
   EXPECTED_WORKERS=9
   ```
   `.env.example` hanya template; file `.env` tidak dimuat otomatis. Master default bind ke
   `0.0.0.0`; gunakan `--host` dan `--port` bila perlu mengubahnya.
4. Jalankan aplikasi Master Node:
   ```cmd
   python master/main.py --host 0.0.0.0 --port 5555 --expected-workers 9
   ```
5. Pantau terminal CLI. Tunggu hingga kesembilan Worker (PC 2–10) berhasil terhubung dan statusnya terdaftar sebagai `READY`.

Master dapat dijalankan dari paket yang berisi `master/`, `shared/`, `requirements-master.txt`,
dan `scripts/setup_master.bat`; korpus lokal berada pada `dataset/documents` relatif terhadap
paket Master. Instal dependency dengan `pip install -r requirements-master.txt`.
