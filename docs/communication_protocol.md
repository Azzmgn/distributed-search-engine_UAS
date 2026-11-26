# Protokol Komunikasi Jaringan (TCP / JSON Framing)

Dokumentasi ini mengatur spesifikasi teknis protokol komunikasi antara Master Node dan Worker Node.

---

## 1. Mekanisme Framing TCP

Karena TCP bersifat *byte-stream oriented*, pesan yang dikirim berurutan dapat tergabung (*sticky packets*) atau terpotong (*fragmentation*). Untuk menjamin keutuhan setiap pesan, sistem menerapkan **Length-Prefix Framing**:

```
+------------------------------------+-------------------------------------------+
| 4-Byte Payload Length              | JSON Encoded Payload                      |
| Format: unsigned int (Big-Endian)  | Encoding: UTF-8                           |
| struct: '>I'                       | Isi: Dictionary JSON                      |
+------------------------------------+-------------------------------------------+
```

### Prosedur Penerimaan:
1. Socket membaca tepat 4 byte pertama untuk mendapatkan integer panjang payload (`N`).
2. Socket membaca tepat `N` byte berikutnya untuk mendapatkan raw payload.
3. Raw payload di-decode dari byte UTF-8 menjadi string, lalu di-parse menggunakan parser JSON.

---

## 2. Struktur Dasar Pesan (JSON Header)

Setiap pesan JSON memiliki atribut wajib:
```json
{
  "version": "1.0",
  "type": "MESSAGE_TYPE_STRING",
  "sender_id": "IDENTITAS_PENGIRIM",
  "timestamp": 1732338000.123
}
```

---

## 3. Spesifikasi Tipe Pesan

### 3.1 HANDSHAKE_REQ (Worker -> Master)
Dikirim oleh Worker saat pertama kali terkoneksi untuk mendaftarkan identitas dan hardware.
```json
{
  "version": "1.0",
  "type": "HANDSHAKE_REQ",
  "sender_id": "WORKER_01",
  "worker_id": "WORKER_01",
  "specs": {
    "cpu_cores_logical": 8,
    "cpu_cores_physical": 4,
    "ram_total_mb": 16384,
    "os": "Windows 11",
    "python_version": "3.10.11"
  },
  "timestamp": 1732338001.0
}
```

### 3.2 HANDSHAKE_ACK (Master -> Worker)
Konfirmasi keberhasilan registrasi dari Master.
```json
{
  "version": "1.0",
  "type": "HANDSHAKE_ACK",
  "sender_id": "MASTER",
  "status": "OK",
  "heartbeat_interval": 3.0,
  "timestamp": 1732338001.05
}
```

### 3.3 HEARTBEAT (Worker -> Master)
Dikirim oleh Worker setiap 3 detik untuk melaporkan metrik utilisasi dan status kesiapan.
```json
{
  "version": "1.0",
  "type": "HEARTBEAT",
  "sender_id": "WORKER_01",
  "worker_id": "WORKER_01",
  "status": "READY",
  "metrics": {
    "cpu_percent": 15.4,
    "ram_percent": 42.1
  },
  "timestamp": 1732338004.0
}
```

### 3.4 ASSIGN_INDEX_TASK (Master -> Worker)
Pengiriman potongan korpus dokumen untuk diindeks oleh Worker.
```json
{
  "version": "1.0",
  "type": "ASSIGN_INDEX_TASK",
  "sender_id": "MASTER",
  "task_id": "CHUNK_001",
  "documents": [
    {"doc_id": "DOC_0001", "content": "Teks isi dokumen pertama..."},
    {"doc_id": "DOC_0002", "content": "Teks isi dokumen kedua..."}
  ],
  "timestamp": 1732338010.0
}
```

### 3.5 TASK_COMPLETED (Worker -> Master)
Laporan penyelesaian tugas pemrosesan chunk dokumen.
```json
{
  "version": "1.0",
  "type": "TASK_COMPLETED",
  "sender_id": "WORKER_01",
  "task_id": "CHUNK_001",
  "stats": {
    "docs_processed": 2,
    "unique_terms": 340,
    "duration_sec": 0.42
  },
  "timestamp": 1732338010.45
}
```

### 3.6 SEARCH_QUERY (Master -> Worker)
Broadcast kata kunci pencarian ke seluruh Worker aktif.
```json
{
  "version": "1.0",
  "type": "SEARCH_QUERY",
  "sender_id": "MASTER",
  "query_id": "QRY_20261123_01",
  "query_terms": ["komputasi", "paralel"],
  "top_k": 20,
  "timestamp": 1732338020.0
}
```

### 3.7 SEARCH_RESULT (Worker -> Master)
Pengiriman daftar kandidat dokumen berperingkat lokal dari Worker ke Master.
```json
{
  "version": "1.0",
  "type": "SEARCH_RESULT",
  "sender_id": "WORKER_01",
  "query_id": "QRY_20261123_01",
  "hits": [
    {"doc_id": "DOC_0001", "score": 3.45, "snippet": "pembahasan komputasi paralel..."},
    {"doc_id": "DOC_0054", "score": 1.20, "snippet": "arsitektur komputasi..."}
  ],
  "execution_time_ms": 12.5,
  "timestamp": 1732338020.02
}
```
