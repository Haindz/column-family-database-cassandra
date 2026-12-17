# Proyek Akhir — Analitik Telemetri Perangkat Berbasis Wide-Column Database (Apache Cassandra)

Implementasi prototipe penyimpanan dan analitik data telemetri *time-series* menggunakan **Apache Cassandra 4.1** dengan dataset publik **UCI Appliances Energy Prediction**.

- **Penyusun:** Much Hafidz Indrajid (3324600012)
- **Program Studi:** Sains Data Terapan, Departemen Teknik Informatika dan Komputer, Politeknik Elektronika Negeri Surabaya
- **Tanggal Penyelesaian / Akses Data:** 17 Desember 2026

## Struktur Direktori

```text
proyek-cassandra-iot/
├── data/
│   └── energydata_complete.csv      # Dataset publik UCI (19.735 baris, 29 kolom)
├── docker-compose.yml               # Layanan Apache Cassandra 4.1 single-node
├── requirements.txt                 # Dependensi Python (cassandra-driver, pandas)
├── schema.cql                       # DDL keyspace & 3 tabel utama
├── 01_inventory.py                  # Inventarisasi awal, missing values, & duplikat CSV
├── 02_ingest.py                     # Unpivot CSV, single-partition UNLOGGED BATCH, & benchmark tulis
├── 03_validate_and_queries.py       # Validasi jumlah baris, kueri operator, uji khusus, & benchmark baca
├── LAPORAN.md                       # Laporan teknis lengkap
└── README.md
```

## Sumber Data, Sitasi & Lisensi

- **Dataset:** UCI Machine Learning Repository — *Appliances Energy Prediction*
- **Tautan Resmi:** https://archive.ics.uci.edu/dataset/374/appliances+energy+prediction
- **Berkas Dipakai:** `energydata_complete.csv` (seluruh dataset: `19.735` baris, interval 10 menit, rentang `2016-01-11 17:00:00` s.d. `2016-05-27 18:00:00`; `26` kolom sensor diimpor, kolom acak `rv1` dan `rv2` dikecualikan)
- **Lisensi:** Creative Commons Attribution 4.0 International (**CC BY 4.0**)
- **Tanggal Akses:** 17 Desember 2026
- **Catatan Pemilihan:** Dipilih sebagai alternatif dataset ringan untuk lingkungan laptop lokal; karena tidak memiliki ID perangkat fisik dan RSSI, setiap kolom sensor dipetakan sebagai kanal pengukuran logis (`channel_id`).

## Prasyarat

- Docker Desktop (WSL2 backend pada Windows)
- Python 3.x dengan `venv`

## Cara Menjalankan Proyek

1. **Jalankan Container Cassandra 4.1**
   ```powershell
   docker compose up -d
   ```
   Tunggu sekitar 45–60 detik hingga node berstatus **`UN`** (*Up/Normal*):
   ```powershell
   docker exec -it cassandra-iot nodetool status
   ```

2. **Siapkan Virtual Environment Python**
   ```powershell
   python -m venv .venv
   .venv\Scripts\activate
   pip install -r requirements.txt
   ```

3. **Inventarisasi Dataset Sumber**
   ```powershell
   python 01_inventory.py
   ```

4. **Buat Skema, Ingest Data & Ukur Throughput Tulis**
   ```powershell
   python 02_ingest.py
   ```
   Skrip otomatis menjalankan `schema.cql`, melakukan benchmark tulis pada subset `1.000`, `5.000`, dan `19.735` baris CSV menggunakan *single-partition `UNLOGGED BATCH`* (ukuran *chunk* 25 baris), dan mengisi penuh keyspace `smart_building` (`513.110` pengukuran per tabel riwayat/metrik dan `26` baris kondisi terkini).

5. **Validasi, Uji Kueri Operator & Benchmark Baca**
   ```powershell
   python 03_validate_and_queries.py
   ```

6. **Periksa Statistik Fisik & Ukuran Partisi**
   ```powershell
   docker exec -it cassandra-iot nodetool flush smart_building
   docker exec -it cassandra-iot nodetool tablestats smart_building
   ```

7. **Penghentian & Pembersihan Opsional**
   ```powershell
   # Hapus auto-snapshot sisa TRUNCATE benchmark untuk menghemat ruang disk
   docker exec -it cassandra-iot nodetool clearsnapshot smart_building

   # Hentikan container (data tetap tersimpan di volume cassandra_data)
   docker compose down
   ```

## Catatan Penting

- Jangan menjalankan `SELECT COUNT(*)` tanpa filter `WHERE` pada `history_by_channel_day` atau `measurements_by_metric_day` karena memicu *full table scan* dan `ReadTimeout` (`code=1200`). Skrip `03_validate_and_queries.py` menghitung jumlah baris per partisi secara paralel.
- Kebijakan retensi `default_time_to_live = 31536000` (365 hari) pada `history_by_channel_day` merupakan eksperimen desain skema, bukan atribut dari dataset sumber.
