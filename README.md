# MegaMart Hybrid Data Warehouse & Data Quality ETL Pipeline

Pipeline *Data Engineering* end-to-end dengan **Arsitektur Medallion (`Bronze → Governance → Silver → Gold`)** yang dirancang untuk berjalan secara **Hybrid**: **Eksekusi Lokal (Python + DuckDB + Parquet)** maupun **Cloud Data Warehouse (Google Cloud BigQuery)**.

Proyek ini dibangun untuk menerapkan presisi perhitungan akuntansi, gerbang validasi kualitas data berbasis metadata, isolasi anomali otomatis (*quarantine*), penyamaran data sensitif (*PII Masking*), serta rekonsiliasi lintas platform antara lingkungan lokal dan cloud.

---

## Fitur Utama & Keputusan Teknis

* **Arsitektur Medallion Dual-Engine**: Berjalan mulus di **DuckDB** untuk pengembangan lokal dan pengujian CI yang cepat, serta di **Google BigQuery** (`asia-southeast2`) untuk analitik skala cloud.
* **Data Quality Engine Berbasis Metadata**: Mengevaluasi **26 aturan validasi otomatis** yang didefinisikan di file YAML mencakup dimensi *Completeness*, *Uniqueness*, *Validity*, *Accuracy*, *Consistency*, dan *Timeliness* dengan presisi pembulatan `Decimal` (`ROUND_HALF_UP`).
* **Karantina Otomatis & Kepatuhan Privasi PII**: Memisahkan data bermasalah (seperti selisih perhitungan PPN 11% dan format identitas pelanggan yang tidak valid) ke tabel `Governance.quarantine_*`, sekaligus menyamarkan informasi sensitif (`nik`, `phone`, `email`) pada lapisan `Silver`.
* **Rekonsiliasi Skema & Angka Nol di Depan (*Leading-Zero*)**: Menerapkan ingesti `STRING` eksplisit pada lapisan `Bronze` (`all_varchar=true` di DuckDB dan skema `STRING` eksplisit di BigQuery) agar fitur *auto-detect* numerik tidak menghapus angka `0` di depan NIK 16 digit maupun nomor telepon Indonesia, diikuti konversi tipe data analitik (`SAFE_CAST` / `TRY_CAST`) di lapisan `Silver` dan `Gold`.
* **Siap BI & CI/CD**: Menghasilkan *data mart* terkurasi yang terhubung langsung ke **Power BI** dan tervalidasi otomatis melalui **GitHub Actions**.

---

## Alur Arsitektur Pipeline Hybrid

```text
File CSV Mentah (Transactions, Customers, Inventory, Stores, Bank Settlements)
       │
       ├──► [Engine Lokal: DuckDB] ──────► Ekspor Parquet ──► Power BI & GitHub Actions CI
       │
       └──► [Engine Cloud: BigQuery] ────► Dataset GCP (mart-etl-gcp / asia-southeast2)
                   │
                   ├─► 1. Lapisan Bronze     : Ingesti schema-on-read bertipe STRING murni
                   ├─► 2. Lapisan Governance : 26 Aturan DQ YAML + dq_audit_results + Tabel Quarantine
                   ├─► 3. Lapisan Silver     : Data bersih, deduplikasi, casting tipe data, & PII Masking
                   └─► 4. Lapisan Gold       : Data mart analitik (tabel fakta & ringkasan)
```

---

## Hasil Rekonsiliasi Lintas Platform (DuckDB vs. BigQuery)

Kedua *engine* menghasilkan jumlah baris, isolasi data bermasalah, dan metrik audit kualitas data yang identik:

* **Transaksi Bersih (`Silver.transactions`)**: **134.869** baris valid (`100% klop`)
* **Transaksi Terkarantina (`Governance.quarantine_transactions`)**: **2.176** baris diisolasi karena selisih PPN 11% melebihi toleransi `1.00` (`100% klop`)
* **Pelanggan Bersih (`Silver.customers`)**: **9.343** baris valid dengan *PII Masking* (`100% klop`)
* **Pelanggan Terkarantina (`Governance.quarantine_customers`)**: **657** baris diisolasi karena NIK bukan 16 digit atau format email tidak valid (`100% klop`)
* **Data Mart Analitik (`Gold.*`)**: `fact_transactions` (134.869 baris), `mart_daily_sales` (84.297 baris), `mart_bank_reconciliation` (1.098 baris), `mart_inventory_health` (882.962 baris), dan `mart_dq_scorecard` (16 ringkasan dimensi).

---

## Struktur Repositori

* `dq_rules.yaml` & `dq_engine.py`: Definisi aturan validasi berbasis metadata dan logika eksekusi pengecekan kualitas data.
* `run_dq_rules.py` & `run_sql.py`: Orkestrator ETL lokal DuckDB dan penjalan skrip SQL.
* `transform_bronze.sql`, `transform_silver.sql`, `transform_gold.sql`, `ddl_audit.sql`: Transformasi SQL Medallion modular dan skema tabel tata kelola (*governance*).
* `run_bigquery_pipeline.py`: Pipeline ETL Google Cloud BigQuery, pencatat audit DQ, serta pembangun lapisan `Silver` dan `Gold`.
* `Daily_sales-Bank Recon.pbix` & `dashboard_preview.png`: Dasbor eksekutif Power BI beserta pratinjau visualnya.
* `.github/workflows/`: Otomasi pengujian pipeline CI/CD.

---

## Cara Menjalankan

### 1. Pipeline Lokal (DuckDB)
```bash
pip install -r requirements.txt
python run_dq_rules.py
```

### 2. Pipeline Cloud (Google BigQuery)
Pastikan kredensial Google Cloud (*Application Default Credentials*) sudah terkonfigurasi untuk proyek GCP Anda (`mart-etl-gcp`), lalu jalankan:
```bash
gcloud auth application-default login
python run_bigquery_pipeline.py
```

---

## Pratinjau Dasbor Eksekutif

![MegaMart Executive Sales Dashboard](dashboard_preview.png)
