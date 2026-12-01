# Dokumentasi Teknis — Pipeline ETL Retail & E-Commerce

Dokumen ini menjelaskan **arsitektur, desain sistem, dan alur eksekusi** pipeline ETL di `main.py`.
Untuk cara instalasi dan menjalankan, lihat [README.md](README.md). Untuk hasil dan analisis, lihat
[laporan/laporan_praktikum.pdf](laporan/laporan_praktikum.pdf).

**Ringkasan satu kalimat:** satu proses Python membaca 4 CSV, mengintegrasikannya dengan Pandas, memvalidasi hasilnya,
lalu menerbitkan 6 CSV ke `output/` secara atomik; Prefect mengorkestrasi urutan task dan mencatat status serta log.

Daftar isi:

1. [Konteks & tujuan](#1-konteks--tujuan)
2. [Arsitektur sistem](#2-arsitektur-sistem)
3. [Mode deployment](#3-mode-deployment)
4. [Desain pipeline (komponen)](#4-desain-pipeline-komponen)
5. [Sequence diagram](#5-sequence-diagram)
6. [Model data](#6-model-data)
7. [Aturan validasi](#7-aturan-validasi)
8. [Desain publish atomik & idempotency](#8-desain-publish-atomik--idempotency)
9. [Keputusan desain & trade-off](#9-keputusan-desain--trade-off)
10. [Penanganan error](#10-penanganan-error)
11. [Strategi pengujian](#11-strategi-pengujian)
12. [Batasan & skalabilitas](#12-batasan--skalabilitas)

---

## 1. Konteks & tujuan

| Aspek | Keterangan |
|---|---|
| Masalah | Data penjualan tersebar di 4 CSV terpisah (transaksi, pelanggan, produk, cabang) dan perlu digabung menjadi satu dataset analitik. |
| Tujuan | Dataset terintegrasi 1 baris per transaksi + ringkasan penjualan, dengan jaminan kualitas data sebelum disimpan. |
| Bukan tujuan | Real-time/streaming, penyimpanan ke database, multi-user concurrency, UI analitik. |
| Teknologi | Python 3.12, pandas 3.1.1 (pengolahan data), Prefect 3.9.5 (orkestrasi & observability), Docker Compose (opsional). |

Prinsip pembagian peran: **Pandas mengolah data, Prefect mengorkestrasi.** Tidak ada logika data di lapisan Prefect;
Prefect hanya membungkus fungsi Python sebagai `@task`/`@flow` agar status, log, dan riwayat run terekam.

---

## 2. Arsitektur sistem

### 2.1 Diagram konteks

```mermaid
flowchart LR
    dev([Mahasiswa / Operator])

    subgraph host[Host lokal / container]
        direction TB
        src[(data/<br/>4 CSV sumber)]
        etl[[main.py<br/>Prefect flow + Pandas]]
        out[(output/<br/>6 CSV hasil)]
        an[latihan/ & tests/<br/>konsumen hasil]
    end

    ps[(Prefect Server<br/>API + UI :4200<br/>SQLite)]

    dev -- "python main.py /<br/>Quick run di UI" --> etl
    src -- read_csv --> etl
    etl -- "publish atomik" --> out
    out --> an
    etl -- "state & log<br/>(HTTP API)" --> ps
    dev -- "browser" --> ps
```

### 2.2 Lapisan

| Lapisan | Isi | Lokasi |
|---|---|---|
| Sumber data | 4 CSV sintetis (UTF-8 dengan BOM) | `data/` |
| Orkestrasi | 1 `@flow` + 6 `@task`, logger Prefect | `main.py` |
| Pengolahan | Pandas: read, clean, merge, validate, groupby | `main.py` (di dalam task) |
| Penyimpanan hasil | CSV `utf-8-sig` (ramah Excel) | `output/` |
| Observability | Prefect Server: status run/task, log, timeline | lokal `:4200` atau container |
| Konsumen | Skrip latihan, uji otomatis, laporan | `latihan/`, `tests/`, `laporan/` |

---

## 3. Mode deployment

Kode `main.py` sama untuk ketiga mode; yang berbeda hanya ke mana Prefect mengirim state & log.

| Mode | Cara menjalankan | Prefect API | UI |
|---|---|---|---|
| A. Lokal tanpa server | `python main.py` | Server sementara (ephemeral) dibuat otomatis lalu dimatikan | Tidak ada riwayat |
| B. Lokal + server | `prefect server start` + `PREFECT_API_URL=http://127.0.0.1:4200/api` | Server lokal persisten | `http://127.0.0.1:4200` |
| C. Docker Compose | `docker compose up -d --build` | Container `prefect-server` | `http://localhost:4200` |

```mermaid
flowchart TB
    subgraph compose[docker compose: retail-etl]
        direction LR
        srv["prefect-server<br/>image prefecthq/prefect:3.9.5-python3.12<br/>prefect server start --host 0.0.0.0"]
        pipe["pipeline<br/>build: prefect + pandas 3.1.1<br/>retail_etl_flow.serve(name='retail-etl')"]
        vol[(volume prefect_data<br/>SQLite riwayat run)]
        srv --- vol
        pipe -- "PREFECT_API_URL<br/>http://prefect-server:4200/api" --> srv
    end
    bind[(bind mount ./ → /opt/project<br/>data/, main.py, output/)]
    pipe --- bind
    browser([Browser]) -- "127.0.0.1:4200" --> srv
```

Catatan mode C:

- `pipeline` menunggu healthcheck `prefect-server` (`/api/health`) sebelum start.
- `.serve()` mendaftarkan deployment `retail-etl` dan menunggu trigger (Quick run di UI atau
  `prefect deployment run 'Indonesian Retail CSV Integration/retail-etl'`).
- Container berjalan sebagai `UID:GID` host agar file di `output/` tidak dimiliki root.
- Port hanya di-bind ke `127.0.0.1` (tidak terekspos ke jaringan).

---

## 4. Desain pipeline (komponen)

```mermaid
flowchart LR
    E["Extract CSV Sources<br/><i>extract_sources()</i>"]
    T["Transform and Integrate<br/><i>transform_data()</i>"]
    V{"Validate Integrated Dataset<br/><i>validate_data()</i>"}
    subgraph stg["output/.staging-* (TemporaryDirectory)"]
        L["Load Integrated CSV<br/><i>load_integrated_data()</i>"]
        S["Create Sales Summaries<br/><i>create_summaries()</i>"]
        P["Publish Outputs<br/><i>publish_outputs()</i>"]
    end
    O[(output/)]
    X[/"Flow Failed<br/>output/ lama utuh"/]

    E -- "4 DataFrame" --> T -- "DataFrame 1000×37" --> V
    V -- lolos --> L --> S --> P -- "os.replace" --> O
    V -- "ValueError" --> X
```

| Task | Input | Output | Tanggung jawab |
|---|---|---|---|
| `extract_sources` | path di `DATA_DIR` | 4 DataFrame | Cek file ada (`FileNotFoundError`), `read_csv`, log jumlah baris. |
| `transform_data` | 4 DataFrame | DataFrame terintegrasi | `copy()`; trim kolom teks; `drop_duplicates()` baris identik; parse `transaction_datetime` (format ketat); `to_numeric(errors="coerce")` 8 kolom; 3× left merge `validate="many_to_one"`; tambah `transaction_month`; log baris sebelum/sesudah. |
| `validate_data` | DataFrame | `True` / `ValueError` | 9 aturan kualitas data (lihat [§7](#7-aturan-validasi)). Gagal = flow berhenti sebelum menulis apa pun. |
| `load_integrated_data` | DataFrame, `staging_dir` | path file | Tulis `integrated_retail_sales.csv` ke staging. |
| `create_summaries` | DataFrame, `staging_dir` | `True` | 5 ringkasan lewat helper `save_summary()` (bukan task) ke staging; cetak ringkasan kota. |
| `publish_outputs` | `staging_dir` | — | `os.replace` tiap CSV ke `output/`; hapus CSV usang di `output/`. |
| `retail_etl_flow` (flow) | — | path hasil | Mengurutkan task, membersihkan sisa staging lama, mengelola `TemporaryDirectory`. |

Task dipanggil langsung (bukan `.submit()`), jadi berjalan **berurutan di satu proses**; DataFrame diteruskan antar task
lewat memori, tidak dipersist oleh Prefect.

---

## 5. Sequence diagram

### 5.1 Run sukses (mode B: lokal + Prefect Server)

```mermaid
sequenceDiagram
    autonumber
    actor U as Operator
    participant F as retail_etl_flow
    participant T as Task (Prefect engine)
    participant PD as Pandas
    participant FS as Filesystem
    participant API as Prefect Server

    U->>F: python main.py
    F->>API: create flow run (Running)
    F->>T: extract_sources()
    T->>FS: cek 4 file di data/
    T->>PD: read_csv x4
    PD-->>T: transactions, customers, products, branches
    T->>API: log jumlah baris, state Completed
    F->>T: transform_data(...)
    T->>PD: trim, drop_duplicates, to_datetime, to_numeric
    T->>PD: merge customers / products / branches (left, many_to_one)
    PD-->>T: DataFrame 1000 x 37
    T->>API: log baris sebelum/sesudah, Completed
    F->>T: validate_data(df)
    T-->>F: True
    F->>FS: hapus sisa output/.staging-* lama
    F->>FS: buat output/.staging-XXXX
    F->>T: load_integrated_data(df, staging)
    T->>FS: tulis integrated_retail_sales.csv (staging)
    F->>T: create_summaries(df, staging)
    T->>FS: tulis 5 summary_*.csv (staging)
    F->>T: publish_outputs(staging)
    T->>FS: os.replace 6 CSV ke output/
    T->>FS: hapus CSV usang di output/
    F->>FS: hapus folder staging
    F->>API: flow run Completed
    F-->>U: path output/integrated_retail_sales.csv
```

### 5.2 Run gagal di validasi (contoh Latihan 2: `customer_id` tidak terdaftar)

```mermaid
sequenceDiagram
    autonumber
    actor U as Operator
    participant F as retail_etl_flow
    participant T as Task (Prefect engine)
    participant FS as Filesystem
    participant API as Prefect Server

    U->>F: python main.py
    F->>T: extract_sources()
    T-->>F: 4 DataFrame (Completed)
    F->>T: transform_data(...)
    Note over T: left join tetap mempertahankan baris,<br/>customer_name = NaN
    T-->>F: DataFrame (Completed)
    F->>T: validate_data(df)
    T->>API: state Failed + traceback
    T-->>F: raise ValueError("...tidak menemukan pasangan...")
    F->>API: flow run Failed
    F-->>U: exception dilempar ke pemanggil
    Note over FS: Load, Summary, Publish tidak berjalan.<br/>output/ dari run sebelumnya tidak tersentuh.
```

### 5.3 Gagal setelah staging dibuat (mis. error di Create Sales Summaries)

```mermaid
sequenceDiagram
    autonumber
    participant F as retail_etl_flow
    participant T as Task
    participant FS as Filesystem

    F->>FS: buat output/.staging-XXXX
    F->>T: load_integrated_data()
    T->>FS: tulis ke staging (Completed)
    F->>T: create_summaries()
    T-->>F: raise Exception (Failed)
    F->>FS: TemporaryDirectory.__exit__ menghapus staging
    Note over FS: publish_outputs tidak pernah dipanggil,<br/>output/ = hasil run sukses terakhir
```

### 5.4 Trigger lewat deployment (mode C: Docker)

```mermaid
sequenceDiagram
    autonumber
    actor U as Operator
    participant UI as Prefect UI/API (container)
    participant R as pipeline container (.serve)
    participant F as retail_etl_flow

    R->>UI: daftarkan deployment "retail-etl", polling
    U->>UI: Quick run / prefect deployment run
    UI-->>R: flow run terjadwal
    R->>F: jalankan flow (alur sama seperti 5.1)
    F->>UI: state & log
    U->>UI: lihat Runs, timeline task, log
```

---

## 6. Model data

### 6.1 Relasi sumber

```mermaid
erDiagram
    CUSTOMERS ||--o{ TRANSACTIONS : "customer_id"
    PRODUCTS  ||--o{ TRANSACTIONS : "product_id"
    BRANCHES  ||--o{ TRANSACTIONS : "branch_id"

    TRANSACTIONS {
        string transaction_id PK
        datetime transaction_datetime
        string customer_id FK
        string product_id FK
        string branch_id FK
        string sales_channel
        string payment_method
        int quantity
        int unit_price
        int gross_amount
        int discount_pct
        int discount_amount
        int shipping_cost
        int tax_amount
        int total_amount
        string order_status
        string campaign
    }
    CUSTOMERS {
        string customer_id PK
        string customer_name
        string gender
        int age
        string city
        string province
        string customer_segment
        date registration_date
        string email
    }
    PRODUCTS {
        string product_id PK
        string product_name
        string category
        string brand
        int unit_price
        string supplier
        string stock_status
    }
    BRANCHES {
        string branch_id PK
        string branch_name
        string city
        string province
        string branch_type
        string manager
    }
```

Kardinalitas: 1.000 transaksi → 200 pelanggan, 30 produk, 8 cabang. Semua relasi many-to-one dari sisi transaksi.

### 6.2 Dataset terintegrasi (`integrated_retail_sales.csv`)

Grain: **1 baris = 1 transaksi** (1.000 baris × 37 kolom).

| Asal | Jumlah kolom | Catatan |
|---|---|---|
| transactions | 17 | semua kolom |
| customers | 8 | tanpa `customer_id` (sudah ada); `city`, `province` = **kota pelanggan** |
| products | 6 | `unit_price` bentrok → `unit_price_product` |
| branches | 5 | `city`, `province` bentrok → `city_branch`, `province_branch` |
| turunan | 1 | `transaction_month` (`YYYY-MM`) |

### 6.3 Ringkasan

Semua dibuat oleh `save_summary()` dengan kolom `transaction_count` dan `sales_total` (jumlah `total_amount`).

| File | Group by | Kolom tambahan | Urutan |
|---|---|---|---|
| `summary_by_city.csv` | `city_branch` (ditulis sebagai `city`) | — | `sales_total` desc |
| `summary_by_category.csv` | `category` | `quantity_sold` | `sales_total` desc |
| `summary_by_channel.csv` | `sales_channel` | — | `sales_total` desc |
| `summary_by_month.csv` | `transaction_month` | — | bulan asc |
| `summary_by_payment_method.csv` | `payment_method` | — | `sales_total` desc |

---

## 7. Aturan validasi

Dijalankan berurutan oleh `validate_data`; aturan pertama yang gagal melempar `ValueError` dan menghentikan flow.

| # | Aturan | Mendeteksi |
|---|---|---|
| 1 | Kolom wajib ada (ID, tanggal, nama dimensi, 8 kolom numerik) | Header CSV berubah |
| 2 | `transaction_id` unik | ID sama dengan isi berbeda (duplikat identik sudah dibuang di transform) |
| 3 | 4 kolom ID tidak kosong | ID kosong — perlu dicek lebih dulu karena pandas mencocokkan NaN dengan NaN saat merge |
| 4 | `transaction_datetime` valid | Tanggal kosong / format bukan `YYYY-MM-DD HH:MM:SS` |
| 5 | `customer_name`, `product_name`, `branch_name` terisi | Foreign key tanpa pasangan (hasil left join = NaN) |
| 6 | 8 kolom numerik terisi | Nilai kosong / bukan angka (hasil `coerce`) |
| 7 | `quantity > 0` | Kuantitas nol / negatif |
| 8 | `unit_price ≥ 0`, `total_amount ≥ 0` | Harga / total negatif |
| 9 | `total_amount = gross − discount + shipping + tax` (toleransi Rp1) | Angka transaksi tidak konsisten |

---

## 8. Desain publish atomik & idempotency

```mermaid
stateDiagram-v2
    [*] --> Bersihkan: hapus output/.staging-* sisa crash
    Bersihkan --> Staging: TemporaryDirectory(dir=output/)
    Staging --> Load
    Load --> Summary
    Summary --> Publish
    Publish --> Selesai: os.replace x6 + hapus CSV usang
    Load --> Rollback: exception
    Summary --> Rollback: exception
    Rollback --> [*]: staging dihapus, output/ lama utuh
    Selesai --> [*]: staging (kosong) dihapus
```

Jaminan:

- **Atomik per file:** staging berada di dalam `output/`, jadi `os.replace` terjadi di filesystem yang sama; pembaca
  selalu melihat file lama utuh atau file baru utuh, tidak pernah file terpotong.
- **All-or-nothing per run (untuk kegagalan sebelum Publish):** tidak ada file yang berpindah sebelum Load dan Summary sukses.
- **Idempoten:** input sama → 6 file identik byte per byte. Syaratnya: hitung ulang penuh dari sumber (tanpa append),
  file ditimpa, tidak ada nilai non-deterministik (waktu, random, UUID).
- **Pemulihan crash:** sisa `.staging-*` dari proses yang mati paksa dihapus di awal run berikutnya.

---

## 9. Keputusan desain & trade-off

| Keputusan | Alasan | Trade-off |
|---|---|---|
| Left join + validasi FK, bukan inner join | Transaksi tanpa pasangan tidak hilang diam-diam; terlihat sebagai NaN lalu digagalkan | Pipeline gagal total walau hanya 1 baris rusak (tidak ada karantina) |
| `validate="many_to_one"` pada merge | Master dengan ID ganda langsung `MergeError`, mencegah baris transaksi terduplikasi | — |
| `drop_duplicates()` baris identik, bukan per key (beda dari modul) | ID sama dengan isi berbeda adalah konflik data, harus ditolak, bukan dipilih salah satunya | Lebih ketat dari modul |
| Ringkasan kota memakai kota **cabang** | Penjualan dicatat di lokasi toko; kode modul tanpa sadar mengelompokkan kota pelanggan | Angka berbeda dari kode modul (8 vs 12 kota) |
| Staging + `os.replace` | Output tidak pernah setengah jadi | Tambahan ±20 baris kode; CSV lain di `output/` ikut terhapus |
| Validasi sebelum Load | Data rusak tidak pernah sampai ke konsumen | — |
| Pandas in-memory, output CSV | Sederhana, cukup untuk 1.000 baris, sesuai modul | Tidak skala ke jutaan baris tanpa perubahan |
| Task sinkron, tanpa retry/cache | Semua kegagalan bersifat data (deterministik); retry tidak membantu | Tidak ada paralelisme |
| Versi library dikunci (`requirements.txt`, image Docker) | Hasil dapat direproduksi | Perlu update manual |

---

## 10. Penanganan error

| Kondisi | Dideteksi oleh | Exception | Status Prefect | Efek ke `output/` |
|---|---|---|---|---|
| File sumber hilang | `extract_sources` | `FileNotFoundError` | Extract Failed → Flow Failed | Tidak berubah |
| Header berubah | `validate_data` #1 (atau `KeyError` di transform) | `ValueError` / `KeyError` | Failed | Tidak berubah |
| ID master ganda | `merge(validate=...)` | `MergeError` | Transform Failed | Tidak berubah |
| Aturan data dilanggar | `validate_data` #2–#9 | `ValueError` | Validate Failed | Tidak berubah |
| Error saat tulis/ringkasan | Load / Summary | apa pun | Failed | Tidak berubah (staging dibuang) |
| Proses dibunuh (SIGKILL) | — | — | Run menggantung | Mungkin tersisa `.staging-*`, dibersihkan run berikutnya |

Semua exception diteruskan ke pemanggil `retail_etl_flow()`, sehingga skrip/CI menerima exit code non-zero.

---

## 11. Strategi pengujian

Semua uji memakai **salinan data di folder sementara** dan mengarahkan `main.DATA_DIR` / `main.OUTPUT_DIR` ke sana,
sehingga `data/` dan `output/` proyek tidak pernah disentuh.

| File | Cakupan |
|---|---|
| `tests/test_e2e.py` | (A) jalur sukses + rekonsiliasi independen: jumlah baris, kebenaran join, total omzet, kelima ringkasan dihitung ulang, hasil identik dengan `output/`; (B) data kotor dibersihkan (duplikat identik, spasi di ID); (C) 12 skenario data rusak ditolak dan `output/` lama utuh. |
| `tests/test_idempotency.py` | Rerun identik; gagal di tengah (Summary) tidak mengubah output; CSV usang dihapus; sisa staging dibersihkan. |
| `latihan/latihan2_data_quality.py` | Dua skenario modul: `customer_id` tidak terdaftar dan `quantity = 0`. |

Menjalankan: `python tests/test_e2e.py && python tests/test_idempotency.py` (skrip biasa berbasis `assert`, tanpa pytest).

---

## 12. Batasan & skalabilitas

Batasan saat ini:

- **Tidak ada lock antar-run.** Dua run bersamaan (mis. container Docker + lokal) dapat mencampur file dari run berbeda
  di `output/`. Jalankan bergantian.
- **Gagal total pada satu baris rusak.** Tidak ada mekanisme karantina/reject file.
- **`publish_outputs` menghapus semua CSV lain di `output/`.** Jangan simpan file manual di sana.
- **Semua data di memori.** Cocok untuk ribuan hingga ratusan ribu baris.

Jika data menjadi ±1 juta baris atau lebih:

| Area | Arah pengembangan |
|---|---|
| Memori | `dtype` eksplisit, `usecols`, tipe `category`, baca per chunk |
| Format | Parquet sebagai output menggantikan CSV |
| Engine | DuckDB / Polars untuk join & agregasi; Spark untuk skala klaster |
| Kualitas data | Validasi vektor yang melaporkan baris gagal + file reject, bukan berhenti di pelanggaran pertama |
| Orkestrasi | Jadwal (`cron`) di deployment, retry untuk I/O, pemrosesan inkremental per tanggal, concurrency limit 1 untuk mencegah run paralel |
