# Integrasi Dataset Retail & E-Commerce Indonesia 2026

Pipeline ETL yang mengintegrasikan empat CSV retail (transaksi, pelanggan, produk, cabang) menggunakan **Python**, **Pandas**, **Prefect**, dan **Visual Studio Code**.

Arsitektur, sequence diagram, model data, dan keputusan desain: lihat [ARCHITECTURE.md](ARCHITECTURE.md).

## Struktur Folder

```
.
├── data/                         # dataset sumber (CSV)
│   ├── transactions_1000.csv
│   ├── customers_200.csv
│   ├── products_30.csv
│   └── branches_8.csv
├── output/                       # hasil ETL
│   ├── integrated_retail_sales.csv
│   ├── summary_by_city.csv
│   ├── summary_by_category.csv
│   ├── summary_by_channel.csv
│   ├── summary_by_month.csv          # Latihan 3
│   └── summary_by_payment_method.csv # Latihan 3
├── latihan/
│   ├── latihan1_analisis.py      # Latihan 1: analisis hasil integrasi
│   └── latihan2_data_quality.py  # Latihan 2: uji validasi (data asli tidak diubah)
├── laporan/
│   ├── laporan_praktikum.tex     # sumber laporan (LaTeX)
│   ├── laporan_praktikum.pdf     # laporan yang dikumpulkan
│   └── img/                      # screenshot Prefect UI
├── tests/
│   ├── test_e2e.py               # uji end-to-end: rekonsiliasi hasil, data kotor, data rusak
│   └── test_idempotency.py       # uji rerun identik, gagal di tengah, CSV usang
├── ARCHITECTURE.md               # dokumentasi teknis: arsitektur, sequence diagram, desain sistem
├── main.py                       # task & flow Prefect (extract, transform, validate, load, summary)
├── docker-compose.yml            # opsional: Prefect server + pipeline di Docker
└── requirements.txt
```

## Menjalankan Lokal

```bash
python -m venv .venv
source .venv/bin/activate        # Windows: .venv\Scripts\activate
pip install -r requirements.txt
python main.py
```

Di VS Code, pilih interpreter `.venv` (Ctrl+Shift+P → *Python: Select Interpreter*).

### Melihat Flow Run di Prefect UI

Terminal 1:

```bash
prefect server start
```

Terminal 2:

```bash
prefect config set PREFECT_API_URL=http://127.0.0.1:4200/api
python main.py
```

Buka http://127.0.0.1:4200 → menu **Runs**.

## Latihan

```bash
python latihan/latihan1_analisis.py      # jalankan setelah main.py
python latihan/latihan2_data_quality.py  # dua skenario gagal di task validasi
python tests/test_e2e.py                 # uji end-to-end (memakai salinan data)
python tests/test_idempotency.py         # uji idempotency (memakai salinan data)
```

## Laporan

Laporan satu-satunya: `laporan/laporan_praktikum.pdf`, dikompilasi dari `laporan/laporan_praktikum.tex`.
Nama/NIM ada di halaman sampul `.tex`. Angka di dalamnya ditulis manual dari `output/`, jadi perbarui jika hasil pipeline berubah.

```bash
cd laporan
latexmk -pdf laporan_praktikum.tex   # atau pdflatex 2x; hasil: laporan/laporan_praktikum.pdf
latexmk -c                           # hapus file sementara
```

Bisa juga diunggah ke Overleaf bersama folder `img/` dan `main.py` (sesuaikan path `\lstinputlisting`).

## Docker Compose (opsional)

```bash
docker compose up -d --build
docker compose exec pipeline prefect deployment run 'Indonesian Retail CSV Integration/retail-etl'
```

Prefect UI: http://localhost:4200. Hentikan dengan `docker compose down` (`down -v` menghapus riwayat run).
