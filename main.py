import os
import shutil
import tempfile
from pathlib import Path

import pandas as pd
from prefect import flow, task, get_run_logger

# Lokasi project dan file
BASE_DIR = Path(__file__).resolve().parent
DATA_DIR = BASE_DIR / "data"
OUTPUT_DIR = BASE_DIR / "output"

KEY_COLUMNS = ["transaction_id", "customer_id", "product_id", "branch_id"]
NUMERIC_COLUMNS = [
    "quantity", "unit_price", "gross_amount", "discount_pct",
    "discount_amount", "shipping_cost", "tax_amount", "total_amount",
]


@task(name="Extract CSV Sources")
def extract_sources():
    """Membaca empat sumber CSV."""
    logger = get_run_logger()
    files = {
        "transactions": DATA_DIR / "transactions_1000.csv",
        "customers": DATA_DIR / "customers_200.csv",
        "products": DATA_DIR / "products_30.csv",
        "branches": DATA_DIR / "branches_8.csv",
    }

    # Hentikan proses dengan pesan jelas jika file sumber tidak ada
    for name, path in files.items():
        if not path.exists():
            raise FileNotFoundError(f"File {name} tidak ditemukan: {path}")

    transactions = pd.read_csv(files["transactions"])
    customers = pd.read_csv(files["customers"])
    products = pd.read_csv(files["products"])
    branches = pd.read_csv(files["branches"])

    logger.info(
        "Jumlah data: transaksi=%s, pelanggan=%s, produk=%s, cabang=%s",
        len(transactions), len(customers), len(products), len(branches),
    )
    return transactions, customers, products, branches


@task(name="Transform and Integrate")
def transform_data(transactions, customers, products, branches):
    """Membersihkan kolom dan menggabungkan tabel berdasarkan ID."""
    logger = get_run_logger()

    # Salin DataFrame agar sumber awal tidak ikut berubah
    transactions = transactions.copy()
    customers = customers.copy()
    products = products.copy()
    branches = branches.copy()
    logger.info(
        "Sebelum transformasi: transaksi=%s, pelanggan=%s, produk=%s, cabang=%s",
        len(transactions), len(customers), len(products), len(branches),
    )

    # Rapikan spasi pada kolom teks
    for df in [transactions, customers, products, branches]:
        # "string" wajib di pandas 3+: kolom teks tidak lagi bertipe object
        text_columns = df.select_dtypes(include=["object", "string"]).columns
        for column in text_columns:
            df[column] = df[column].astype("string").str.strip()

    # Hapus baris duplikat yang identik persis. ID sama dengan isi berbeda tidak dibuang diam-diam:
    # transaksi ditolak validasi (transaction_id duplikat), master ditolak merge many_to_one.
    transactions = transactions.drop_duplicates()
    customers = customers.drop_duplicates()
    products = products.drop_duplicates()
    branches = branches.drop_duplicates()

    logger.info(
        "Setelah hapus duplikat: transaksi=%s, pelanggan=%s, produk=%s, cabang=%s",
        len(transactions), len(customers), len(products), len(branches),
    )

    # Konversi kolom tanggal dan numerik
    transactions["transaction_datetime"] = pd.to_datetime(
        transactions["transaction_datetime"], format="%Y-%m-%d %H:%M:%S", errors="coerce"
    )
    for column in NUMERIC_COLUMNS:
        transactions[column] = pd.to_numeric(transactions[column], errors="coerce")

    # Integrasi transaksi dengan data pelanggan, produk, dan cabang
    integrated = transactions.merge(
        customers, on="customer_id", how="left",
        validate="many_to_one", suffixes=("", "_customer"),
    )
    integrated = integrated.merge(
        products, on="product_id", how="left",
        validate="many_to_one", suffixes=("", "_product"),
    )
    integrated = integrated.merge(
        branches, on="branch_id", how="left",
        validate="many_to_one", suffixes=("", "_branch"),
    )

    # Tambahkan kolom analisis
    integrated["transaction_month"] = (
        integrated["transaction_datetime"].dt.to_period("M").astype("string")
    )

    logger.info(
        "Integrasi selesai. Jumlah baris hasil: %s, jumlah kolom: %s",
        len(integrated), len(integrated.columns),
    )
    return integrated


@task(name="Validate Integrated Dataset")
def validate_data(df):
    """Memeriksa kelengkapan dan konsistensi hasil integrasi."""
    logger = get_run_logger()

    required_columns = [
        *KEY_COLUMNS, "transaction_datetime",
        "customer_name", "product_name", "branch_name", *NUMERIC_COLUMNS,
    ]
    missing_columns = [c for c in required_columns if c not in df.columns]
    if missing_columns:
        raise ValueError(f"Kolom wajib tidak ditemukan: {missing_columns}")

    if df["transaction_id"].duplicated().any():
        raise ValueError("Ditemukan transaction_id duplikat.")

    # ID kosong harus ditolak lebih dulu: pandas mencocokkan NaN dengan NaN saat merge
    if df[KEY_COLUMNS].isna().any().any():
        raise ValueError("Ada ID transaksi, pelanggan, produk, atau cabang yang kosong.")

    if df["transaction_datetime"].isna().any():
        raise ValueError("Ada transaction_datetime yang kosong atau formatnya tidak valid.")

    if df[["customer_name", "product_name", "branch_name"]].isna().any().any():
        raise ValueError(
            "Ada transaksi yang tidak menemukan pasangan pelanggan, produk, atau cabang."
        )

    if df[NUMERIC_COLUMNS].isna().any().any():
        raise ValueError("Ada nilai numerik kosong atau tidak valid.")

    if (df["quantity"] <= 0).any():
        raise ValueError("Quantity harus lebih besar dari nol.")

    if (df["unit_price"] < 0).any() or (df["total_amount"] < 0).any():
        raise ValueError("Nilai harga dan total tidak boleh negatif.")

    # Toleransi Rp1 untuk pembulatan
    expected_total = (df["gross_amount"] - df["discount_amount"]
                      + df["shipping_cost"] + df["tax_amount"])
    if ((expected_total - df["total_amount"]).abs() > 1).any():
        raise ValueError(
            "total_amount tidak sama dengan gross - diskon + ongkir + pajak."
        )

    logger.info("Validasi berhasil: %s baris lolos pemeriksaan.", len(df))
    return True


@task(name="Load Integrated CSV")
def load_integrated_data(df, target_dir):
    """Menyimpan dataset hasil integrasi ke folder staging."""
    logger = get_run_logger()
    output_file = target_dir / "integrated_retail_sales.csv"
    df.to_csv(output_file, index=False, encoding="utf-8-sig")
    logger.info("File hasil integrasi ditulis ke staging: %s", output_file)
    return output_file


def save_summary(df, group_column, path, sort_by="sales_total", **extra_aggs):
    """Agregasi jumlah transaksi & omzet per kelompok, lalu simpan ke path."""
    summary = (
        df.groupby(group_column, dropna=False)
        .agg(
            transaction_count=("transaction_id", "count"),
            **extra_aggs,
            sales_total=("total_amount", "sum"),
        )
        .reset_index()
        .sort_values(sort_by, ascending=sort_by == group_column)
    )
    summary.to_csv(path, index=False, encoding="utf-8-sig")
    return summary


@task(name="Create Sales Summaries")
def create_summaries(df, target_dir):
    """Membuat ringkasan penjualan per kota, kategori, channel, bulan, dan metode bayar."""
    logger = get_run_logger()

    # Kota cabang (city_branch, hasil suffix merge), bukan kota pelanggan ("city"),
    # karena ringkasan penjualan dihitung per lokasi toko.
    by_city = save_summary(
        df.rename(columns={"city": "customer_city", "city_branch": "city"}),
        "city", target_dir / "summary_by_city.csv",
    )
    save_summary(df, "category", target_dir / "summary_by_category.csv",
                 quantity_sold=("quantity", "sum"))
    save_summary(df, "sales_channel", target_dir / "summary_by_channel.csv")

    # Latihan 3: ringkasan per bulan dan per metode pembayaran
    save_summary(df, "transaction_month", target_dir / "summary_by_month.csv",
                 sort_by="transaction_month")
    save_summary(df, "payment_method", target_dir / "summary_by_payment_method.csv")

    logger.info("Lima file ringkasan ditulis ke staging.")
    print("\nRingkasan penjualan per kota:")
    print(by_city.to_string(index=False))
    return True


@task(name="Publish Outputs")
def publish_outputs(staging_dir):
    """Memindahkan semua file dari staging ke output/ setelah seluruhnya berhasil dibuat."""
    logger = get_run_logger()
    new_files = sorted(staging_dir.glob("*.csv"))
    for path in new_files:
        # os.replace atomik di filesystem yang sama: file lama tergantikan utuh, tidak pernah terpotong
        os.replace(path, OUTPUT_DIR / path.name)
    # Hapus CSV lama yang tidak lagi dihasilkan pipeline agar output/ = hasil run ini saja
    published = {p.name for p in new_files}
    for stale in OUTPUT_DIR.glob("*.csv"):
        if stale.name not in published:
            stale.unlink()
            logger.info("CSV lama dihapus: %s", stale.name)
    logger.info("%s file dipublikasikan ke %s", len(new_files), OUTPUT_DIR)


@flow(name="Indonesian Retail CSV Integration")
def retail_etl_flow():
    """Orkestrasi seluruh proses ETL."""
    logger = get_run_logger()
    logger.info("=== Memulai pipeline ETL retail ===")

    # EXTRACT
    transactions, customers, products, branches = extract_sources()

    # TRANSFORM & INTEGRATE
    integrated = transform_data(transactions, customers, products, branches)

    # VALIDATE
    validate_data(integrated)

    # LOAD + SUMMARY ke folder staging; output/ baru diganti jika semuanya berhasil.
    # Jika ada task gagal, staging dibuang dan output/ dari run sebelumnya tetap utuh.
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    # Sisa staging dari run yang mati paksa (SIGKILL/listrik padam) tidak dibersihkan otomatis
    for leftover in OUTPUT_DIR.glob(".staging-*"):
        shutil.rmtree(leftover, ignore_errors=True)
    with tempfile.TemporaryDirectory(dir=OUTPUT_DIR, prefix=".staging-") as staging:
        staging_dir = Path(staging)
        load_integrated_data(integrated, staging_dir)
        create_summaries(integrated, staging_dir)
        publish_outputs(staging_dir)

    logger.info("=== Pipeline ETL selesai ===")
    return str(OUTPUT_DIR / "integrated_retail_sales.csv")


if __name__ == "__main__":
    retail_etl_flow()
