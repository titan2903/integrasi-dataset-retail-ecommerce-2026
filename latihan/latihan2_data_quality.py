"""Latihan 2 - Data quality.

Dataset asli di data/ TIDAK diubah: setiap skenario memakai salinan di folder
sementara, lalu pipeline dijalankan terhadap salinan itu.
"""
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402

ORIGINAL_DATA_DIR = main.DATA_DIR


def run_scenario(title, mutate):
    print(f"\n=== Skenario: {title} ===")
    with tempfile.TemporaryDirectory() as tmp:
        data_copy = Path(tmp) / "data"
        shutil.copytree(ORIGINAL_DATA_DIR, data_copy)  # salinan dataset
        trx_file = data_copy / "transactions_1000.csv"
        trx = pd.read_csv(trx_file)
        bad = trx.iloc[[0]].copy()
        bad["transaction_id"] = "TRX-LATIHAN2"
        mutate(bad)
        pd.concat([trx, bad]).to_csv(trx_file, index=False)

        # Arahkan pipeline ke salinan; output juga ke folder sementara
        main.DATA_DIR, main.OUTPUT_DIR = data_copy, Path(tmp) / "output"
        try:
            main.retail_etl_flow()
            print("HASIL: pipeline lolos (tidak diharapkan)")
        except ValueError as exc:
            print(f"HASIL: pipeline gagal pada task validasi -> {exc}")
        return main.OUTPUT_DIR.exists()


def unregistered_customer(row):
    row["customer_id"] = "CUST-9999"


def zero_quantity(row):
    row["quantity"] = 0


for title, mutate in [
    ("customer_id tidak terdaftar", unregistered_customer),
    ("quantity bernilai nol", zero_quantity),
]:
    loaded = run_scenario(title, mutate)
    # Validasi berjalan sebelum load, jadi file hasil tidak boleh terbentuk
    assert not loaded, "Load tidak boleh berjalan jika validasi gagal"
