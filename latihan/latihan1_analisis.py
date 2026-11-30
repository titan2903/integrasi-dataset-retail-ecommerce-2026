"""Latihan 1 - Analisis hasil integrasi. Jalankan main.py terlebih dahulu."""
from pathlib import Path

import pandas as pd

df = pd.read_csv(Path(__file__).resolve().parent.parent / "output" / "integrated_retail_sales.csv")

print(f"1. Total omzet seluruh transaksi: Rp{df['total_amount'].sum():,.0f}")

print("\n2. Lima produk dengan omzet terbesar:")
print(df.groupby("product_name")["total_amount"].sum().nlargest(5).to_string())

# Kota cabang ada di kolom city_branch (kolom "city" adalah kota pelanggan)
top_city = df["city_branch"].value_counts()
print(f"\n3. Kota cabang dengan transaksi terbanyak: {top_city.index[0]} ({top_city.iloc[0]} transaksi)")

print("\n4. Omzet per sales_channel:")
print(df.groupby("sales_channel")["total_amount"].sum().sort_values(ascending=False).to_string())

print("\n5. Jumlah transaksi per order_status:")
print(df["order_status"].value_counts().to_string())
