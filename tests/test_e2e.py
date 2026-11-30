"""Uji end-to-end pipeline. Jalankan: python tests/test_e2e.py

Setiap skenario memakai salinan data/ di folder sementara; data/ dan output/ proyek tidak diubah.
A. Jalur sukses: flow & keenam task Completed, lalu hasil dicek ulang secara independen
   dari CSV mentah (jumlah baris, hasil join, total omzet, ringkasan) dan dibandingkan dengan output/ proyek.
B. Data kotor yang harus DIBERSIHKAN (flow tetap sukses): baris duplikat, spasi di ID.
C. Data rusak yang harus DITOLAK (flow Failed, output/ tidak tersentuh).
"""
import filecmp
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
import main  # noqa: E402

SOURCE_DATA, PROJECT_OUTPUT = main.DATA_DIR, main.OUTPUT_DIR
EXPECTED_TASKS = {
    "Extract CSV Sources", "Transform and Integrate", "Validate Integrated Dataset",
    "Load Integrated CSV", "Create Sales Summaries", "Publish Outputs",
}
SUMMARIES = {
    "summary_by_city.csv": "city",
    "summary_by_category.csv": "category",
    "summary_by_channel.csv": "sales_channel",
    "summary_by_month.csv": "transaction_month",
    "summary_by_payment_method.csv": "payment_method",
}
failures = []


def check(cond, msg):
    print(("  OK   " if cond else "  GAGAL ") + msg)
    if not cond:
        failures.append(msg)


def run_pipeline(tmp, mutate=None, prepare_output=False):
    """Salin data, terapkan mutasi, jalankan flow. Return (state, output_dir)."""
    data = Path(tmp) / "data"
    shutil.copytree(SOURCE_DATA, data)
    if mutate:
        mutate(data)
    main.DATA_DIR, main.OUTPUT_DIR = data, Path(tmp) / "output"
    if prepare_output:  # output/ berisi hasil run sukses sebelumnya
        shutil.copytree(PROJECT_OUTPUT, main.OUTPUT_DIR)
    return main.retail_etl_flow(return_state=True), main.OUTPUT_DIR


def edit_transactions(data, fn, name="transactions_1000.csv"):
    path = data / name
    df = pd.read_csv(path, dtype=str)
    fn(df).to_csv(path, index=False)


# ---------------------------------------------------------------- A. jalur sukses
print("A. Jalur sukses + rekonsiliasi independen")
with tempfile.TemporaryDirectory() as tmp:
    state, out = run_pipeline(tmp)
    check(state.is_completed(), f"flow Completed (state={state.type.value})")
    check(state.result() == str(out / "integrated_retail_sales.csv"), "flow mengembalikan path file integrasi")

    produced = sorted(p.name for p in out.iterdir())
    check(produced == sorted(["integrated_retail_sales.csv", *SUMMARIES]),
          f"output berisi tepat 6 CSV, tanpa sisa staging: {produced}")

    raw = {n: pd.read_csv(SOURCE_DATA / f) for n, f in [
        ("trx", "transactions_1000.csv"), ("cust", "customers_200.csv"),
        ("prod", "products_30.csv"), ("br", "branches_8.csv")]}
    df = pd.read_csv(out / "integrated_retail_sales.csv")
    trx = raw["trx"].drop_duplicates("transaction_id")

    check(len(df) == len(trx) == 1000, f"jumlah baris = transaksi unik ({len(df)})")
    check(df["transaction_id"].is_unique, "transaction_id unik")
    check(set(df["transaction_id"]) == set(trx["transaction_id"]), "tidak ada transaksi hilang/bertambah")
    check(len(df.columns) == 37, f"37 kolom ({len(df.columns)})")
    check(not df[["customer_name", "product_name", "branch_name"]].isna().any().any(),
          "setiap transaksi punya pasangan pelanggan, produk, cabang")

    # Hasil join dicocokkan baris per baris dengan tabel master
    lookups = [
        ("customer_id", raw["cust"], "customer_name", "customer_name"),
        ("customer_id", raw["cust"], "city", "city"),
        ("product_id", raw["prod"], "product_name", "product_name"),
        ("product_id", raw["prod"], "category", "category"),
        ("branch_id", raw["br"], "branch_name", "branch_name"),
        ("branch_id", raw["br"], "city", "city_branch"),
    ]
    for key, master, src_col, out_col in lookups:
        expected = df[key].map(master.set_index(key)[src_col])
        check(expected.equals(df[out_col]), f"join benar: {out_col} sesuai {key}")

    total = trx["total_amount"].sum()
    check(abs(df["total_amount"].sum() - total) < 0.01, f"total omzet tetap Rp{total:,.0f}")
    month = pd.to_datetime(df["transaction_datetime"]).dt.strftime("%Y-%m")
    check(month.equals(df["transaction_month"]), "transaction_month sesuai transaction_datetime")

    for name, key in SUMMARIES.items():
        s = pd.read_csv(out / name)
        group_col = "city_branch" if key == "city" else key
        expected = df.groupby(group_col)["total_amount"].sum()
        ok = (s["transaction_count"].sum() == len(df)
              and abs(s["sales_total"].sum() - total) < 0.01
              and set(s[key]) == set(expected.index)
              and (s.set_index(key)["sales_total"] - expected).abs().max() < 0.01)
        order = s[key] if key == "transaction_month" else -s["sales_total"]
        check(ok and order.is_monotonic_increasing, f"{name}: jumlah, omzet per grup, dan urutan benar")
    cat = pd.read_csv(out / "summary_by_category.csv")
    check(cat["quantity_sold"].sum() == trx["quantity"].sum(), "summary_by_category: quantity_sold = total quantity")

    same = all(filecmp.cmp(out / n, PROJECT_OUTPUT / n, shallow=False) for n in produced)
    check(same, "hasil identik byte-per-byte dengan output/ proyek")

# ------------------------------------------- B. data kotor yang harus dibersihkan
print("B. Data kotor dibersihkan, flow tetap sukses")
with tempfile.TemporaryDirectory() as tmp:
    state, out = run_pipeline(tmp, lambda d: edit_transactions(
        d, lambda t: pd.concat([t, t.iloc[:5]])))  # 5 transaksi terduplikasi
    df = pd.read_csv(out / "integrated_retail_sales.csv") if state.is_completed() else None
    check(df is not None and len(df) == 1000, "5 baris duplikat di sumber dibuang -> tetap 1000 baris")

with tempfile.TemporaryDirectory() as tmp:
    def pad_ids(t):
        t.loc[:9, "customer_id"] = "  " + t.loc[:9, "customer_id"] + " "
        return t
    state, out = run_pipeline(tmp, lambda d: edit_transactions(d, pad_ids))
    ok = state.is_completed() and filecmp.cmp(
        out / "integrated_retail_sales.csv", PROJECT_OUTPUT / "integrated_retail_sales.csv", shallow=False)
    check(ok, "spasi di customer_id di-trim -> join tetap berhasil, hasil sama dengan data bersih")

# ------------------------------------------------- C. data rusak yang harus ditolak
print("C. Data rusak ditolak, output/ lama tidak tersentuh")


def set_first(column, value):
    def fn(t):
        t.loc[0, column] = value
        return t
    return lambda d: edit_transactions(d, fn)


cases = [
    ("file sumber hilang", lambda d: (d / "branches_8.csv").unlink(), "tidak ditemukan"),
    ("product_id tidak terdaftar", set_first("product_id", "PRD-999"), "tidak menemukan pasangan"),
    ("branch_id tidak terdaftar", set_first("branch_id", "BR-99"), "tidak menemukan pasangan"),
    ("quantity bukan angka", set_first("quantity", "dua"), "numerik kosong"),
    ("total_amount kosong", set_first("total_amount", ""), "numerik kosong"),
    ("quantity negatif", set_first("quantity", "-1"), "lebih besar dari nol"),
    ("total_amount negatif", set_first("total_amount", "-5000"), "tidak boleh negatif"),
    ("tanggal tidak valid", set_first("transaction_datetime", "2026-13-45 10:00:00"), "transaction_datetime"),
    ("discount_pct bukan angka", set_first("discount_pct", "abc"), "numerik kosong"),
    ("total_amount tidak sesuai rumus", set_first("total_amount", "999999999"), "gross - diskon"),
    ("transaction_id ganda, isi berbeda",
     lambda d: edit_transactions(d, lambda t: pd.concat([t, t.iloc[[0]].assign(campaign="ISI-BERBEDA")])),
     "transaction_id duplikat"),
    ("customer_id kosong (master juga punya ID kosong)",
     lambda d: (edit_transactions(d, lambda t: t.assign(customer_id=t["customer_id"].where(t.index != 0))),
                edit_transactions(d, lambda c: pd.concat([c, c.iloc[[0]].assign(customer_id=None)]),
                                  "customers_200.csv")),
     "kosong"),
]
for title, mutate, expected_msg in cases:
    with tempfile.TemporaryDirectory() as tmp:
        state, out = run_pipeline(tmp, mutate, prepare_output=True)
        untouched = all(filecmp.cmp(out / n, PROJECT_OUTPUT / n, shallow=False)
                        for n in ["integrated_retail_sales.csv", *SUMMARIES])
        no_staging = not any(p.name.startswith(".staging-") for p in out.iterdir())
        msg_ok = expected_msg in (state.message or "")
        check(state.is_failed() and msg_ok and untouched and no_staging,
              f"{title}: Failed ('{expected_msg}'), output lama utuh")

main.DATA_DIR, main.OUTPUT_DIR = SOURCE_DATA, PROJECT_OUTPUT
print(f"\n{'SEMUA LULUS' if not failures else f'{len(failures)} GAGAL'}")
sys.exit(1 if failures else 0)
