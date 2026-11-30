"""Uji idempotency pipeline. Jalankan: python tests/test_idempotency.py

1. Run berulang dengan input sama -> output identik (byte per byte).
2. Run gagal di tengah (task ringkasan error) -> output/ run sebelumnya tetap utuh, tanpa sisa staging.
3. CSV lama yang tidak lagi dihasilkan pipeline dihapus saat publish.
4. Sisa folder staging dari run yang mati paksa dibersihkan oleh run berikutnya.
"""
import hashlib
import shutil
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import main  # noqa: E402


def snapshot(folder):
    return {p.name: hashlib.md5(p.read_bytes()).hexdigest() for p in sorted(folder.iterdir())}


with tempfile.TemporaryDirectory() as tmp:
    data_copy = Path(tmp) / "data"
    shutil.copytree(main.DATA_DIR, data_copy)
    main.DATA_DIR, main.OUTPUT_DIR = data_copy, Path(tmp) / "output"

    # 1. Rerun menghasilkan output identik
    main.retail_etl_flow()
    first = snapshot(main.OUTPUT_DIR)
    main.retail_etl_flow()
    assert snapshot(main.OUTPUT_DIR) == first, "Output berbeda pada run kedua"
    assert len(first) == 6, first
    print("OK 1: dua run berturut-turut menghasilkan 6 file identik")

    # 2. Data berubah lalu run gagal di tengah -> output lama tidak tersentuh
    trx = data_copy / "transactions_1000.csv"
    trx.write_text(trx.read_text(encoding="utf-8").replace(",Completed,", ",Shipped,", 1), encoding="utf-8")
    original_save_summary = main.save_summary

    def failing_save_summary(df, group_column, path, **kwargs):
        if group_column == "payment_method":  # ringkasan terakhir: 4 file sudah tertulis di staging
            raise RuntimeError("simulasi gagal di tengah")
        return original_save_summary(df, group_column, path, **kwargs)

    main.save_summary = failing_save_summary
    try:
        main.retail_etl_flow()
        raise AssertionError("Flow seharusnya gagal")
    except RuntimeError:
        pass
    finally:
        main.save_summary = original_save_summary
    assert snapshot(main.OUTPUT_DIR) == first, "Output lama berubah padahal run gagal"
    print("OK 2: run gagal tidak mengubah output/ dan tidak meninggalkan folder staging")

    # 3. File CSV usang dihapus; run sukses berikutnya memuat perubahan data
    (main.OUTPUT_DIR / "summary_lama.csv").write_text("x\n", encoding="utf-8")
    main.retail_etl_flow()
    after = snapshot(main.OUTPUT_DIR)
    assert "summary_lama.csv" not in after, after
    assert after.keys() == first.keys() and after != first
    print("OK 3: CSV usang dihapus, run sukses menerbitkan data terbaru")

    # 4. Proses mati paksa meninggalkan staging; run berikutnya membersihkannya
    orphan = main.OUTPUT_DIR / ".staging-sisa-crash"
    orphan.mkdir()
    (orphan / "integrated_retail_sales.csv").write_text("setengah jadi\n", encoding="utf-8")
    main.retail_etl_flow()
    assert not orphan.exists(), "Sisa staging tidak dibersihkan"
    assert snapshot(main.OUTPUT_DIR) == after
    print("OK 4: sisa staging dari run yang crash dibersihkan, output tetap benar")
