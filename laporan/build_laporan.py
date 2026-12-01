"""Membangun laporan_praktikum.pdf dari hasil di output/.

Jalankan setelah main.py:  python laporan/build_laporan.py
Ubah NAMA dan NIM di bawah sebelum dikumpulkan.
"""
import shutil
import subprocess
import sys
from pathlib import Path

import pandas as pd

NAMA = "Titanio Yudista"
NIM = "24120500031"

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
OUT = ROOT / "output"
sys.path.insert(0, str(ROOT))


def table(csv_name, money=("sales_total",)):
    df = pd.read_csv(OUT / csv_name)
    for col in money:
        df[col] = df[col].map(lambda v: f"Rp{v:,.0f}".replace(",", "."))
    return df.to_html(index=False, border=0, classes="t")


def rp(v):
    return f"Rp{v:,.0f}".replace(",", ".")


df = pd.read_csv(OUT / "integrated_retail_sales.csv")
top_products = df.groupby("product_name")["total_amount"].sum().nlargest(5).reset_index()
top_products["total_amount"] = top_products["total_amount"].map(rp)
by_channel = df.groupby("sales_channel")["total_amount"].sum().sort_values(ascending=False).reset_index()
by_channel["total_amount"] = by_channel["total_amount"].map(rp)
by_status = df["order_status"].value_counts().rename_axis("order_status").reset_index(name="jumlah_transaksi")
branch_city_tx = df["city_branch"].value_counts()
customer_city = df.groupby("city")["total_amount"].sum().nlargest(3)
main_py = (ROOT / "main.py").read_text(encoding="utf-8")
html_escape = lambda s: s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")

html = f"""<!doctype html>
<html lang="id"><head><meta charset="utf-8"><title>Laporan Praktikum Prefect ETL</title>
<style>
@page {{ size: A4; margin: 18mm 16mm; }}
body {{ font-family: "Liberation Sans", Arial, sans-serif; font-size: 10.5pt; line-height: 1.45; color: #111; }}
h1 {{ font-size: 17pt; text-align: center; margin: 0 0 4px; }}
h2 {{ font-size: 13pt; border-bottom: 1.5px solid #1f4e79; color: #1f4e79; padding-bottom: 2px; margin-top: 22px; }}
h3 {{ font-size: 11pt; margin: 14px 0 6px; }}
.sub {{ text-align: center; margin: 0 0 14px; }}
.id td {{ padding: 2px 10px 2px 0; }}
table.t {{ border-collapse: collapse; margin: 6px 0 10px; font-size: 9.5pt; }}
table.t th, table.t td {{ border: 1px solid #999; padding: 3px 8px; text-align: left; }}
table.t th {{ background: #dfe8f3; }}
pre {{ background: #f4f4f4; border: 1px solid #ccc; padding: 8px; font-size: 7.8pt; white-space: pre-wrap; }}
code {{ font-family: "Liberation Mono", monospace; font-size: 9pt; }}
img {{ width: 100%; border: 1px solid #999; margin: 4px 0 2px; }}
.cap {{ font-size: 9pt; text-align: center; color: #444; margin-bottom: 10px; }}
.note {{ background: #fff6dd; border-left: 4px solid #e0a800; padding: 6px 10px; }}
.pb {{ page-break-before: always; }}
ol li, ul li {{ margin-bottom: 4px; }}
</style></head><body>

<h1>LAPORAN PRAKTIKUM<br>ENTERPRISE DATA INTEGRATION</h1>
<p class="sub">Integrasi Dataset Retail &amp; E-Commerce Indonesia 2026<br>
Menggunakan Python, Pandas, Prefect, dan Visual Studio Code</p>
<table class="id">
<tr><td>Nama</td><td>: {NAMA}</td></tr>
<tr><td>NIM</td><td>: {NIM}</td></tr>
</table>

<h2>1. Tujuan</h2>
<p>Membangun pipeline ETL (Extract, Transform, Load) yang mengintegrasikan empat file CSV dataset retail
sintetis (transaksi, pelanggan, produk, cabang) memakai Pandas untuk pengolahan data dan Prefect untuk
orkestrasi, pemantauan status, dan log.</p>

<h2>2. Lingkungan</h2>
<ul>
<li>Python {sys.version.split()[0]} di virtual environment <code>.venv</code> (interpreter dipilih di VS Code).</li>
<li>pandas {pd.__version__}, prefect {__import__("prefect").__version__} (dikunci di <code>requirements.txt</code>).</li>
<li>Prefect Server lokal (<code>prefect server start</code>) di <code>http://127.0.0.1:4200</code> untuk melihat Flow Runs.</li>
</ul>

<h2>3. Dataset dan Relasi</h2>
<table class="t">
<tr><th>File</th><th>Baris</th><th>Peran</th></tr>
<tr><td>transactions_1000.csv</td><td>1.000</td><td>Fakta transaksi (tabel utama)</td></tr>
<tr><td>customers_200.csv</td><td>200</td><td>Dimensi pelanggan</td></tr>
<tr><td>products_30.csv</td><td>30</td><td>Dimensi produk</td></tr>
<tr><td>branches_8.csv</td><td>8</td><td>Dimensi cabang toko</td></tr>
</table>
<p>Relasi: <code>transactions.customer_id → customers.customer_id</code>,
<code>transactions.product_id → products.product_id</code>,
<code>transactions.branch_id → branches.branch_id</code>. Ketiganya relasi many-to-one
(banyak transaksi merujuk satu pelanggan/produk/cabang).</p>

<h2>4. Alur Pipeline</h2>
<table class="t">
<tr><th>Tahap</th><th>Task / Flow</th><th>Isi</th></tr>
<tr><td>Extract</td><td>Extract CSV Sources</td><td>Cek keberadaan file, baca 4 CSV, log jumlah baris.</td></tr>
<tr><td>Transform &amp; Integrate</td><td>Transform and Integrate</td><td>Trim teks, hapus baris duplikat identik, konversi tanggal &amp; numerik,
3× left merge dengan <code>validate="many_to_one"</code>, kolom <code>transaction_month</code>. Log jumlah baris sebelum/sesudah.</td></tr>
<tr><td>Validate</td><td>Validate Integrated Dataset</td><td>Kolom wajib, keunikan transaction_id (ID sama isi beda ditolak), ID kunci &amp; tanggal tidak kosong, pasangan FK, semua kolom numerik terisi, quantity &gt; 0, harga/total tidak negatif, total_amount = gross &minus; diskon + ongkir + pajak (toleransi Rp1).</td></tr>
<tr><td>Load</td><td>Load Integrated CSV</td><td>Tulis <code>integrated_retail_sales.csv</code> ke folder staging <code>output/.staging-*</code>.</td></tr>
<tr><td>Summary</td><td>Create Sales Summaries</td><td>Ringkasan per kota, kategori, channel, bulan, metode pembayaran (ke staging).</td></tr>
<tr><td>Publish</td><td>Publish Outputs</td><td>Pindahkan file staging ke <code>output/</code> dengan <code>os.replace</code> (atomik), hapus CSV usang.</td></tr>
<tr><td>Orkestrasi</td><td>@flow Indonesian Retail CSV Integration</td><td>Menjalankan task berurutan; status &amp; log tercatat di Prefect.</td></tr>
</table>

<h3>Idempotency</h3>
<p>Pipeline idempoten: dijalankan berapa kali pun dengan input yang sama, isi <code>output/</code> identik byte per byte
dan tidak ada baris yang bertambah dobel. Mekanismenya: (1) setiap run menghitung ulang seluruh data dari 4 CSV sumber,
bukan menambah hasil run sebelumnya; (2) file ditimpa, bukan di-append; (3) hanya baris duplikat identik yang dibuang, dan
<code>validate="many_to_one"</code> mencegah merge menggandakan baris; (4) tidak ada nilai yang berubah tiap run
(waktu sekarang, angka acak, UUID).</p>
<p>Agar run yang gagal di tengah tidak meninggalkan output setengah jadi, Load dan Summary menulis ke folder staging
sementara di dalam <code>output/</code>. Hanya jika keduanya sukses, task Publish memindahkan file dengan
<code>os.replace</code>, yang atomik karena berada di filesystem yang sama: file di <code>output/</code> selalu versi lama
yang utuh atau versi baru yang utuh. Jika gagal, folder staging dihapus dan <code>output/</code> tidak tersentuh.
Publish juga menghapus CSV usang yang tidak lagi dihasilkan pipeline. Jika proses mati paksa (SIGKILL) sebelum
staging sempat dihapus, run berikutnya membersihkan sisa folder <code>.staging-*</code> di awal. Perilaku ini diuji oleh
<code>tests/test_idempotency.py</code>: dua run menghasilkan 6 file identik; run yang dipaksa gagal di task Summary
tidak mengubah <code>output/</code>; CSV usang terhapus; sisa staging dari run yang crash dibersihkan. Batasan: tidak ada kunci untuk mencegah dua run berjalan
bersamaan (mis. container Docker dan <code>python main.py</code> lokal sekaligus); untuk praktikum ini cukup dijalankan bergantian.</p>

<h2>5. Hasil</h2>
<p>Flow berstatus <b>Completed</b>, keenam task Completed. File <code>integrated_retail_sales.csv</code> berisi
<b>{len(df):,} baris</b> (sama dengan jumlah transaksi unik) dan <b>{len(df.columns)} kolom</b>
(17 kolom transaksi + atribut pelanggan, produk, cabang + <code>transaction_month</code>).
Kolom bernama sama diberi suffix saat merge: <code>unit_price_product</code>, <code>city_branch</code>, <code>province_branch</code>.</p>

<h3>5.1 Ringkasan per kota (summary_by_city.csv)</h3>
{table("summary_by_city.csv")}
<p class="note"><b>Catatan:</b> kode contoh di modul mengelompokkan kolom <code>city</code>, yang setelah merge berisi
<i>kota pelanggan</i> (hasilnya 12 kota; teratas {customer_city.index[0]} {rp(customer_city.iloc[0])}). Pada laporan ini
ringkasan kota memakai <i>kota cabang</i> (<code>city_branch</code>, 8 kota) karena penjualan dicatat di lokasi toko.
Kolom <code>city</code> dipakai agar nama kolom keluaran tetap sesuai modul.</p>

<h3>5.2 Ringkasan per kategori (summary_by_category.csv)</h3>
{table("summary_by_category.csv")}

<h3>5.3 Ringkasan per channel (summary_by_channel.csv)</h3>
{table("summary_by_channel.csv")}

<h3 class="pb">5.4 Pemantauan di Prefect UI</h3>
<img src="img/ui_runs.png"><div class="cap">Gambar 1. Menu Runs: flow run Indonesian Retail CSV Integration berstatus Completed, 6 task runs (run terbaru di atas).</div>
<img src="img/ui_flowrun.png"><div class="cap">Gambar 2. Detail flow run: grafik eksekusi keenam task (termasuk Publish Outputs) dan log.</div>

<h2 class="pb">6. Latihan 1 — Analisis Hasil Integrasi</h2>
<p>Script: <code>latihan/latihan1_analisis.py</code> (membaca output/integrated_retail_sales.csv).</p>
<ol>
<li>Total omzet seluruh transaksi: <b>{rp(df["total_amount"].sum())}</b>.</li>
<li>Lima produk dengan omzet terbesar:{top_products.to_html(index=False, border=0, classes="t")}</li>
<li>Kota cabang dengan transaksi terbanyak: <b>{branch_city_tx.index[0]}</b> ({branch_city_tx.iloc[0]} transaksi).
Omzet terbesar tetap Jakarta, karena rata-rata nilai transaksinya lebih tinggi.</li>
<li>Omzet per sales_channel:{by_channel.to_html(index=False, border=0, classes="t")}
Website memberi omzet terbesar meski jumlah transaksinya hanya sedikit di atas channel lain.</li>
<li>Jumlah transaksi per order_status:{by_status.to_html(index=False, border=0, classes="t")}</li>
</ol>
<p>Catatan: omzet dihitung dari seluruh transaksi sesuai modul, termasuk status Cancelled/Returned.
Untuk omzet riil, transaksi tersebut sebaiknya dikecualikan.</p>

<h2>7. Latihan 2 — Data Quality</h2>
<p>Script: <code>latihan/latihan2_data_quality.py</code>. Dataset asli tidak diubah: setiap skenario menyalin
folder <code>data/</code> ke folder sementara, menambahkan satu baris bermasalah, lalu menjalankan flow terhadap salinan itu.</p>
<table class="t">
<tr><th>Skenario</th><th>Task gagal</th><th>Pesan validasi</th></tr>
<tr><td>customer_id tidak terdaftar (CUST-9999)</td><td>Validate Integrated Dataset</td><td>Ada transaksi yang tidak menemukan pasangan pelanggan, produk, atau cabang.</td></tr>
<tr><td>quantity = 0</td><td>Validate Integrated Dataset</td><td>Quantity harus lebih besar dari nol.</td></tr>
</table>
<p><b>Analisis.</b> Pada skenario pertama, left join tetap mempertahankan transaksi, tetapi kolom
<code>customer_name</code> bernilai kosong (NaN); pemeriksaan pasangan foreign key mendeteksinya. Pada skenario kedua,
merge berhasil, tetapi aturan bisnis <code>quantity &gt; 0</code> menolak baris tersebut. Di kedua kasus Extract dan Transform
Completed, Validate Failed, sehingga flow Failed dan task Load, Summary, serta Publish tidak dijalankan:
tidak ada file hasil yang setengah benar.</p>
<p><b>Perbaikan:</b> daftarkan pelanggan tersebut di customers_200.csv atau koreksi customer_id-nya; untuk quantity nol,
koreksi nilai di sumber atau pisahkan baris ke file karantina/reject untuk ditinjau, lalu jalankan ulang pipeline.</p>
<p><b>Uji tambahan (<code>tests/test_e2e.py</code>).</b> Di luar dua skenario modul, uji end-to-end memakai salinan data dan
memeriksa tiga hal: (A) jalur sukses direkonsiliasi secara independen (1.000 baris, pasangan join benar, total omzet
dan kelima ringkasan dihitung ulang dan cocok); (B) data kotor (5 baris duplikat identik, spasi di <code>customer_id</code>)
dibersihkan dan flow tetap sukses dengan hasil sama; (C) 12 skenario data rusak (file sumber hilang, <code>product_id</code>
atau <code>branch_id</code> tidak terdaftar, nilai numerik bukan angka atau kosong, quantity/total negatif, tanggal tidak
valid, <code>total_amount</code> tidak sesuai rumus, <code>transaction_id</code> ganda dengan isi berbeda, ID kosong) semuanya
ditolak di task yang tepat dan <code>output/</code> lama tetap utuh. Semua uji lulus.</p>

<h2>8. Latihan 3 — Pengembangan Pipeline</h2>
<ul>
<li>Fungsi <code>save_summary()</code> menggantikan tiga blok groupby yang berulang dan dipakai untuk semua ringkasan.</li>
<li>Ringkasan baru: <code>summary_by_month.csv</code> dan <code>summary_by_payment_method.csv</code>.</li>
<li>Log jumlah baris sebelum transformasi, setelah hapus duplikat, dan setelah integrasi (baris &amp; kolom).
Contoh log: <code>Sebelum transformasi: transaksi=1000, pelanggan=200, produk=30, cabang=8</code>,
<code>Integrasi selesai. Jumlah baris hasil: 1000, jumlah kolom: 37</code>.</li>
</ul>
<h3>Ringkasan per bulan</h3>
{table("summary_by_month.csv")}
<h3>Ringkasan per metode pembayaran</h3>
{table("summary_by_payment_method.csv")}

<h2 class="pb">9. Jawaban Pertanyaan Diskusi</h2>
<ol>
<li><b>Pandas vs Prefect.</b> Pandas mengerjakan data: membaca CSV, membersihkan, merge, agregasi, dan menyimpan.
Prefect tidak mengolah data; ia mengorkestrasi fungsi-fungsi tersebut sebagai task dan flow, mencatat status, log,
dan riwayat run, serta menampilkannya di UI.</li>
<li><b>transaction_id unik.</b> Setiap baris fakta mewakili satu kejadian penjualan. ID ganda membuat transaksi
terhitung dua kali sehingga omzet dan jumlah transaksi membengkak. ID unik juga menjadi dasar penelusuran dan deduplikasi.</li>
<li><b>ID sebagai key.</b> ID bersifat unik dan stabil, sedangkan nama bisa sama (dua pelanggan bernama sama) atau
berbeda penulisannya (spasi, huruf besar). Join berdasarkan nama berisiko salah pasangan atau gagal cocok.</li>
<li><b>Left vs inner join.</b> Inner join hanya menyimpan baris yang cocok di kedua tabel; left join menyimpan semua
baris tabel kiri dan mengisi NaN bila tidak cocok. Pipeline memakai left join agar tidak ada transaksi yang hilang
diam-diam; transaksi tanpa pasangan justru terlihat (NaN) dan digagalkan oleh validasi.</li>
<li><b>validate='many_to_one'.</b> Pandas memeriksa bahwa key di tabel kanan (dimensi) unik. Jika ada customer_id
ganda di customers, merge langsung error (MergeError), karena kalau tidak, baris transaksi akan terduplikasi.</li>
<li><b>Transaksi tanpa pasangan pelanggan.</b> Analisis per kota/segmen pelanggan menjadi tidak lengkap, laporan
omzet tidak dapat diatribusikan, dan menandakan masalah integritas di sistem sumber (data master terlambat atau ID salah).</li>
<li><b>Validasi sebelum load.</b> Agar data rusak tidak tersimpan dan dipakai pihak lain (dashboard, laporan).
Lebih murah menghentikan pipeline di awal daripada membersihkan data yang sudah terlanjur dimuat.</li>
<li><b>Task vs flow.</b> Task adalah satu unit kerja (mis. extract, validate) dengan status dan log sendiri, dan dapat
diberi retry atau cache. Flow adalah wadah yang memanggil task-task tersebut, mengatur urutan dan dependensinya;
status flow ditentukan oleh hasil task di dalamnya.</li>
<li><b>Manfaat log dan status.</b> Langsung terlihat task mana yang gagal, pesan errornya, dan kapan terjadi
(contoh Latihan 2: hanya Validate yang Failed). Debugging jadi cepat, riwayat run dapat diaudit, dan bisa dipasang notifikasi.</li>
<li><b>Satu juta baris.</b> Memori (tentukan <code>dtype</code>, <code>usecols</code>, kategori, baca per chunk), format
penyimpanan yang lebih efisien (Parquet), waktu eksekusi dan cara merge, validasi yang efisien serta laporan baris
yang ditolak, beban di database bila dimuat ke DB, serta penjadwalan, retry, dan pemrosesan inkremental di Prefect.
Bila Pandas tidak cukup, gunakan Polars, DuckDB, atau Spark.</li>
</ol>

<h2>10. Checklist</h2>
<table class="t">
<tr><th>Item</th><th>Status</th></tr>
<tr><td>Empat CSV tersedia di folder data</td><td>✔</td></tr>
<tr><td>Virtual environment aktif dan interpreter VS Code benar</td><td>✔</td></tr>
<tr><td>Prefect dan Pandas terpasang</td><td>✔</td></tr>
<tr><td>main.py berjalan tanpa error</td><td>✔ (Completed)</td></tr>
<tr><td>integrated_retail_sales.csv berhasil dibuat</td><td>✔ (1.000 baris, 37 kolom)</td></tr>
<tr><td>Tiga file ringkasan berhasil dibuat</td><td>✔ (+2 dari Latihan 3)</td></tr>
<tr><td>Flow Run terlihat di Prefect UI</td><td>✔ (Gambar 1–2)</td></tr>
<tr><td>Dapat menjelaskan alur ETL dan relasi antartabel</td><td>✔ (Bagian 3–4)</td></tr>
</table>

<h2>11. Kesimpulan</h2>
<p>Pipeline berhasil mengintegrasikan 1.000 transaksi dengan data pelanggan, produk, dan cabang tanpa kehilangan
baris. Pandas menangani pengolahan dan integrasi data, sedangkan Prefect membuat setiap tahap terpantau. Validasi sebelum
load terbukti menahan data bermasalah (Latihan 2) sehingga output yang tersimpan selalu konsisten.</p>

<h2 class="pb">Lampiran — Kode main.py</h2>
<pre>{html_escape(main_py)}</pre>
</body></html>
"""

html_file = HERE / "laporan_praktikum.html"
html_file.write_text(html, encoding="utf-8")

chrome = shutil.which("google-chrome") or shutil.which("chromium") or shutil.which("chrome")
if not chrome:
    sys.exit(f"Chrome tidak ditemukan. Buka {html_file} di browser lalu Print > Save as PDF.")
pdf = ROOT / "laporan_praktikum.pdf"
subprocess.run(
    [chrome, "--headless=new", "--disable-gpu", "--no-pdf-header-footer",
     f"--print-to-pdf={pdf}", html_file.as_uri()],
    check=True, capture_output=True,
)
print(f"Laporan dibuat: {pdf}")
