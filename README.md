# Kumparan Articles Pipeline

Pipeline `articles` dari Supabase (Postgres) ke Databricks (Delta, Unity Catalog `kumparan`), dengan dua layer: **bronze** dan **silver**.

## Struktur repo

```
.
├── common.py              # library fungsi (di-%run oleh semua notebook lain)
├── feeding_source.py      # isi source (Supabase) dengan data uji
├── bronze/
│   ├── full_reload.py     # snapshot lengkap per tahun -> bronze
│   └── incremental.py     # window updated_at -> bronze (hourly / catchup)
└── silver/
    ├── full_reload.py     # bangun ulang silver dari bronze
    └── incremental.py     # sinkron perubahan bronze -> silver
```

# Kumparan Articles Pipeline

Pipeline `articles` dari Supabase (Postgres) ke Databricks (Delta) dengan dua layer: **bronze** dan **silver**.

## Script

| Script | Fungsi |
|---|---|
| `common.py` | Kumpulan fungsi yang dipakai semua notebook: koneksi ke Supabase, MERGE ke Delta, run log, dan lock |
| `feeding_source.py` | Mengisi tabel source di Supabase dengan data uji (1 juta artikel, 2016 sampai sekarang). 
| `bronze/full_reload.py` | Memuat ulang bronze dari source per tahun. Dipakai untuk initial load dan sinkronisasi berkala (termasuk row yang sudah hard delete di source) |
| `bronze/incremental.py` | Memuat perubahan source ke bronze. Ada 2 mode :  jam (`hourly`) dan harian (`catchup`) | 
| `silver/full_reload.py` | Membangun ulang silver dari bronze. Menghapus data dengan kolom deleted_at NOT NULL yang ada di bronze |
| `silver/incremental.py` | Menyinkronkan perubahan bronze ke silver. Menghapus data dengan kolom deleted_at NOT NULL yang ada di bronze |

## Tabel

| Tabel | Isi |
|---|---|
| `public.kumparan_articles` (Supabase) | Source |
| `kumparan.bronze.articles` | Salinan source apa adanya, termasuk artikel yang soft delete |
| `kumparan.silver.articles` | Artikel aktif saja, siap dipakai untuk analitik |
| `kumparan.bronze._run_log` | Log setiap run (waktu, window, jumlah row, status) |
| `kumparan.bronze._stage_articles` | Tabel transit sementara sebelum MERGE |


## Notes

- Databricks secret scope `kumparan` dengan key `supabase_host`, `supabase_project_ref`, `supabase_pw`
- Catalog `kumparan` sudah ada di Unity Catalog
