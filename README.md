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

Semua file adalah Databricks notebook (source format). Notebook di subfolder memuat `common` lewat `%run ../common`.

## Tabel

| Tabel | Isi |
|---|---|
| `public.kumparan_articles` (Supabase) | Source: `id, title, content, published_at, author_id, created_at, updated_at, deleted_at` |
| `kumparan.bronze.articles` | Salinan source (semua kolom, termasuk row soft delete) + `_batch_id`, `_loaded_at` |
| `kumparan.bronze._stage_articles` | Tabel transit hasil extract, ditimpa setiap run |
| `kumparan.bronze._run_log` | Log setiap run (satu event per baris) |
| `kumparan.silver.articles` | Artikel aktif saja (`deleted_at IS NULL`), tanpa kolom `deleted_at`, + `_bronze_loaded_at`, `_silver_at` |

## Script

### `common.py`
Tidak dijalankan sendiri, hanya berisi fungsi yang dipakai script lain.

| Fungsi | Peran |
|---|---|
| `get_spark()` | Spark session dengan timezone UTC |
| `pg_conf()` | Baca kredensial dari secret scope `kumparan` (`supabase_host`, `supabase_project_ref`, `supabase_pw`) |
| `pg_connect(timeout)` | Koneksi Postgres via `pg8000` (dipakai `feeding_source`) |
| `read_source(spark, sql)` | Baca hasil query dari Supabase via Spark JDBC |
| `to_utc`, `pg_ts`, `sp_ts` | Helper timestamp untuk query Postgres dan Spark SQL |
| `today_start_utc()` | Awal hari ini (00:00 Asia/Jakarta) dalam UTC, dipakai sebagai batas "H-1" |
| `ensure_objects(spark)` | Membuat schema dan tabel bronze kalau belum ada |
| `stage_write(spark, df)` | Menulis hasil extract ke `_stage_articles` (overwrite) dan mengembalikan jumlah row |
| `delete_candidates(spark, lo, hi)` | Menghitung row bronze dalam satu rentang tahun dan berapa yang tidak ada di stage |
| `merge(spark, batch_id, only_if_newer, delete_range)` | `MERGE` stage ke bronze by `id` (lihat di bawah) |
| `log_event(...)` | Menulis satu event ke `_run_log` |
| `is_running(spark, job)` | Cek apakah job tertentu sedang berjalan (status `running` tanpa `success`/`failed`, maksimal 3 jam terakhir) |
| `row_counts(spark)` | Mencetak jumlah row source vs bronze |

`merge()`:
- `WHEN NOT MATCHED` -> INSERT.
- `only_if_newer=True` (incremental): UPDATE hanya kalau `s.updated_at >= t.updated_at` dan ada kolom yang berbeda (null-safe `<=>`). Row identik tidak ditulis ulang.
- `only_if_newer=False` (full reload): semua row yang cocok di-UPDATE.
- `delete_range=(lo, hi)` (hanya full reload): row bronze dengan `published_at` di rentang itu yang tidak ada di stage di-DELETE (`WHEN NOT MATCHED BY SOURCE`).

### `feeding_source.py`
Mengisi source dengan data uji. Bukan bagian pipeline.

| Widget | Default | Fungsi |
|---|---|---|
| `rows` | 1000000 | Jumlah artikel |
| `batch` | 1000000 | Ukuran satu `INSERT` |
| `reset` | true | `TRUNCATE ... RESTART IDENTITY` sebelum insert. Kalau false dan tabel sudah berisi, script berhenti |
| `post_only` | false | Lewati insert, hanya jalankan langkah index, trigger, dan `ANALYZE` (untuk melanjutkan proses yang putus) |

Langkah:
1. Membuat tabel `public.kumparan_articles` kalau belum ada.
2. Insert data via `generate_series`: `published_at` tersebar acak dari 2016-01-01 sampai sekarang, `created_at = updated_at = published_at`, sekitar 1% row soft delete (`deleted_at` terisi), `content` 96 karakter.
3. Membuat index di `updated_at` dan `published_at`.
4. Membuat trigger `BEFORE UPDATE` yang mengisi `updated_at = now()`.
5. `ANALYZE`, lalu mencetak ringkasan (jumlah row, rentang `published_at`, jumlah soft delete, ukuran tabel).

### `bronze/full_reload.py`
Snapshot lengkap source per tahun `published_at`, di-MERGE ke bronze. Dipakai untuk initial load dan sinkronisasi periodik. Job log: `bronze_full_reload`.

| Widget | Default | Fungsi |
|---|---|---|
| `year` | kosong | Kosong = semua tahun (dari `MIN(published_at)` source sampai tahun ini). Isi angka untuk satu tahun saja |
| `max_delete_pct` | 5 | Pengaman, lihat langkah 3 |

Per tahun:
1. Extract `published_at` pada rentang tahun itu (batas atas dipotong di awal hari ini) ke stage.
2. Hitung row bronze di rentang itu dan berapa yang tidak ada di stage.
3. Kalau persentase row yang akan dihapus melebihi `max_delete_pct`, job gagal sebelum menghapus apa pun.
4. `merge(only_if_newer=False, delete_range=...)`: insert, update, dan delete row yang hilang dari source.
5. Verifikasi count dan `sum(id)` source vs bronze untuk tahun itu, lalu cetak `OK` atau `MISMATCH`.

Di akhir, job gagal kalau ada tahun `MISMATCH`, lalu menulis `success` ke `_run_log` beserta total row.

### `bronze/incremental.py`
Memuat perubahan source ke bronze berdasarkan `updated_at`. Job log: `bronze_incremental`. Tidak menghapus row. Skip kalau `bronze_full_reload` sedang berjalan.

| Widget | Default | Fungsi |
|---|---|---|
| `mode` | hourly | `hourly` atau `catchup` |
| `overlap_minutes` | 5 | Overlap window untuk mode hourly |
| `catchup_days` | 3 | Lebar window untuk mode catchup |

| Mode | Window `updated_at` |
|---|---|
| `hourly` | `MAX(updated_at)` di bronze dikurangi `overlap_minutes`, sampai sekarang |
| `catchup` | H-`catchup_days` sampai H-1 (00:00 Asia/Jakarta hari ini) |

Langkah: extract window ke stage, lalu `merge(only_if_newer=True)`, lalu `row_counts`, lalu tulis log. Mode hourly berhenti dengan error kalau bronze kosong (jalankan `bronze/full_reload` dulu) atau watermark ada di masa depan.

### `silver/full_reload.py`
Membangun ulang silver dari bronze. Job log: `silver_full_reload`. Skip kalau `bronze_full_reload`, `bronze_incremental`, atau `silver_incremental` sedang berjalan.

1. `CREATE OR REPLACE TABLE kumparan.silver.articles` dari bronze: `deleted_at IS NULL AND published_at < hari ini`, kolom `id, title, content, published_at, author_id, created_at, updated_at`, ditambah `_bronze_loaded_at` dan `_silver_at`.
2. Membandingkan jumlah row silver dengan row bronze yang aktif, lalu gagal kalau tidak sama.

### `silver/incremental.py`
Menyinkronkan perubahan bronze ke silver. Job log: `silver_incremental`. Berhenti kalau silver belum ada atau kosong (jalankan `silver/full_reload` dulu). Skip kalau `bronze_full_reload`, `bronze_incremental`, atau `silver_full_reload` sedang berjalan.

| Widget | Default | Fungsi |
|---|---|---|
| `overlap_minutes` | 5 | Overlap window |

Sumber `MERGE` = row bronze dengan `_loaded_at >= MAX(_bronze_loaded_at) di silver - overlap` atau `published_at` hari ini.

| Kondisi | Aksi di silver |
|---|---|
| Cocok dan `deleted_at` terisi di bronze | DELETE |
| Cocok dan `updated_at` lebih baru atau `_loaded_at` bronze berubah | UPDATE |
| Tidak cocok dan `deleted_at` kosong | INSERT |

Setelah MERGE, script mencetak jumlah row silver vs row bronze aktif (`expected`) beserta selisihnya.

## `_run_log`

| Kolom | Isi |
|---|---|
| `run_id`, `job`, `mode`, `status` | Pengenal run. `job`: `bronze_incremental`, `bronze_full_reload`, `silver_incremental`, `silver_full_reload`. `status`: `running`, `success`, `failed`, `skipped` |
| `event_at` | Waktu event |
| `window_start`, `window_end` | Window yang diproses |
| `rows_extracted`, `rows_inserted`, `rows_updated`, `rows_deleted` | Jumlah row hasil run |
| `src_count`, `dwh_count` | Jumlah row pembanding setelah run (bronze: source vs bronze, silver: bronze aktif vs silver) |
| `message` | Pesan error atau alasan skip |

Satu run menulis dua event dengan `run_id` yang sama (`running`, lalu `success` atau `failed`).

## Urutan menjalankan

1. `feeding_source`: isi source.
2. `bronze/full_reload` (kosongkan `year`): initial load bronze.
3. `silver/full_reload`: initial load silver.
4. `bronze/incremental` (`mode=hourly`), lalu `silver/incremental`: dijalankan berulang.

## Prasyarat

- Secret scope `kumparan` dengan key `supabase_host`, `supabase_project_ref`, `supabase_pw`.
- Library `pg8000` di environment notebook (hanya untuk `feeding_source`).
- Catalog `kumparan` sudah ada. Nama catalog dan schema bisa diganti lewat env `DWH_CATALOG`, `DWH_SCHEMA`, dan `SOURCE_TABLE`.
