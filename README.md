# Kumparan Articles Pipeline

ETL tabel `articles` dari Supabase (Postgres) ke Databricks (Delta, Unity Catalog) dengan layer bronze dan silver.

## Struktur

```
common.py              # config, koneksi, stage + MERGE, run log, lock ringan
feeding_source.py      # seed data dummy ke Supabase (1 juta row, 2016 s.d. sekarang)
bronze/
  incremental.py       # hourly (watermark updated_at) dan catchup (window 3 hari)
  full_reload.py       # BACKFILL: inject ulang data per tahun (manual)
  delete_sweep.py      # deteksi hard delete (hanya bandingkan id)
silver/
  full_reload.py       # bangun ulang silver dari bronze
  incremental.py       # update silver dari bronze._loaded_at
```

Semua notebook memakai `common.py` lewat `%run ../common`, jadi logic load satu dan sama di semua jalur.

## Alur data

```
Supabase kumparan_articles
   -> bronze.articles   (semua row, termasuk yang soft/hard deleted, historis tetap tersimpan)
   -> silver.articles   (hanya row hidup: deleted_at IS NULL dan _deleted_at IS NULL)
```

Kolom meta di bronze: `_batch_id`, `_loaded_at`, `_deleted_at` (waktu hard delete terdeteksi).

## Jadwal Job

| Job | Jadwal | Task (berurutan) |
|---|---|---|
| Hourly | tiap jam | `bronze/incremental` (mode `hourly`), `silver/incremental` |
| Catchup | harian | `bronze/incremental` (mode `catchup`), `silver/incremental` |
| Delete sweep | mingguan | `bronze/delete_sweep`, `silver/incremental` |
| Backfill | manual | `bronze/full_reload` (opsional `year`), `silver/full_reload` |

Setup awal (sekali): `feeding_source`, `bronze/full_reload` (initial load + backfill 2016), `silver/full_reload`.

## Backfill (`bronze/full_reload.py`)

Fungsinya sebagai backfill / inject ulang data, bukan job rutin.

- Baca ulang source per tahun (`published_at`), lalu MERGE ke bronze. Idempotent, aman dijalankan ulang.
- Parameter `year` untuk satu tahun saja (kosong = semua tahun, sampai H-1).
- Verifikasi tiap tahun: `count` dan `sum(id)` source harus sama dengan bronze (row hidup). Kalau beda, run gagal.
- Karena snapshot, row di bronze yang tidak ada di source pada range itu ikut ditandai `_deleted_at`. Ada pengaman `max_delete_pct` (default 5%).

## Hard delete

Hard delete di source tidak meninggalkan jejak, jadi dideteksi dengan `bronze/delete_sweep.py`:

1. Tarik semua `id` source (hanya satu kolom, ringan).
2. Row hidup di bronze yang id-nya tidak ada di source ditandai `_deleted_at = waktu terdeteksi`. Row tidak dihapus, jadi bronze tetap menyimpan historis.
3. `_loaded_at` ikut di-refresh, sehingga `silver/incremental` menangkapnya dan membuang row itu dari silver.

Pengaman: batal kalau source kosong atau kalau yang akan ditandai melebihi `max_delete_pct` (default 5%). Row yang baru dimuat bronze setelah sweep mulai dilewati.

Kalau id yang pernah ditandai muncul lagi di source (di-insert ulang), merge incremental/backfill mengembalikan `_deleted_at = NULL` dan silver memasukkannya lagi.

## Soft delete

Kolom `deleted_at` dari source ikut ke bronze apa adanya. Silver membuang row dengan `deleted_at` terisi.

## Guard antar job

Run log (`bronze._run_log`) dipakai sebagai lock ringan. Job akan `skipped` (tercatat di run log) kalau job yang bentrok sedang jalan:

| Job | Skip kalau ini sedang jalan |
|---|---|
| bronze incremental | bronze full_reload, bronze delete_sweep |
| bronze full_reload | bronze incremental, bronze delete_sweep, silver incremental |
| bronze delete_sweep | bronze full_reload, bronze incremental |
| silver incremental | semua job bronze, silver full_reload |
| silver full_reload | semua job bronze, silver incremental |

Run yang `running` lebih dari 3 jam tanpa `success`/`failed` dianggap mati dan tidak lagi memblokir.

## Trade-off

- Hard delete baru terlihat di silver paling lama sesuai jadwal sweep (mingguan). Sweep murah, jadi bisa dibuat harian kalau perlu.
- Hard delete lalu insert ulang id yang sama di antara dua run tidak terlihat sebagai delete. Row hanya terlihat ter-update (bronze tanpa SCD2).
- `catchup` harian menutup row yang terlewat hourly di antara dua backfill.

## Menjalankan

Semua notebook dijalankan sebagai Databricks Job dengan widget bawaan (lihat cell terakhir tiap notebook). Secret scope `kumparan` harus berisi `supabase_host`, `supabase_project_ref`, `supabase_pw`.
