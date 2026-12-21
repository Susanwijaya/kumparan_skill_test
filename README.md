# Kumparan Articles Pipeline

`articles` pipeline from Supabase (Postgres) to Databricks (Delta, Unity Catalog `kumparan`), with two layers: **bronze** and **silver**.

## Repo structure

```
.
├── common.py              # function library (%run by all other notebooks)
├── feeding_source.py      # populates the source (Supabase) with test data
├── bronze/
│   ├── full_reload.py     # per-year backfill (re-inject data) -> bronze
│   ├── incremental.py     # updated_at window -> bronze (hourly / catchup)
│   └── delete_sweep.py    # detects hard deletes -> marks bronze `_deleted_at`
└── silver/
    ├── full_reload.py     # rebuilds silver from bronze
    └── incremental.py     # syncs bronze changes -> silver
```

## Scripts

| Script | Purpose |
|---|---|
| `common.py` | Shared functions used by all notebooks: Supabase connection, MERGE into Delta, run log, and lock |
| `feeding_source.py` | Populates the source table in Supabase with test data (1 million articles, 2016 to present) |
| `bronze/full_reload.py` | Backfill: re-injects the source into bronze per year (optional `year` parameter). Used for the initial load and manual repair, not scheduled. Verifies `count` and `sum(id)` per year against the source |
| `bronze/incremental.py` | Loads source changes into bronze. Two modes: hourly (`hourly`) and daily (`catchup`) |
| `bronze/delete_sweep.py` | Detects hard deletes. Compares source ids against bronze and marks missing rows with `_deleted_at`. Rows are never removed from bronze. Aborts if the source is empty or if more than `max_delete_pct` (default 5%) of rows would be marked. Scheduled weekly |
| `silver/full_reload.py` | Rebuilds silver from bronze. Excludes records whose `deleted_at` (soft delete) or `_deleted_at` (hard delete) is NOT NULL in bronze |
| `silver/incremental.py` | Syncs bronze changes into silver. Removes records whose `deleted_at` or `_deleted_at` is NOT NULL in bronze, and re-adds rows that reappear in the source |

## Tables

| Table | Contents |
|---|---|
| `public.kumparan_articles` (Supabase) | Source |
| `kumparan.bronze.articles` | Copy of the source with all history kept, including soft-deleted articles. Hard-deleted articles stay in the table and are marked with `_deleted_at` (time of detection) |
| `kumparan.silver.articles` | Active articles only (`deleted_at` and `_deleted_at` are NULL), ready for analytics |
| `kumparan.bronze._run_log` | Log of every run (time, window, row counts, status) |
| `kumparan.bronze._stage_articles` | Temporary staging table before MERGE |
| `kumparan.bronze._stage_ids` | Temporary table of source ids, overwritten on every `delete_sweep` run |

## Notes

- Databricks secret scope `kumparan` with keys `supabase_host`, `supabase_project_ref`, `supabase_pw`
- Catalog `kumparan` already exists in Unity Catalog
- Jobs: `bronze/incremental` hourly (mode `hourly`) and daily (mode `catchup`), `bronze/delete_sweep` weekly, each followed by `silver/incremental`. `bronze/full_reload` and `silver/full_reload` are run manually
- Jobs lock each other through `_run_log`: a job is skipped (status `skipped`) if a conflicting job is running
- A hard-deleted id that reappears in the source is revived by the next incremental or backfill run (`_deleted_at` reset to NULL)
- A hard delete followed by a re-insert of the same id between two runs is not detected as a delete; the row just appears as updated