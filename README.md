# Kumparan Articles Pipeline

`articles` pipeline from Supabase (Postgres) to Databricks (Delta, Unity Catalog `kumparan`), with two layers: **bronze** and **silver**.

## Repo structure

```
.
├── common.py              # function library (%run by all other notebooks)
├── feeding_source.py      # populates the source (Supabase) with test data
├── bronze/
│   ├── full_reload.py     # full per-year snapshot -> bronze
│   └── incremental.py     # updated_at window -> bronze (hourly / catchup)
└── silver/
    ├── full_reload.py     # rebuilds silver from bronze
    └── incremental.py     # syncs bronze changes -> silver
```

# Kumparan Articles Pipeline

`articles` pipeline from Supabase (Postgres) to Databricks (Delta) with two layers: **bronze** and **silver**.

## Scripts

| Script | Purpose |
|---|---|
| `common.py` | Shared functions used by all notebooks: Supabase connection, MERGE into Delta, run log, and lock |
| `feeding_source.py` | Populates the source table in Supabase with test data (1 million articles, 2016 to present) |
| `bronze/full_reload.py` | Reloads bronze from the source per year. Used for the initial load and periodic synchronization (including rows that have been hard deleted in the source) |
| `bronze/incremental.py` | Loads source changes into bronze. Two modes: hourly (`hourly`) and daily (`catchup`) |
| `silver/full_reload.py` | Rebuilds silver from bronze. Removes records whose `deleted_at` is NOT NULL in bronze |
| `silver/incremental.py` | Syncs bronze changes into silver. Removes records whose `deleted_at` is NOT NULL in bronze |

## Tables

| Table | Contents |
|---|---|
| `public.kumparan_articles` (Supabase) | Source |
| `kumparan.bronze.articles` | As-is copy of the source, including soft-deleted articles |
| `kumparan.silver.articles` | Active articles only, ready for analytics |
| `kumparan.bronze._run_log` | Log of every run (time, window, row counts, status) |
| `kumparan.bronze._stage_articles` | Temporary staging table before MERGE |

## Notes

- Databricks secret scope `kumparan` with keys `supabase_host`, `supabase_project_ref`, `supabase_pw`
- Catalog `kumparan` already exists in Unity Catalog