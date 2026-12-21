# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

import types
c = types.SimpleNamespace(**{k: v for k, v in globals().items() if not k.startswith("__")})

# COMMAND ----------

import argparse
import uuid
from datetime import datetime


def main(argv=None):
    """Deteksi hard delete: tandai row bronze yang id-nya sudah tidak ada di source.
    Ringan (hanya kolom id), tidak menghapus apa pun. Jadwal: mingguan."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-delete-pct", type=float, default=5.0)
    args = ap.parse_args(argv)

    spark = c.get_spark()
    c.ensure_objects(spark)
    run_id, job = uuid.uuid4().hex[:12], "bronze_delete_sweep"

    other = c.running_job(spark, ("bronze_full_reload", "bronze_incremental"))
    if other:
        msg = f"SKIP: {other} sedang jalan"
        print(msg)
        c.log_event(spark, run_id, job, "all", "skipped", message=msg)
        return

    started = datetime.now(c.UTC)
    c.log_event(spark, run_id, job, "all", "running", window_end=started)
    try:
        n_src, live, marked = c.sweep_deleted(spark, run_id, started, args.max_delete_pct)
        print(f"[sweep] source_ids={n_src:,} bronze_live={live:,} marked_deleted={marked:,}")
        src, dwh = c.row_counts(spark)
        c.log_event(spark, run_id, job, "all", "success", window_end=started,
                    rows_extracted=n_src, rows_deleted=marked, src_count=src, dwh_count=dwh)
    except Exception as e:
        c.log_event(spark, run_id, job, "all", "failed", window_end=started, message=str(e)[:500])
        raise

# COMMAND ----------

dbutils.widgets.text("max_delete_pct", "5")
main(["--max-delete-pct", dbutils.widgets.get("max_delete_pct")])
