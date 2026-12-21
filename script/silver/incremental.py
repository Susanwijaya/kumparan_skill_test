# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

import types
c = types.SimpleNamespace(**{k: v for k, v in globals().items() if not k.startswith("__")})

# COMMAND ----------

import uuid
from datetime import timedelta

SILVER = f"{c.CATALOG}.silver.articles"
COLS_S = ["title", "content", "published_at", "author_id", "created_at", "updated_at"]


def main(overlap_minutes=5):
    spark = c.get_spark()
    c.ensure_objects(spark)
    run_id, job = uuid.uuid4().hex[:12], "silver_incremental"

    if not spark.catalog.tableExists(SILVER):
        raise RuntimeError(f"{SILVER} belum ada. Jalankan silver_full_reload dulu.")

    other = c.running_job(spark, ("bronze_full_reload", "bronze_incremental",
                                  "bronze_delete_sweep", "silver_full_reload"))
    if other:
        msg = f"SKIP: {other} sedang jalan"
        print(msg)
        c.log_event(spark, run_id, job, "hourly", "skipped", message=msg)
        return

    wm = spark.sql(f"SELECT max(_bronze_loaded_at) FROM {SILVER}").first()[0]
    if wm is None:
        raise RuntimeError(f"{SILVER} kosong. Jalankan silver_full_reload dulu.")
    start = c.to_utc(wm) - timedelta(minutes=overlap_minutes)
    print(f"[silver_incr] window bronze._loaded_at >= {start.isoformat()}")
    c.log_event(spark, run_id, job, "hourly", "running", window_start=start)

    try:
        today = c.today_start_utc()
        set_cols = ", ".join(f"{k} = s.{k}" for k in COLS_S) + ", _bronze_loaded_at = s._loaded_at, _silver_at = current_timestamp()"
        ins_cols = ", ".join(["id"] + COLS_S + ["_bronze_loaded_at", "_silver_at"])
        ins_vals = ", ".join(["s.id"] + [f"s.{k}" for k in COLS_S] + ["s._loaded_at", "current_timestamp()"])
        gone = "(s.deleted_at IS NOT NULL OR s._deleted_at IS NOT NULL)"   # soft atau hard delete
        # _deleted_at juga mengubah _loaded_at di bronze, jadi sweep tertangkap oleh window ini.
        r = spark.sql(f"""
            MERGE INTO {SILVER} t
            USING (SELECT * FROM {c.TARGET}
            WHERE _loaded_at >= {c.sp_ts(start)} OR published_at >= {c.sp_ts(today)}) s
            ON t.id = s.id
            WHEN MATCHED AND {gone} THEN DELETE
            WHEN MATCHED AND s.updated_at >= t.updated_at
                 AND (s.updated_at > t.updated_at OR s._loaded_at <> t._bronze_loaded_at)
                 THEN UPDATE SET {set_cols}
            WHEN NOT MATCHED AND NOT {gone} THEN INSERT ({ins_cols}) VALUES ({ins_vals})
        """).first().asDict()
        ins, upd, dele = (r.get(k, 0) or 0 for k in ("num_inserted_rows", "num_updated_rows", "num_deleted_rows"))

        expected = spark.sql(f"SELECT count(*) FROM {c.TARGET} WHERE deleted_at IS NULL AND _deleted_at IS NULL").first()[0]
        actual = spark.table(SILVER).count()
        print(f"[silver_incr] inserted={ins:,} updated={upd:,} deleted={dele:,} | "
              f"silver={actual:,} expected={expected:,} diff={expected - actual:,}")
        c.log_event(spark, run_id, job, "hourly", "success", window_start=start,
                    rows_inserted=ins, rows_updated=upd, rows_deleted=dele,
                    src_count=expected, dwh_count=actual)
    except Exception as e:
        c.log_event(spark, run_id, job, "hourly", "failed", window_start=start, message=str(e)[:500])
        raise

# COMMAND ----------

dbutils.widgets.text("overlap_minutes", "5")
main(int(dbutils.widgets.get("overlap_minutes")))
