# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

import types
c = types.SimpleNamespace(**{k: v for k, v in globals().items() if not k.startswith("__")})

# COMMAND ----------


import argparse
import uuid
from datetime import datetime, timedelta



def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["hourly", "catchup"], default="hourly")
    ap.add_argument("--overlap-minutes", type=int, default=5)
    ap.add_argument("--catchup-days", type=int, default=3)
    args = ap.parse_args(argv)

    spark = c.get_spark()
    c.ensure_objects(spark)
    run_id, job = uuid.uuid4().hex[:12], "bronze_incremental"

    if c.is_running(spark, "bronze_full_reload"):
        msg = "SKIP: bronze_full_reload sedang jalan"
        print(msg)
        c.log_event(spark, run_id, job, args.mode, "skipped", message=msg)
        return

    now = datetime.now(c.UTC)
    if args.mode == "hourly":
        wm = spark.sql(f"SELECT max(updated_at) FROM {c.TARGET}").first()[0]
        if wm is None:
            raise RuntimeError(f"{c.TARGET} kosong. Jalankan full_reload.py dulu (initial load) sebelum hourly.")
        wm = c.to_utc(wm)
        if wm > now + timedelta(minutes=1):
            raise RuntimeError(f"Watermark {wm.isoformat()} ada di masa depan (clock skew / data salah). Cek source.")
        start, end = wm - timedelta(minutes=args.overlap_minutes), now
    else:
        end = c.today_start_utc()
        start = end - timedelta(days=args.catchup_days)

    print(f"[{args.mode}] window updated_at: {start.isoformat()} -> {end.isoformat()}")
    c.log_event(spark, run_id, job, args.mode, "running", window_start=start, window_end=end)

    try:
        sql = (f"SELECT {c.COLS_SQL} FROM {c.SOURCE_TABLE} "
               f"WHERE updated_at >= {c.pg_ts(start)} AND updated_at < {c.pg_ts(end)}")
        n = c.stage_write(spark, c.read_source(spark, sql))
        m = c.merge(spark, run_id, only_if_newer=True)
        print(f"[{args.mode}] extracted={n:,} inserted={m['inserted']:,} updated={m['updated']:,}")
        src, dwh = c.row_counts(spark)
        c.log_event(spark, run_id, job, args.mode, "success", window_start=start, window_end=end,
                    rows_extracted=n, rows_inserted=m["inserted"], rows_updated=m["updated"],
                    src_count=src, dwh_count=dwh)
    except Exception as e:
        c.log_event(spark, run_id, job, args.mode, "failed", window_start=start, window_end=end,
                    message=str(e)[:500])
        raise

# COMMAND ----------

dbutils.widgets.text("mode", "hourly")   # hourly | catchup
dbutils.widgets.text("overlap_minutes", "5")
dbutils.widgets.text("catchup_days", "3")
main(["--mode", dbutils.widgets.get("mode"),
      "--overlap-minutes", dbutils.widgets.get("overlap_minutes"),
      "--catchup-days", dbutils.widgets.get("catchup_days")])

# COMMAND ----------

# One-time load: Supabase -> kumparan.bronze.articles (semua data sampai sekarang)
# %run ./common   (di cell terpisah)

# from datetime import datetime

# spark = get_spark()
# ensure_objects(spark)

# now = datetime.now(UTC)
# first = read_source(spark, f"SELECT min(published_at) AS m FROM {SOURCE_TABLE}").first()["m"]

# for y in range(to_utc(first).year, now.year + 1):
#     lo = datetime(y, 1, 1, tzinfo=UTC)
#     hi = now if y == now.year else datetime(y + 1, 1, 1, tzinfo=UTC)
#     sql = (f"SELECT {COLS_SQL} FROM {SOURCE_TABLE} "
#            f"WHERE published_at >= {pg_ts(lo)} AND published_at < {pg_ts(hi)}")
#     n = stage_write(spark, read_source(spark, sql))
#     m = merge(spark, f"onetime_{y}", only_if_newer=False)
#     print(f"[{y}] extracted={n:,} inserted={m['inserted']:,} updated={m['updated']:,}")

# src, dwh = row_counts(spark)