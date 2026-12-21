# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

import types
c = types.SimpleNamespace(**{k: v for k, v in globals().items() if not k.startswith("__")})

# COMMAND ----------

import argparse
import uuid
from datetime import datetime


def verify_year(spark, lo, hi):
    """Bandingkan source vs bronze (row hidup) untuk satu chunk: count + sum(id)."""
    s = c.read_source(
        spark,
        f"SELECT count(*) AS cnt, coalesce(sum(id), 0)::bigint AS id_sum FROM {c.SOURCE_TABLE} "
        f"WHERE published_at >= {c.pg_ts(lo)} AND published_at < {c.pg_ts(hi)}",
    ).first()
    d = spark.sql(
        f"SELECT count(*) AS cnt, coalesce(sum(id), 0) AS id_sum FROM {c.TARGET} "
        f"WHERE _deleted_at IS NULL "
        f"AND published_at >= {c.sp_ts(lo)} AND published_at < {c.sp_ts(hi)}"
    ).first()
    return (int(s["cnt"]), int(s["id_sum"])), (int(d["cnt"]), int(d["id_sum"]))


def main(argv=None):
    """Initial load / backfill / repair (manual). Hard delete rutin ditangani delete_sweep."""
    ap = argparse.ArgumentParser()
    ap.add_argument("--year", type=int, default=None)
    ap.add_argument("--max-delete-pct", type=float, default=5.0)
    args = ap.parse_args(argv)

    spark = c.get_spark()
    c.ensure_objects(spark)
    run_id, job = uuid.uuid4().hex[:12], "bronze_full_reload"
    mode = str(args.year) if args.year else "all"

    other = c.running_job(spark, ("bronze_incremental", "bronze_delete_sweep", "silver_incremental"))
    if other:
        msg = f"SKIP: {other} sedang jalan"
        print(msg)
        c.log_event(spark, run_id, job, mode, "skipped", message=msg)
        return

    cap = c.today_start_utc()
    if args.year:
        years = [args.year]
    else:
        first = c.read_source(spark, f"SELECT min(published_at) AS m FROM {c.SOURCE_TABLE}").first()["m"]
        if first is None:
            raise RuntimeError("Source kosong. Jalankan feeding_source dulu.")
        years = list(range(c.to_utc(first).year, cap.year + 1))

    c.log_event(spark, run_id, job, mode, "running", window_end=cap)
    totals = {"extracted": 0, "inserted": 0, "updated": 0, "deleted": 0}
    problems = []
    try:
        for y in years:
            lo = datetime(y, 1, 1, tzinfo=c.UTC)
            hi = min(datetime(y + 1, 1, 1, tzinfo=c.UTC), cap)
            if lo >= hi:
                continue
            sql = (f"SELECT {c.COLS_SQL} FROM {c.SOURCE_TABLE} "
                   f"WHERE published_at >= {c.pg_ts(lo)} AND published_at < {c.pg_ts(hi)}")
            n = c.stage_write(spark, c.read_source(spark, sql))

            # pengaman: jangan tandai satu tahun penuh gara-gara snapshot kosong/rusak
            in_range, to_delete = c.delete_candidates(spark, lo, hi)
            pct = (to_delete / in_range * 100) if in_range else 0.0
            if pct > args.max_delete_pct:
                raise RuntimeError(
                    f"[{y}] snapshot akan menandai {to_delete:,}/{in_range:,} row ({pct:.1f}%) deleted, "
                    f"melebihi batas {args.max_delete_pct}%. Dibatalkan sebelum menulis. Cek source."
                )

            m = c.merge(spark, run_id, only_if_newer=False, delete_range=(lo, hi))
            # row yang ditandai deleted ikut terhitung 'updated' oleh MERGE: pisahkan
            m["updated"] -= to_delete
            m["deleted"] = to_delete
            src, dwh = verify_year(spark, lo, hi)
            ok = "OK" if src == dwh else "MISMATCH"
            print(f"[{y}] extracted={n:,} inserted={m['inserted']:,} updated={m['updated']:,} "
                  f"marked_deleted={m['deleted']:,} | source(cnt,id_sum)={src} dwh={dwh} -> {ok}")
            if src != dwh:
                problems.append(y)
            totals["extracted"] += n
            totals["inserted"] += m["inserted"]
            totals["updated"] += m["updated"]
            totals["deleted"] += m["deleted"]

        src_total, dwh_total = c.row_counts(spark)
        if problems:
            raise RuntimeError(f"Count/id_sum source != warehouse untuk tahun: {problems}. Rerun tahun itu.")
        c.log_event(spark, run_id, job, mode, "success", window_end=cap,
                    rows_extracted=totals["extracted"], rows_inserted=totals["inserted"],
                    rows_updated=totals["updated"], rows_deleted=totals["deleted"],
                    src_count=src_total, dwh_count=dwh_total)
    except Exception as e:
        c.log_event(spark, run_id, job, mode, "failed", window_end=cap, message=str(e)[:500])
        raise

# COMMAND ----------

dbutils.widgets.text("year", "")              # kosong = semua tahun
dbutils.widgets.text("max_delete_pct", "5")
_argv = ["--max-delete-pct", dbutils.widgets.get("max_delete_pct")]
if dbutils.widgets.get("year").strip():
    _argv += ["--year", dbutils.widgets.get("year").strip()]
main(_argv)
