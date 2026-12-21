# Databricks notebook source
# MAGIC %run ../common

# COMMAND ----------

import types
c = types.SimpleNamespace(**{k: v for k, v in globals().items() if not k.startswith("__")})

# COMMAND ----------

import uuid

SILVER = f"{c.CATALOG}.silver.articles"
LIVE = "deleted_at IS NULL AND _deleted_at IS NULL"  # bukan soft delete, bukan hard delete


def main():
    spark = c.get_spark()
    c.ensure_objects(spark)
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {c.CATALOG}.silver")
    run_id, job = uuid.uuid4().hex[:12], "silver_full_reload"

    other = c.running_job(spark, ("bronze_full_reload", "bronze_incremental",
                                  "bronze_delete_sweep", "silver_incremental"))
    if other:
        msg = f"SKIP: {other} sedang jalan"
        print(msg)
        c.log_event(spark, run_id, job, "all", "skipped", message=msg)
        return

    c.log_event(spark, run_id, job, "all", "running")
    cap = c.today_start_utc()
    try:
        spark.sql(f"""
            CREATE OR REPLACE TABLE {SILVER} USING DELTA AS
            SELECT id, title, content, published_at, author_id, created_at, updated_at,
                _loaded_at AS _bronze_loaded_at, current_timestamp() AS _silver_at
            FROM {c.TARGET}
            WHERE {LIVE} AND published_at < {c.sp_ts(cap)}
        """)
        bronze_total = spark.sql(f"SELECT count(*) FROM {c.TARGET} WHERE published_at < {c.sp_ts(cap)}").first()[0]
        expected = spark.sql(f"SELECT count(*) FROM {c.TARGET} WHERE {LIVE} AND published_at < {c.sp_ts(cap)}").first()[0]
        actual = spark.table(SILVER).count()
        print(f"[silver_full] bronze={bronze_total:,} | excluded(soft+hard deleted)={bronze_total - expected:,} | "
              f"silver={actual:,} | expected={expected:,} -> {'OK' if actual == expected else 'MISMATCH'}")
        if actual != expected:
            raise RuntimeError(f"silver={actual:,} != expected={expected:,}")
        c.log_event(spark, run_id, job, "all", "success", rows_extracted=bronze_total,
                    rows_inserted=actual, rows_deleted=bronze_total - expected,
                    src_count=expected, dwh_count=actual)
    except Exception as e:
        c.log_event(spark, run_id, job, "all", "failed", message=str(e)[:500])
        raise

# COMMAND ----------

main()
