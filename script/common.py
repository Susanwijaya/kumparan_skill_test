# Databricks notebook source
"""Shared helpers: config, koneksi Supabase, stage + MERGE ke Delta, run log.

Semua script (incremental, full_reload, delete_sweep, silver) pakai modul ini,
jadi logic load-nya satu dan sama -> idempotent di semua jalur.

Hard delete di source TIDAK menghapus row di bronze: row ditandai `_deleted_at`
(waktu terdeteksi). Silver yang membuang row itu. Bronze tetap menyimpan historis.
"""
import os
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

# ---------- config ----------
SECRET_SCOPE = "kumparan"
SOURCE_TABLE = os.getenv("SOURCE_TABLE", "public.kumparan_articles")  # tabel baru, tabel `articles` lama tidak disentuh
CATALOG = os.getenv("DWH_CATALOG", "kumparan")  # catalog Unity Catalog yang sudah dibuat
SCHEMA = os.getenv("DWH_SCHEMA", "bronze")
TARGET = f"{CATALOG}.{SCHEMA}.articles"
STAGE = f"{CATALOG}.{SCHEMA}._stage_articles"
STAGE_IDS = f"{CATALOG}.{SCHEMA}._stage_ids"
RUN_LOG = f"{CATALOG}.{SCHEMA}._run_log"

UTC = timezone.utc
JKT = ZoneInfo("Asia/Jakarta")  # batas hari (H-1, H-3)

COLS = ["id", "title", "content", "published_at", "author_id", "created_at", "updated_at", "deleted_at"]
COLS_SQL = ", ".join(COLS)


# ---------- spark / koneksi ----------
def get_spark():
    spark = SparkSession.builder.getOrCreate()
    # semua literal timestamp di SQL dianggap UTC
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    return spark


def _dbutils():
    from databricks.sdk.runtime import dbutils
    return dbutils


def pg_conf():
    d = _dbutils()
    host = d.secrets.get(SECRET_SCOPE, "supabase_host")
    ref = d.secrets.get(SECRET_SCOPE, "supabase_project_ref")
    pw = d.secrets.get(SECRET_SCOPE, "supabase_pw")
    # pooler Supabase: user = postgres.<project_ref>; direct: postgres
    user = f"postgres.{ref}" if "pooler" in host else "postgres"
    return {"host": host, "port": 5432, "dbname": "postgres", "user": user, "password": pw}


def pg_connect(timeout=15):
    """Koneksi Postgres untuk seed/simulate. Pakai pg8000 (pure Python): psycopg2 (library native)
    bikin kernel serverless crash SIGABRT. Install dulu: %pip install pg8000

    timeout = socket timeout pg8000 untuk SEMUA operasi (bukan cuma connect). Pakai None untuk
    statement panjang (CREATE INDEX di seed), kalau tidak putus jadi "InterfaceError: network error"."""
    try:
        import pg8000.dbapi as pg
    except ImportError as e:
        raise RuntimeError("pg8000 belum ada. Jalankan di cell notebook: %pip install pg8000") from e
    cf = pg_conf()
    return pg.connect(user=cf["user"], password=cf["password"], host=cf["host"], port=cf["port"],
                      database=cf["dbname"], ssl_context=True, timeout=timeout)


def read_source(spark, sql):
    """Baca hasil query dari Supabase via Spark JDBC. `sql` tanpa titik koma."""
    cf = pg_conf()
    return (spark.read.format("jdbc")
            .option("url", f"jdbc:postgresql://{cf['host']}:{cf['port']}/{cf['dbname']}?sslmode=require")
            .option("query", sql)
            .option("user", cf["user"])
            .option("password", cf["password"])
            .option("driver", "org.postgresql.Driver")
            .option("fetchsize", "10000")
            .load())


# ---------- waktu ----------
def to_utc(dt):
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


def pg_ts(dt):
    return f"'{to_utc(dt).isoformat()}'::timestamptz"


def sp_ts(dt):
    # aman karena session timezone Spark = UTC
    return f"TIMESTAMP '{to_utc(dt).strftime('%Y-%m-%d %H:%M:%S.%f')}'"


def today_start_utc():
    """Awal hari ini (00:00 Asia/Jakarta) dalam UTC. Batas atas 'H-1'."""
    return datetime.now(JKT).replace(hour=0, minute=0, second=0, microsecond=0).astimezone(UTC)


# ---------- target ----------
def ensure_objects(spark):
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {TARGET} (
            id BIGINT, title STRING, content STRING, published_at TIMESTAMP, author_id INT,
            created_at TIMESTAMP, updated_at TIMESTAMP, deleted_at TIMESTAMP,
            _batch_id STRING, _loaded_at TIMESTAMP, _deleted_at TIMESTAMP
        ) USING DELTA
    """)
    # tabel lama (sebelum ada hard-delete marker): tambah kolomnya
    if "_deleted_at" not in spark.table(TARGET).columns:
        spark.sql(f"ALTER TABLE {TARGET} ADD COLUMNS (_deleted_at TIMESTAMP)")


def stage_write(spark, df):
    """Materialize hasil extract ke tabel stage (supaya MERGE tidak query JDBC berkali-kali)."""
    df.select(*COLS).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGE)
    return spark.table(STAGE).count()


def delete_candidates(spark, lo, hi):
    """Pengaman full reload: (jumlah row hidup di bronze pada range, jumlah yang TIDAK ada di stage)."""
    r = spark.sql(f"""
        SELECT count(*) AS in_range,
               coalesce(sum(CASE WHEN s.id IS NULL THEN 1 ELSE 0 END), 0) AS to_delete
        FROM {TARGET} t LEFT JOIN {STAGE} s ON s.id = t.id
        WHERE t._deleted_at IS NULL
          AND t.published_at >= {sp_ts(lo)} AND t.published_at < {sp_ts(hi)}
    """).first()
    return int(r["in_range"]), int(r["to_delete"])


def merge(spark, batch_id, only_if_newer, delete_range=None):
    """MERGE stage -> TARGET by id.

    only_if_newer : incremental/catchup -> jangan timpa row dengan versi lebih lama, dan jangan
                    tulis ulang row yang isinya identik. Pengecualian: row yang sudah ditandai
                    `_deleted_at` tapi muncul lagi di source (id di-insert ulang) selalu di-update
                    supaya hidup lagi.
    delete_range  : (lo, hi) HANYA untuk snapshot penuh (full_reload). Row hidup di TARGET dalam
                    range itu yang tidak ada di stage DITANDAI `_deleted_at` (bukan dihapus).
                    Jumlahnya ikut terhitung di 'updated' (caller yang memisahkan).
    """
    set_cols = ", ".join(f"{col} = s.{col}" for col in COLS if col != "id")
    # row muncul di source -> pasti hidup: reset penanda hard delete
    meta = f"_batch_id = '{batch_id}', _loaded_at = current_timestamp(), _deleted_at = NULL"
    if only_if_newer:
        same = " AND ".join(f"t.{col} <=> s.{col}" for col in COLS if col != "id")
        cond = f"AND s.updated_at >= t.updated_at AND (t._deleted_at IS NOT NULL OR NOT ({same}))"
    else:
        cond = ""
    ins_cols = ", ".join(COLS + ["_batch_id", "_loaded_at"])
    ins_vals = ", ".join([f"s.{col}" for col in COLS] + [f"'{batch_id}'", "current_timestamp()"])

    sql = f"""
        MERGE INTO {TARGET} t USING {STAGE} s ON t.id = s.id
        WHEN MATCHED {cond} THEN UPDATE SET {set_cols}, {meta}
        WHEN NOT MATCHED THEN INSERT ({ins_cols}) VALUES ({ins_vals})
    """
    if delete_range:
        lo, hi = delete_range
        sql += f"""
        WHEN NOT MATCHED BY SOURCE AND t._deleted_at IS NULL
             AND t.published_at >= {sp_ts(lo)} AND t.published_at < {sp_ts(hi)}
             THEN UPDATE SET _deleted_at = current_timestamp(), _loaded_at = current_timestamp(),
                             _batch_id = '{batch_id}'
        """
    r = spark.sql(sql).first().asDict()
    return {
        "inserted": r.get("num_inserted_rows", 0) or 0,
        "updated": r.get("num_updated_rows", 0) or 0,
    }


def sweep_deleted(spark, batch_id, started, max_delete_pct=5.0):
    """Deteksi hard delete ringan: bandingkan SET id source vs bronze (tanpa kolom lain).

    Row hidup di bronze yang id-nya tidak ada di source ditandai `_deleted_at`.
    `started` = waktu sweep mulai; row yang dimuat bronze setelahnya dilewati (belum ada di
    snapshot id). Return (jumlah id source, row hidup di bronze, jumlah ditandai)."""
    read_source(spark, f"SELECT id FROM {SOURCE_TABLE}") \
        .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(STAGE_IDS)
    n_src = spark.table(STAGE_IDS).count()
    if n_src == 0:
        raise RuntimeError("Source kosong, sweep dibatalkan. Cek source.")

    scope = f"t._deleted_at IS NULL AND t._loaded_at < {sp_ts(started)}"
    r = spark.sql(f"""
        SELECT count(*) AS live,
               coalesce(sum(CASE WHEN s.id IS NULL THEN 1 ELSE 0 END), 0) AS missing
        FROM {TARGET} t LEFT JOIN {STAGE_IDS} s ON s.id = t.id
        WHERE {scope}
    """).first()
    live, missing = int(r["live"]), int(r["missing"])
    pct = (missing / live * 100) if live else 0.0
    if pct > max_delete_pct:
        raise RuntimeError(
            f"Sweep akan menandai {missing:,}/{live:,} row ({pct:.1f}%) sebagai deleted, "
            f"melebihi batas {max_delete_pct}%. Dibatalkan. Cek source."
        )
    if missing:
        spark.sql(f"""
            MERGE INTO {TARGET} t USING {STAGE_IDS} s ON t.id = s.id
            WHEN NOT MATCHED BY SOURCE AND {scope}
                 THEN UPDATE SET _deleted_at = current_timestamp(), _loaded_at = current_timestamp(),
                                 _batch_id = '{batch_id}'
        """)
    return n_src, live, missing


# ---------- run log (+ lock ringan) ----------
_LOG_FIELDS = [
    ("run_id", StringType()), ("job", StringType()), ("mode", StringType()), ("status", StringType()),
    ("event_at", TimestampType()), ("window_start", TimestampType()), ("window_end", TimestampType()),
    ("rows_extracted", LongType()), ("rows_inserted", LongType()), ("rows_updated", LongType()),
    ("rows_deleted", LongType()), ("src_count", LongType()), ("dwh_count", LongType()),
    ("message", StringType()),
]
_LOG_SCHEMA = StructType([StructField(n, t) for n, t in _LOG_FIELDS])


def log_event(spark, run_id, job, mode, status, **kw):
    row = {"run_id": run_id, "job": job, "mode": mode, "status": status, "event_at": datetime.now(UTC), **kw}
    tup = tuple(row.get(n) for n, _ in _LOG_FIELDS)
    spark.createDataFrame([tup], _LOG_SCHEMA).write.mode("append").saveAsTable(RUN_LOG)


def is_running(spark, job, max_age_hours=3):
    """True kalau ada run `job` berstatus running (tanpa success/failed) dalam max_age_hours terakhir."""
    if not spark.catalog.tableExists(RUN_LOG):
        return False
    n = spark.sql(f"""
        SELECT count(*) FROM {RUN_LOG} s
        WHERE s.job = '{job}' AND s.status = 'running'
          AND s.event_at > current_timestamp() - INTERVAL {int(max_age_hours)} HOURS
          AND NOT EXISTS (SELECT 1 FROM {RUN_LOG} e
                          WHERE e.run_id = s.run_id AND e.status IN ('success', 'failed'))
    """).first()[0]
    return n > 0


def running_job(spark, jobs):
    """Nama job pertama dari `jobs` yang sedang jalan, atau None."""
    return next((j for j in jobs if is_running(spark, j)), None)


def row_counts(spark):
    src = read_source(spark, f"SELECT count(*) AS c FROM {SOURCE_TABLE}").first()["c"]
    dwh = spark.sql(f"SELECT count(*) FROM {TARGET} WHERE _deleted_at IS NULL").first()[0]
    print(f"[row_count] source={src:,} | warehouse(live)={dwh:,} | diff={src - dwh:,}")
    return src, dwh
