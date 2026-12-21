# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# dependencies = [
#   "pg8000",
# ]
# ///
# MAGIC %pip install pg8000

# COMMAND ----------

# MAGIC %run ./common

# COMMAND ----------

import types
c = types.SimpleNamespace(**{k: v for k, v in globals().items() if not k.startswith("__")})

# COMMAND ----------

import argparse

TBL = c.SOURCE_TABLE
BARE = TBL.split(".")[-1]

DDL = f"""
CREATE TABLE IF NOT EXISTS {TBL} (
    id           bigserial PRIMARY KEY,
    title        text        NOT NULL,
    content      text,
    published_at timestamptz NOT NULL,
    author_id    integer     NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    deleted_at   timestamptz
)
"""

INSERT_SQL = f"""
INSERT INTO {TBL} (title, content, published_at, author_id, created_at, updated_at, deleted_at)
SELECT 'Artikel ' || g || ' ' || left(md5(g::text), 12),
       md5(g::text) || md5((g * 7)::text) || md5((g * 13)::text),
       p, 1 + (r_author * 5000)::int, p, COALESCE(d, p), d
FROM (
    SELECT g, p, r_author,
           CASE WHEN r_del < 0.01 THEN LEAST(p + interval '1 day', now()) END AS d
    FROM (
        SELECT g,
               TIMESTAMPTZ '2016-01-01 00:00:00+00'
                 + random() * (now() - TIMESTAMPTZ '2016-01-01 00:00:00+00') AS p,
               random() AS r_author,
               random() AS r_del
        FROM generate_series(%s::bigint, %s::bigint) AS g
        OFFSET 0
    ) a
) b
"""

TRIGGER_SQL = [
    """CREATE OR REPLACE FUNCTION public.kumparan_set_updated_at() RETURNS trigger AS $$
       BEGIN NEW.updated_at = now(); RETURN NEW; END $$ LANGUAGE plpgsql""",
    f"DROP TRIGGER IF EXISTS trg_{BARE}_updated_at ON {TBL}",
    f"""CREATE TRIGGER trg_{BARE}_updated_at BEFORE UPDATE ON {TBL}
        FOR EACH ROW EXECUTE FUNCTION public.kumparan_set_updated_at()""",
]


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--batch", type=int, default=100_000)
    ap.add_argument("--reset", action="store_true", help="TRUNCATE tabel source dulu")
    ap.add_argument("--post-only", action="store_true", help="lewati insert, hanya index + trigger + ANALYZE (resume)")
    args = ap.parse_args(argv)

    conn = c.pg_connect(timeout=None)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("SET statement_timeout = 0")
    cur.execute(DDL)

    if args.post_only:
        args.rows = 0
    elif args.reset:
        cur.execute(f"TRUNCATE {TBL} RESTART IDENTITY")
    else:
        cur.execute(f"SELECT count(*) FROM {TBL}")
        if cur.fetchone()[0] > 0:
            raise SystemExit(f"{TBL} sudah berisi data. Pakai --reset kalau mau isi ulang.")

    for i in range(0, args.rows, args.batch):
        lo, hi = i + 1, min(i + args.batch, args.rows)
        cur.execute(INSERT_SQL, (lo, hi))
        print(f"inserted {hi:,}/{args.rows:,}")

    cur.execute(f"CREATE INDEX IF NOT EXISTS ix_{BARE}_updated_at ON {TBL} (updated_at)")
    cur.execute(f"CREATE INDEX IF NOT EXISTS ix_{BARE}_published_at ON {TBL} (published_at)")
    for stmt in TRIGGER_SQL:
        cur.execute(stmt)
    cur.execute(f"ANALYZE {TBL}")

    cur.execute(f"""SELECT count(*), min(published_at), max(published_at),
                           count(*) FILTER (WHERE deleted_at IS NOT NULL),
                           pg_size_pretty(pg_total_relation_size('{TBL}'))
                    FROM {TBL}""")
    n, mn, mx, soft, size = cur.fetchone()
    print(f"DONE rows={n:,} published_at={mn:%Y-%m-%d}..{mx:%Y-%m-%d} soft_deleted={soft:,} size={size}")
    cur.close()
    conn.close()

# COMMAND ----------

dbutils.widgets.text("rows", "1000000")
dbutils.widgets.text("batch", "1000000")
dbutils.widgets.dropdown("reset", "true", ["true", "false"])
dbutils.widgets.dropdown("post_only", "false", ["true", "false"])  
_argv = ["--rows", dbutils.widgets.get("rows"), "--batch", dbutils.widgets.get("batch")]
if dbutils.widgets.get("post_only") == "true":
    _argv.append("--post-only")
elif dbutils.widgets.get("reset") == "true":
    _argv.append("--reset")
main(_argv)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count (*) FROM kumparan.bronze.articles 
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT count(*) FROM kumparan.bronze._stage_articles 
# MAGIC
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT event_at, run_id, job, mode, status, rows_inserted, rows_updated, rows_deleted, src_count, dwh_count FROM kumparan.bronze._run_log ORDER BY event_at DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bronze' AS layer, id, title, published_at FROM kumparan.bronze.articles WHERE title LIKE 'Artikel tes baru 21:00'
# MAGIC UNION ALL
# MAGIC SELECT 'silver', id, title, published_at FROM kumparan.silver.articles WHERE title LIKE 'Artikel tes baru 21:00';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS total_rows, COUNT(DISTINCT id) AS distinct_ids,
# MAGIC        COUNT(*) - COUNT(DISTINCT id) AS duplicate_rows
# MAGIC FROM kumparan.bronze.articles;
