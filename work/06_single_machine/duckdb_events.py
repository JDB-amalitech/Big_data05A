"""Is Spark justified? The events-cleaning step in DuckDB on one machine, with the same rules as
the Spark pipeline (work/jobs/cleaning.py: event_name, unify_old_events, unify_new_events,
label_events). Run inside the spark container (4 CPUs, 6 GB, limits unchanged). Reads every raw
clickstream file with explicit casts, labels each row, writes clean events to plain Parquet
(experiment output, not the curated lake) and prints the outcome counts, which must match Spark's.
The DuckDB database is a temporary file, removed on every exit path."""
import argparse
import os
import time

import duckdb

HISTORY_START, HISTORY_END = "2024-10-01", "2026-10-01"   # same as work/jobs/cleaning.py
MEMORY_LIMIT = "5GB"     # below the container's 6 GB, leaving room for Python and the OS
THREADS = 4              # the container's CPUs

EVENT_TYPE = """CASE WHEN et_raw IN ('page_view', 'view') THEN 'view'
                     WHEN et_raw IN ('cart_add', 'add_to_cart') THEN 'cart_add'
                     WHEN et_raw IN ('search', 'wishlist', 'purchase') THEN et_raw END"""


def sources(data):
    """Both raw layouts, unified to the curated columns with explicit casts (the schema contract:
    a missing column or an impossible cast stops the run)."""
    old = f"""
        SELECT CAST(event_id AS VARCHAR) AS event_id, CAST(session_id AS VARCHAR) AS session_id,
               CAST(customer_id AS BIGINT) AS customer_id, CAST(product_id AS INTEGER) AS product_id,
               {EVENT_TYPE} AS event_type, CAST(et_raw AS VARCHAR) AS event_type_raw,
               CAST(event_ts AS TIMESTAMP) AS event_ts,                    -- no zone: already UTC (= Ghana)
               CAST(price_ghs AS DECIMAL(12,2)) AS price_ghs,
               device, city, referrer, order_id, CAST(NULL AS VARCHAR) AS app_version,
               'old' AS platform, filename AS source_file
        FROM (SELECT *, event_type AS et_raw
              FROM read_parquet('{data}/clickstream/year=*/month=*/*.parquet', filename=true, hive_partitioning=false))"""
    new = f"""
        SELECT CAST(event_id AS VARCHAR) AS event_id, CAST(session_id AS VARCHAR) AS session_id,
               CAST(CASE WHEN customer_id = 0 THEN NULL ELSE customer_id END AS BIGINT) AS customer_id,  -- 0 = anonymous
               CAST(product_id AS INTEGER) AS product_id,
               {EVENT_TYPE} AS event_type, CAST(et_raw AS VARCHAR) AS event_type_raw,
               CAST(event_ts AS TIMESTAMP) AS event_ts,                    -- zoned -> UTC (session TimeZone)
               CAST(price_pesewas / 100 AS DECIMAL(12,2)) AS price_ghs,    -- pesewas -> cedis
               device, city, referrer, order_id, CAST(app_version AS VARCHAR) AS app_version,
               'new' AS platform, filename AS source_file
        FROM (SELECT *, event_type AS et_raw
              FROM read_parquet('{data}/clickstream/ingest_date=*/*.parquet', filename=true, hive_partitioning=false))"""
    return f"({old}) UNION ALL BY NAME ({new})"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    ap.add_argument("--out", default="/home/jovyan/lake/experiments/duckdb_events")
    a = ap.parse_args()
    os.makedirs(os.path.dirname(a.out), exist_ok=True)     # parent folder for the experiment output

    db = f"/tmp/kk_duckdb_{os.getpid()}.duckdb"           # unique per run
    con = duckdb.connect(db)
    try:
        con.execute(f"SET threads = {THREADS}; SET memory_limit = '{MEMORY_LIMIT}'; SET TimeZone = 'UTC';"
                    "SET preserve_insertion_order = false; SET temp_directory = '/tmp/kk_duckdb_spill';")
        t0 = time.time()
        con.execute(f"""
            CREATE TABLE labelled AS
            SELECT * EXCLUDE (h, copy_no, h_min, h_max),
                   CASE WHEN event_type IS NULL THEN 'rejected: unknown event type'
                        WHEN copy_no > 1 AND h_min <> h_max THEN 'conflict: same id, different content'
                        WHEN copy_no > 1 THEN 'duplicate'
                        WHEN event_ts < TIMESTAMP '{HISTORY_START}' OR event_ts >= TIMESTAMP '{HISTORY_END}'
                             THEN 'outside history range'
                        ELSE 'clean' END AS outcome
            FROM (SELECT *, row_number() OVER w AS copy_no, min(h) OVER w_all AS h_min, max(h) OVER w_all AS h_max
                  FROM (SELECT *, hash(event_type_raw, event_ts, customer_id, product_id, price_ghs) AS h
                        FROM {sources(a.data)})
                  WINDOW w AS (PARTITION BY event_id ORDER BY source_file), w_all AS (PARTITION BY event_id))""")
        t1 = time.time()
        print(f"read + label: {t1 - t0:.1f} s")
        for outcome, n in con.execute("SELECT outcome, count(*) FROM labelled GROUP BY 1 ORDER BY 2 DESC").fetchall():
            print(f"  {outcome}: {n}")
        print("  raw rows:", con.execute("SELECT count(*) FROM labelled").fetchone()[0])

        con.execute(f"""
            COPY (SELECT * EXCLUDE (outcome), strftime(event_ts, '%Y-%m') AS month
                  FROM labelled WHERE outcome = 'clean')
            TO '{a.out}' (FORMAT parquet, COMPRESSION zstd, PARTITION_BY (month), OVERWRITE true)""")
        t2 = time.time()
        print(f"write clean Parquet: {t2 - t1:.1f} s")
        print(f"TOTAL: {t2 - t0:.1f} s")
    finally:
        con.close()
        for f in (db, db + ".wal"):
            if os.path.exists(f):
                os.remove(f)


if __name__ == "__main__":
    main()