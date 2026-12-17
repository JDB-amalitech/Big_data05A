"""3d: rebuild every month of the curated tables, using the same code as the single-month job,
then reconcile: raw rows = clean rows + quarantined rows."""
import argparse
import datetime as dt
import time
from pyspark.sql import SparkSession
from ingest_month import process_month

FIRST_MONTH, LAST_MONTH = "2024-10", "2026-09"     # the history in the brief: Oct 2024 – Sep 2026


def months(first, last):
    d = dt.date.fromisoformat(first + "-01")
    while d.strftime("%Y-%m") <= last:
        yield d.strftime("%Y-%m")
        d = (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder
             .appName("rebuild_all")
             .config("spark.sql.session.timeZone", "UTC")     # cut days/months in UTC (= Ghana time)
             .config("spark.sql.shuffle.partitions", "16")   # tuned: 4 cores x 4, see runtime_report.md
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    for m in months(FIRST_MONTH, LAST_MONTH):
        t = time.time()
        process_month(spark, a.data, m)
        print(f"{m}: {time.time() - t:.1f} s")
    print(f"FULL REBUILD: {time.time() - t0:.1f} s")

    spark.sql("""
        SELECT 'events' AS source,
               (SELECT count(*) FROM lake.kk.events) AS clean,
               (SELECT count(*) FROM lake.kk_audit.rejected_rows WHERE source = 'events') AS quarantined
        UNION ALL
        SELECT 'order_lines',
               (SELECT count(*) FROM lake.kk.order_lines),
               (SELECT count(*) FROM lake.kk_audit.rejected_rows WHERE source = 'order_lines')
    """).selectExpr("*", "clean + quarantined AS raw_total").show()
    spark.stop()


if __name__ == "__main__":
    main()