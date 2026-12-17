"""3d: rebuild every month of the curated tables, using the same code as the single-month job,
then reconcile: raw rows = clean rows + quarantined rows.
Months are read and labelled in passes of --months-per-pass (default 3) and written month by
month, so fixed costs are paid once per pass. See runtime_report.md."""
import argparse
import time

from pyspark.sql import SparkSession

from ingest_month import months, process_months

FIRST_MONTH, LAST_MONTH = "2024-10", "2026-09"     # the history in the brief: Oct 2024 – Sep 2026


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    ap.add_argument("--months-per-pass", type=int, default=3,
                    help="months read and labelled together (1 = one month at a time)")
    a = ap.parse_args()
    spark = (SparkSession.builder
             .appName("rebuild_all")
             .config("spark.sql.session.timeZone", "UTC")     # cut days/months in UTC (= Ghana time)
             .config("spark.sql.shuffle.partitions", "16")   # tuned: 4 cores x 4, see runtime_report.md
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    all_months = list(months(FIRST_MONTH, LAST_MONTH))
    k = a.months_per_pass
    t0 = time.time()
    for i in range(0, len(all_months), k):
        batch = all_months[i:i + k]
        t = time.time()
        process_months(spark, a.data, batch[0], batch[-1])
        print(f"{batch[0]}..{batch[-1]}: {time.time() - t:.1f} s")
    print(f"FULL REBUILD ({k} months per pass): {time.time() - t0:.1f} s")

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