"""Improvement beyond the brief: an automatic health check of the curated lake.
Checks rules every correct lake must follow (not fixed numbers, so it stays valid as months are
added) and exits with code 1 if any rule fails, so it can run after every job or on a schedule."""
import argparse
import sys

from pyspark.sql import SparkSession, functions as F

from cleaning import HISTORY_START, HISTORY_END
from ingest_month import label_corrections, months

KNOWN_OUTCOMES = ["duplicate", "conflict: same id, different content", "outside history range",
                  "rejected: unknown event type", "superseded by later export",
                  "rejected: missing key", "rejected: unknown status", "rejected: unreadable customer_id",
                  "duplicate correction", "orphan correction: no such order line",
                  "superseded by later correction", "conflict: different corrections on the same day",
                  "rejected: missing key or value"]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("check_health")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    ev, ol = spark.table("lake.kk.events"), spark.table("lake.kk.order_lines")
    q = spark.table("lake.kk_audit.rejected_rows")
    want = set(months(HISTORY_START[:7], "2026-09"))
    results = []

    def check(name, ok, detail):
        results.append((name, ok, detail))

    n, d = ev.count(), ev.select("event_id").distinct().count()
    check("no duplicate events", n == d, f"{n} rows, {d} distinct event_id")
    n, d = ol.count(), ol.select("order_id", "line_no").distinct().count()
    check("no duplicate order lines", n == d, f"{n} rows, {d} distinct (order_id, line_no)")
    out = ev.filter((F.col("event_ts") < HISTORY_START) | (F.col("event_ts") >= HISTORY_END)).count()
    check("no events outside the history", out == 0, f"{out} outside {HISTORY_START} .. {HISTORY_END}")
    for name, df, col in [("events", ev, "event_ts"), ("order_lines", ol, "order_ts")]:
        have = {r[0] for r in df.select(F.date_format(col, "yyyy-MM")).distinct().collect()}
        check(f"every month present in {name}", want <= have, f"missing: {sorted(want - have) or 'none'}")
    bad = ol.filter(F.col("correction_reason").isNotNull() & F.col("discount_ghs_recorded").isNull()).count()
    check("corrected lines keep the exported discount", bad == 0, f"{bad} corrected lines without it")
    expected = label_corrections(spark, a.data).filter("outcome = 'clean'").count()
    corrected = ol.filter(F.col("correction_reason").isNotNull()).count()
    check("corrected lines = valid corrections", corrected == expected, f"{corrected} corrected, {expected} valid")
    unknown = q.filter(~F.col("outcome").isin(KNOWN_OUTCOMES)).count()
    check("every quarantined row has a known reason", unknown == 0, f"{unknown} with an unknown reason")

    for name, ok, detail in results:
        print(f"{'PASS' if ok else 'FAIL'}  {name}: {detail}")
    failed = sum(not ok for _, ok, _ in results)
    print(f"{len(results) - failed} of {len(results)} checks passed")
    spark.stop()
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()