"""Is Spark justified? The same events-cleaning job as duckdb_events.py, in Spark, reusing the
pipeline's own functions (work/jobs). Reads every raw clickstream file with the explicit schemas,
labels each row, writes clean events to plain Parquet (experiment output, not the curated lake)
and prints the outcome counts. The labelled rows are kept on disk once, like DuckDB's table."""
import argparse
import datetime as dt
import sys
import time

sys.path.insert(0, "/home/jovyan/work/jobs")   # the pipeline's modules

from pyspark import StorageLevel  # noqa: E402
from pyspark.sql import SparkSession, functions as F  # noqa: E402

from cleaning import HISTORY_START, HISTORY_END, label_events, unify_new_events, unify_old_events  # noqa: E402
from schemas import EVENTS_NEW, EVENTS_OLD  # noqa: E402
from sources import event_folders_for_month, read  # noqa: E402


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    ap.add_argument("--out", default="/home/jovyan/lake/experiments/spark_events")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("spark_events_experiment")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    t0 = time.time()
    e_old, e_new = event_folders_for_month(a.data, dt.date.fromisoformat(HISTORY_START),
                                           dt.date.fromisoformat(HISTORY_END),
                                           include_before=True, include_after=True)
    events = unify_old_events(read(spark, EVENTS_OLD, e_old)).unionByName(unify_new_events(read(spark, EVENTS_NEW, e_new)))
    lab = label_events(events).persist(StorageLevel.DISK_ONLY)
    counts = {r["outcome"]: r["count"] for r in lab.groupBy("outcome").count().collect()}
    t1 = time.time()
    print(f"read + label: {t1 - t0:.1f} s")
    for k, v in sorted(counts.items(), key=lambda kv: -kv[1]):
        print(f"  {k}: {v}")
    print("  raw rows:", sum(counts.values()))

    (lab.filter("outcome = 'clean'").drop("outcome")
        .withColumn("month", F.date_format("event_ts", "yyyy-MM"))
        .write.mode("overwrite").option("compression", "zstd").partitionBy("month").parquet(a.out))
    t2 = time.time()
    print(f"write clean Parquet: {t2 - t1:.1f} s")
    print(f"TOTAL: {t2 - t0:.1f} s")
    lab.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()