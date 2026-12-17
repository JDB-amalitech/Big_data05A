"""Table maintenance (brief: table-maintenance job). Safe to re-run.
1. compact small files  2. expire old snapshots  3. remove orphan files.
Do not run while an ingest or rebuild job is writing."""
import argparse
import datetime as dt

from pyspark.sql import SparkSession

TABLES = ["lake.kk.events", "lake.kk.order_lines", "lake.kk_audit.rejected_rows"]
ORPHAN_AGE_DAYS = 3   # younger files may belong to a write that is still running


def stats(spark, table):
    """Live files, live MB and snapshot count of one table."""
    f = spark.sql(f"SELECT count(*) AS n, coalesce(sum(file_size_in_bytes), 0) AS b FROM {table}.files").first()
    s = spark.sql(f"SELECT count(*) AS n FROM {table}.snapshots").first()
    return f["n"], f["b"] / 1e6, s["n"]


def utc_days_ago(days):
    return (dt.datetime.now(dt.timezone.utc) - dt.timedelta(days=days)).strftime("%Y-%m-%d %H:%M:%S")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--keep-days", type=int, default=7, help="expire snapshots older than this many days")
    ap.add_argument("--retain-last", type=int, default=5, help="always keep at least this many snapshots")
    a = ap.parse_args()

    spark = (SparkSession.builder
             .appName("maintain_tables")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    for t in TABLES:
        before = stats(spark, t)
        c = spark.sql(f"CALL lake.system.rewrite_data_files(table => '{t}')").first()
        e = spark.sql(f"CALL lake.system.expire_snapshots(table => '{t}', "
                      f"older_than => TIMESTAMP '{utc_days_ago(a.keep_days)}', retain_last => {a.retain_last})").first()
        o = spark.sql(f"CALL lake.system.remove_orphan_files(table => '{t}', "
                      f"older_than => TIMESTAMP '{utc_days_ago(ORPHAN_AGE_DAYS)}')").count()
        after = stats(spark, t)
        print(f"{t}: live files {before[0]} -> {after[0]}, live MB {before[1]:.1f} -> {after[1]:.1f}, "
              f"snapshots {before[2]} -> {after[2]}")
        print(f"  compaction: {c['rewritten_data_files_count']} files rewritten into {c['added_data_files_count']}")
        print(f"  expired: {e['deleted_data_files_count']} data files, {e['deleted_manifest_files_count']} manifests deleted")
        print(f"  orphan files removed: {o}")
    spark.stop()


if __name__ == "__main__":
    main()