"""3a: read every raw export with an explicit schema and count rows per source."""
import argparse, glob
from pyspark.sql import SparkSession
from schemas import EVENTS_OLD, EVENTS_NEW, ORDERS_OLD, ORDERS_NEW

ORDERS_NEW_FROM = "export_date=2025-08-02"     # F9: orders switch format with this export

def read(spark, schema, folders):
    # recursiveFileLookup: read the files inside the folders, without guessing columns from folder names
    return spark.read.schema(schema).option("recursiveFileLookup", "true").parquet(*folders)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("read_raw_check").config("spark.sql.session.timeZone", "UTC").getOrCreate()

    old_ev = sorted(glob.glob(f"{a.data}/clickstream/year=*"))
    new_ev = sorted(glob.glob(f"{a.data}/clickstream/ingest_date=*"))
    exports = sorted(glob.glob(f"{a.data}/orders/export_date=*"))
    old_or = [e for e in exports if e.split("/")[-1] < ORDERS_NEW_FROM]
    new_or = [e for e in exports if e.split("/")[-1] >= ORDERS_NEW_FROM]

    counts = {"events old": read(spark, EVENTS_OLD, old_ev).count(),
              "events new": read(spark, EVENTS_NEW, new_ev).count(),
              "orders old": read(spark, ORDERS_OLD, old_or).count(),
              "orders new": read(spark, ORDERS_NEW, new_or).count()}
    for k, v in counts.items():
        print(f"{k:<11} {v:>12,}")
    print(f"{'events all':<11} {counts['events old'] + counts['events new']:>12,}")
    print(f"{'orders all':<11} {counts['orders old'] + counts['orders new']:>12,}")
    spark.stop()

if __name__ == "__main__":
    main()