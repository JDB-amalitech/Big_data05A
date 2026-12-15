"""3b (events): apply the cleaning rules and reconcile: raw rows = clean + removed."""
import argparse
from pyspark.sql import SparkSession
from schemas import EVENTS_OLD, EVENTS_NEW
from sources import read, event_folders, check_contract
from cleaning import unify_old_events, unify_new_events, label_events

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("check_clean_events").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    old_dirs, new_dirs = event_folders(a.data)
    print("contract OK:", check_contract(EVENTS_OLD, old_dirs) + check_contract(EVENTS_NEW, new_dirs), "files")

    events = unify_old_events(read(spark, EVENTS_OLD, old_dirs)).unionByName(
             unify_new_events(read(spark, EVENTS_NEW, new_dirs)))
    labelled = label_events(events).cache()

    print("rows by outcome:")
    labelled.groupBy("outcome").count().orderBy("outcome").show(truncate=False)
    clean = labelled.filter("outcome = 'clean'")
    print("clean rows by event type and platform:")
    clean.groupBy("event_type", "platform").count().orderBy("event_type", "platform").show()
    print("anonymous (customer_id empty) by platform:")
    clean.groupBy("platform").agg({"customer_id": "count", "*": "count"}).show()
    spark.stop()

if __name__ == "__main__":
    main()