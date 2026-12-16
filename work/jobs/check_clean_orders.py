""" (orders): apply the cleaning rules, reconcile, and prove the app clock fix with purchase clicks."""
import argparse
from pyspark.sql import SparkSession, functions as F
from schemas import ORDERS_OLD, ORDERS_NEW, EVENTS_OLD, EVENTS_NEW
from sources import read, order_folders, event_folders, check_contract
from cleaning import (unify_old_orders, unify_new_orders, fix_app_clock, label_orders,
                      unify_old_events, unify_new_events, label_events)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = SparkSession.builder.appName("check_clean_orders").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    old_dirs, new_dirs = order_folders(a.data)
    print("contract OK:", check_contract(ORDERS_OLD, old_dirs) + check_contract(ORDERS_NEW, new_dirs), "files")
    orders = unify_old_orders(read(spark, ORDERS_OLD, old_dirs)).unionByName(
             unify_new_orders(read(spark, ORDERS_NEW, new_dirs)))
    labelled = label_orders(fix_app_clock(orders)).cache()

    print("order lines by outcome:")
    labelled.groupBy("outcome").count().orderBy("outcome").show(truncate=False)
    clean = labelled.filter("outcome = 'clean'")
    print("clean lines by status:")
    clean.groupBy("status").count().orderBy("status").show()
    print("app times adjusted, by channel:")
    clean.groupBy("channel", "ts_adjusted").count().orderBy("channel", "ts_adjusted").show()

    # Proof for F3: after the fix, every order should be seconds after its purchase click.
    e_old, e_new = event_folders(a.data)
    clicks = (label_events(unify_old_events(read(spark, EVENTS_OLD, e_old))
                           .unionByName(unify_new_events(read(spark, EVENTS_NEW, e_new))))
              .filter("outcome = 'clean' AND event_type = 'purchase'")
              .groupBy("order_id").agg(F.min("event_ts").alias("click_ts")))
    gap = F.unix_timestamp("order_ts") - F.unix_timestamp("click_ts")
    print("seconds between purchase click and order time, after the fix:")
    (clean.select("order_id", "channel", "order_ts").distinct().join(clicks, "order_id")
          .groupBy("channel").agg(F.min(gap).alias("min_s"), F.percentile_approx(gap, 0.5).alias("median_s"),
                                  F.max(gap).alias("max_s"), F.count("*").alias("orders"))
          .orderBy("channel").show())
    spark.stop()


if __name__ == "__main__":
    main()