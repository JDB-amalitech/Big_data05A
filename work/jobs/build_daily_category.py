"""Mid-lab change: the last 90 days of sales and views, by day and category.
'Last 90 days' = the 90 days ending on the last day of the history (30 Sep 2026), fixed so the
result is reproducible. Same rules as the promotion table: delivered lines net of the corrected
discount; FREEGIFT lines are not sales; the bulk buyer is excluded; pending lines are counted
separately. The events table is partitioned by day for these months (partition evolution), so
only the needed daily files are read. Rebuilds the table each run, so a re-run gives the same result."""
import argparse
import datetime as dt

from pyspark.sql import SparkSession, functions as F

from build_promo_performance import BULK_BUYER_ID, FREE_GIFT
from cleaning import HISTORY_END
from schemas import PRODUCTS

DAYS = 90


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("build_daily_category")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    end = dt.date.fromisoformat(HISTORY_END)               # 2026-10-01, excluded
    first = end - dt.timedelta(days=DAYS)                  # 2026-07-03, included
    print(f"window: {first} to {end - dt.timedelta(days=1)} ({DAYS} days)")
    in_range = lambda c: (F.col(c) >= F.lit(str(first)).cast("timestamp")) & (F.col(c) < F.lit(str(end)).cast("timestamp"))

    products = spark.read.schema(PRODUCTS).parquet(f"{a.data}/reference/products.parquet")
    cat = F.broadcast(products.select("product_id", "category"))
    sale = F.col("promo_code").isNull() | (F.col("promo_code") != FREE_GIFT)
    delivered = (F.col("status") == "delivered") & sale
    gross = F.col("unit_price_ghs") * F.col("quantity")

    lines = (spark.table("lake.kk.order_lines").filter(in_range("order_ts"))
             .filter(F.col("customer_id").isNull() | (F.col("customer_id") != BULK_BUYER_ID))
             .join(cat, "product_id")
             .groupBy(F.to_date("order_ts").alias("day"), "category")
             .agg(F.countDistinct(F.when(delivered, F.col("order_id"))).alias("orders"),
                  F.sum(F.when(delivered, F.col("quantity"))).alias("units"),
                  F.sum(F.when(delivered, gross)).alias("gross_ghs"),
                  F.sum(F.when(delivered, F.col("discount_ghs"))).alias("discount_ghs"),
                  F.sum(F.when(delivered, gross - F.col("discount_ghs"))).alias("net_ghs"),
                  F.sum(F.when((F.col("status") == "pending") & sale, 1).otherwise(0)).alias("pending_lines")))
    views = (spark.table("lake.kk.events").filter(in_range("event_ts") & (F.col("event_type") == "view"))
             .join(cat, "product_id")
             .groupBy(F.to_date("event_ts").alias("day"), "category")
             .agg(F.count("*").alias("views")))
    metrics = ["views", "orders", "units", "gross_ghs", "discount_ghs", "net_ghs", "pending_lines"]
    result = (views.join(lines, ["day", "category"], "full")
              .select("day", "category", *[F.coalesce(F.col(c), F.lit(0)).alias(c) for c in metrics])
              .withColumn("as_of", F.lit(str(end - dt.timedelta(days=1))).cast("date"))
              .orderBy("day", "category"))
    result.writeTo("lake.kk.daily_category_90d").using("iceberg").createOrReplace()

    t = spark.table("lake.kk.daily_category_90d")
    print("rows:", t.count(), "| days:", t.select("day").distinct().count(),
          "| categories:", t.select("category").distinct().count())
    t.groupBy("category").agg(F.sum("views").alias("views"), F.sum("orders").alias("orders"),
                              F.sum("net_ghs").alias("net_ghs")).orderBy(F.desc("net_ghs")).show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()