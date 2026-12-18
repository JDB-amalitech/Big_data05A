"""4: promotion-performance table, one row per promotion.
Each promotion is compared with normal weeks (the same weekday and hours, up to BASELINE_WEEKS
earlier weeks) on two windows:
  2h = the promotion's own hours (the spike). Normal windows must not overlap ANY promotion,
       because a flash sale changes the whole store (e.g. FREEGIFT lines in other categories);
  7d = the 7 days around it, 3 days before to 3 days after (also catches customers who wait for
       the sale or buy less afterwards). Normal weeks must not overlap a promotion of the same
       category or an ALL promotion. 'pays' is decided on 7d.
Revenue = delivered lines, net of the corrected discount. Pending lines (month-end exports, F6)
are counted at the settle rate measured on the Nov 2025 re-export; 'certain' says whether the
verdict holds even if no pending line or every pending line settles. FREEGIFT lines (price 0)
are not sales. The bulk buyer is excluded (F10). Promotion times are Ghana local time = UTC.
Every window used is stored in lake.kk.promo_windows. Re-running gives the same result."""
import argparse

from pyspark.sql import SparkSession, functions as F

from cleaning import HISTORY_START
from schemas import PROMOTIONS, PRODUCTS

BULK_BUYER_ID = 100001   # F10: one customer buying in bulk distorts category sales
FREE_GIFT = "FREEGIFT"   # price-0 gift lines added during flash sales: not sales
BASELINE_WEEKS = 4       # normal = the same window 1..4 weeks earlier
ALL = "ALL"              # promotions on every category
METRICS = ["orders", "units", "gross_ghs", "discount_ghs", "net_ghs",
           "pending_lines", "pending_net_ghs", "views"]


def settle_rate(spark):
    """Share of lines pending in the first Nov 2025 export that the re-export shows as delivered."""
    first = (spark.table("lake.kk_audit.rejected_rows")
             .filter("source = 'order_lines' AND outcome LIKE 'superseded%'")
             .select(F.get_json_object("row_json", "$.order_id").alias("order_id"),
                     F.get_json_object("row_json", "$.line_no").cast("int").alias("line_no"),
                     F.get_json_object("row_json", "$.status").alias("first_status"))
             .filter("first_status = 'pending'"))
    final = spark.table("lake.kk.order_lines").select("order_id", "line_no", "status")
    r = (first.join(final, ["order_id", "line_no"])
              .agg(F.count("*").alias("n"), F.avg(F.when(F.col("status") == "delivered", 1).otherwise(0)).alias("rate"))
              .first())
    if not r["n"]:
        raise SystemExit("no re-exported pending lines found: cannot measure the settle rate")
    print(f"settle rate: {r['rate']:.3f} of {r['n']} lines pending in the first Nov 2025 export were delivered")
    return float(r["rate"])


def hourly(spark, products):
    """Sales and views per category per hour (about 90k rows for the whole history)."""
    cat = F.broadcast(products.select("product_id", "category"))
    sale = F.col("promo_code").isNull() | (F.col("promo_code") != FREE_GIFT)
    delivered = (F.col("status") == "delivered") & sale
    pending = (F.col("status") == "pending") & sale
    gross = F.col("unit_price_ghs") * F.col("quantity")
    net = gross - F.col("discount_ghs")
    lines = (spark.table("lake.kk.order_lines")
             .filter(F.col("customer_id").isNull() | (F.col("customer_id") != BULK_BUYER_ID))
             .join(cat, "product_id")
             .groupBy("category", F.date_trunc("hour", "order_ts").alias("hour"))
             .agg(F.countDistinct(F.when(delivered, F.col("order_id"))).alias("orders"),
                  F.sum(F.when(delivered, F.col("quantity"))).alias("units"),
                  F.sum(F.when(delivered, gross)).alias("gross_ghs"),
                  F.sum(F.when(delivered, F.col("discount_ghs"))).alias("discount_ghs"),
                  F.sum(F.when(delivered, net)).alias("net_ghs"),
                  F.sum(F.when(pending, 1).otherwise(0)).alias("pending_lines"),
                  F.sum(F.when(pending, net)).alias("pending_net_ghs")))
    views = (spark.table("lake.kk.events").filter("event_type = 'view'")
             .join(cat, "product_id")
             .groupBy("category", F.date_trunc("hour", "event_ts").alias("hour"))
             .agg(F.count("*").alias("views")))
    return lines.join(views, ["category", "hour"], "full").withColumnRenamed("category", "h_category")


def windows(promos, kind):
    """The promotion window (week_back 0) and its normal windows 1..BASELINE_WEEKS weeks earlier.
    Normal windows before the history or overlapping a promotion (see module docstring) are dropped."""
    if kind == "2h":
        s, e = F.col("starts_at_local"), F.col("ends_at_local")
    else:   # 7d: from 3 days before the promotion day to 3 days after it
        s = F.expr("date_trunc('DAY', starts_at_local) - INTERVAL 3 DAYS")
        e = F.expr("date_trunc('DAY', starts_at_local) + INTERVAL 4 DAYS")
    p = promos.select("promo_code", "category", s.alias("w_start"), e.alias("w_end"))
    shifted = (p.withColumn("week_back", F.explode(F.sequence(F.lit(0), F.lit(BASELINE_WEEKS))))
                .withColumn("w_start", F.expr("w_start - make_interval(0, 0, week_back)"))
                .withColumn("w_end", F.expr("w_end - make_interval(0, 0, week_back)")))
    o = promos.select(F.col("category").alias("o_cat"),
                      F.col("starts_at_local").alias("o_start"), F.col("ends_at_local").alias("o_end"))
    overlaps = (F.col("w_start") < F.col("o_end")) & (F.col("w_end") > F.col("o_start"))
    if kind == "7d":
        overlaps = overlaps & ((F.col("category") == F.col("o_cat"))
                               | (F.col("category") == ALL) | (F.col("o_cat") == ALL))
    baseline = (shifted.filter((F.col("week_back") > 0) & (F.col("w_start") >= HISTORY_START))
                       .join(F.broadcast(o), overlaps, "left_anti"))
    return shifted.filter("week_back = 0").unionByName(baseline).withColumn("kind", F.lit(kind))


def window_metrics(w, h):
    """Sum the hourly figures inside every window. Left join: a window with no sales counts as 0."""
    in_window = ((F.col("hour") >= F.col("w_start")) & (F.col("hour") < F.col("w_end"))
                 & ((F.col("category") == ALL) | (F.col("category") == F.col("h_category"))))
    return (w.join(h, in_window, "left")
             .groupBy("kind", "promo_code", "week_back", "category", "w_start", "w_end")
             .agg(*[F.coalesce(F.sum(c), F.lit(0)).alias(c) for c in METRICS]))


def side(m, kind, rate):
    """One window kind as columns: the promotion, the average normal week, and the uplift as
    expected (pending counted at the settle rate), lowest (no pending settles in the promotion,
    all in the normal weeks) and highest (the reverse)."""
    k = m.filter(F.col("kind") == kind)
    during = k.filter("week_back = 0").select("promo_code", *[F.col(c).alias(f"{c}_{kind}") for c in METRICS])
    base = (k.filter("week_back > 0").groupBy("promo_code")
             .agg(F.count("*").alias(f"baseline_weeks_{kind}"),
                  *[F.avg(c).alias(f"baseline_{c}_{kind}")
                    for c in ["orders", "units", "net_ghs", "pending_net_ghs", "views"]]))
    net, pend = F.col(f"net_ghs_{kind}"), F.col(f"pending_net_ghs_{kind}")
    b_net, b_pend = F.col(f"baseline_net_ghs_{kind}"), F.col(f"baseline_pending_net_ghs_{kind}")
    expected = (net + pend * rate) - (b_net + b_pend * rate)
    return (during.join(base, "promo_code", "left")
                  .withColumn(f"net_uplift_ghs_{kind}", F.round(expected, 2).cast("decimal(18,2)"))
                  .withColumn(f"net_uplift_low_ghs_{kind}", F.round(net - (b_net + b_pend), 2).cast("decimal(18,2)"))
                  .withColumn(f"net_uplift_high_ghs_{kind}", F.round((net + pend) - b_net, 2).cast("decimal(18,2)"))
                  .withColumn(f"net_uplift_pct_{kind}",   # null when the normal weeks earned 0
                              F.round(F.try_divide(expected * 100, b_net + b_pend * rate), 1)))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("build_promo_performance")
             .config("spark.sql.session.timeZone", "UTC")     # Ghana local time = UTC
             .config("spark.sql.shuffle.partitions", "16")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    promos = spark.read.csv(f"{a.data}/reference/promotions.csv", header=True, schema=PROMOTIONS,
                            enforceSchema=False, mode="FAILFAST", timestampFormat="yyyy-MM-dd HH:mm")
    products = spark.read.schema(PRODUCTS).parquet(f"{a.data}/reference/products.parquet")
    print("promotions:", promos.count(), "| products:", products.count())
    rate = settle_rate(spark)

    h = hourly(spark, products).cache()
    m = window_metrics(windows(promos, "2h").unionByName(windows(promos, "7d")), h).cache()
    m.writeTo("lake.kk.promo_windows").using("iceberg").createOrReplace()   # every window used, for checking

    result = (promos.join(side(m, "2h", rate), "promo_code").join(side(m, "7d", rate), "promo_code")
              .withColumn("pays", F.when(F.col("baseline_weeks_7d").isNull(), "no baseline")
                                   .when(F.col("net_uplift_ghs_7d") > 0, "yes")
                                   .otherwise("no"))
              .withColumn("certain", (F.col("net_uplift_low_ghs_7d") > 0) | (F.col("net_uplift_high_ghs_7d") <= 0))
              .withColumn("settle_rate", F.lit(round(rate, 3)))
              .orderBy("starts_at_local"))
    result.writeTo("lake.kk.promo_performance").using("iceberg").createOrReplace()

    t = spark.table("lake.kk.promo_performance")
    print("rows:", t.count())
    t.groupBy("pays", "certain").count().orderBy("pays", "certain").show()
    t.agg(F.sum("discount_ghs_7d").alias("discount_ghs_7d"),
          F.sum("net_uplift_ghs_2h").alias("net_uplift_ghs_2h"),
          F.sum("net_uplift_ghs_7d").alias("net_uplift_ghs_7d")).show()
    m.unpersist()
    h.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()