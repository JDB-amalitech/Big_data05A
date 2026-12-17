"""Cleaning rules from data_findings.md, using built-in Spark functions only (no UDFs)."""
from pyspark.sql import Window, functions as F


def event_name():
    """F1: one name per event type; anything unknown becomes NULL (rejected and counted)."""
    t = F.col("event_type")
    return (F.when(t.isin("page_view", "view"), "view")
             .when(t.isin("cart_add", "add_to_cart"), "cart_add")
             .when(t.isin("search", "wishlist", "purchase"), t))

def unify_old_events(df):
    return df.select("event_id", "session_id", "customer_id", "product_id",
                     event_name().alias("event_type"), F.col("event_type").alias("event_type_raw"),
                     F.col("event_ts").cast("timestamp").alias("event_ts"),            # no zone -> UTC (Ghana is UTC+0)
                     F.col("price_ghs").cast("decimal(12,2)").alias("price_ghs"),
                     "device", "city", "referrer", "order_id",
                     F.lit(None).cast("string").alias("app_version"),
                     F.lit("old").alias("platform"), "source_file")

def unify_new_events(df):
    return df.select("event_id", "session_id",
                     F.when(F.col("customer_id") == 0, None).otherwise(F.col("customer_id")).alias("customer_id"),  # F9: 0 = anonymous
                     "product_id",
                     event_name().alias("event_type"), F.col("event_type").alias("event_type_raw"),
                     "event_ts",
                     (F.col("price_pesewas") / 100).cast("decimal(12,2)").alias("price_ghs"),     # F9: pesewas -> cedis
                     "device", "city", "referrer", "order_id", "app_version",
                     F.lit("new").alias("platform"), "source_file")

HISTORY_START, HISTORY_END = "2024-10-01", "2026-10-01"   # brief: 1 Oct 2024 – 30 Sep 2026 (end excluded)


def label_events(df):
    """Label every row: 'clean', 'duplicate' (F7), 'conflict' (same id, different content),
    'outside history range' (F12) or 'rejected: unknown event type' (F1). Nothing is silently dropped.
    Conflict check: all copies of an event_id are identical when their content hashes have the same
    min and max. xxhash64 is a fast built-in 64-bit hash; a false match inside one event_id is
    practically impossible. Tuning step, see runtime_report.md."""
    first = Window.partitionBy("event_id").orderBy("source_file")     # same order every run -> same row kept
    whole = first.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)  # all copies, same sort
    content = F.xxhash64("event_type_raw", "event_ts", "customer_id", "product_id", "price_ghs")
    return (df.withColumn("_h", content)
              .withColumn("copy_no", F.row_number().over(first))
              .withColumn("conflict", F.min("_h").over(whole) != F.max("_h").over(whole))  # copies differ
              .withColumn("outcome", F.when(F.col("event_type").isNull(), "rejected: unknown event type")
                                      .when((F.col("copy_no") > 1) & F.col("conflict"), "conflict: same id, different content")
                                      .when(F.col("copy_no") > 1, "duplicate")
                                      .when((F.col("event_ts") < HISTORY_START) | (F.col("event_ts") >= HISTORY_END),
                                            "outside history range")
                                      .otherwise("clean"))
              .drop("_h", "copy_no", "conflict"))


# ------------------------------------------------------------------ orders
APP_FAULT_EXPORTS = ("2025-04-02", "2026-05-02")   # F3: exports holding the Mar 2025 – Apr 2026 orders
KNOWN_STATUSES = ["delivered", "cancelled", "returned", "pending"]


def _orders(df, customer_id, platform):
    return df.select("order_id", "line_no", customer_id.alias("customer_id"),
                     F.col("customer_id").cast("string").alias("customer_id_raw"),
                     "product_id", "quantity", "unit_price_ghs", "discount_ghs", "promo_code",
                     F.col("order_ts").cast("timestamp").alias("order_ts"),
                     "channel", "city", "status",
                     F.col("exported_at").cast("timestamp").alias("exported_at"),
                     F.lit(platform).alias("platform"), "source_file")


def unify_old_orders(df):
    return _orders(df, F.col("customer_id"), "old")


def unify_new_orders(df):
    # F9: "C0100001" -> 100001; anything unreadable becomes NULL and is rejected below
    return _orders(df, F.expr("try_cast(regexp_replace(customer_id, '^C', '') AS BIGINT)"), "new")


def fix_app_clock(df):
    """F3: app orders in the affected exports were stamped one hour late."""
    export_day = F.to_date("exported_at")
    shifted = (F.col("channel") == "app") & export_day.between(F.lit(APP_FAULT_EXPORTS[0]).cast("date"),
                                                                F.lit(APP_FAULT_EXPORTS[1]).cast("date"))
    return (df.withColumn("order_ts_recorded", F.col("order_ts"))
              .withColumn("ts_adjusted", shifted)
              .withColumn("order_ts", F.when(shifted, F.col("order_ts") - F.expr("INTERVAL 1 HOUR"))
                                       .otherwise(F.col("order_ts"))))


def label_orders(df):
    """Label every line: 'clean', 'superseded by later export' (F2) or 'rejected: <reason>'."""
    latest = Window.partitionBy("order_id", "line_no").orderBy(F.col("exported_at").desc(), F.col("source_file").desc())
    bad = (F.when(F.col("order_id").isNull() | F.col("line_no").isNull(), "rejected: missing key")
            .when(F.col("status").isNull() | ~F.col("status").isin(*KNOWN_STATUSES), "rejected: unknown status")
            .when(F.col("customer_id").isNull() & F.col("customer_id_raw").isNotNull(), "rejected: unreadable customer_id"))
    return (df.withColumn("copy_no", F.row_number().over(latest))
              .withColumn("outcome", F.coalesce(bad, F.when(F.col("copy_no") > 1, "superseded by later export")
                                                      .otherwise("clean")))
              .drop("copy_no"))