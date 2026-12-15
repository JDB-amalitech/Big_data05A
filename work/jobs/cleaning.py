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

def label_events(df):
    """Label every row: 'clean', 'duplicate' (F7), 'conflict' (same id, different content)
    or 'rejected: unknown event type' (F1). Nothing is silently dropped."""
    first = Window.partitionBy("event_id").orderBy("source_file")     # same order every run -> same row kept
    same_id = Window.partitionBy("event_id")
    content = F.sha2(F.concat_ws("|", *[F.col(c).cast("string") for c in
                     ["event_type_raw", "event_ts", "customer_id", "product_id", "price_ghs"]]), 256)
    return (df.withColumn("copy_no", F.row_number().over(first))
              .withColumn("versions", F.size(F.collect_set(content).over(same_id)))   # 1 = all copies identical
              .withColumn("outcome", F.when(F.col("event_type").isNull(), "rejected: unknown event type")
                                      .when((F.col("copy_no") > 1) & (F.col("versions") > 1), "conflict: same id, different content")
                                      .when(F.col("copy_no") > 1, "duplicate")
                                      .otherwise("clean"))
              .drop("copy_no", "versions"))