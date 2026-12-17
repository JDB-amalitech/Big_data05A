"""3c: create the curated Iceberg tables (safe to re-run: IF NOT EXISTS)."""
from pyspark.sql import SparkSession

EVENTS = """
CREATE TABLE IF NOT EXISTS lake.kk.events (
    event_id STRING, session_id STRING, customer_id BIGINT, product_id INT,
    event_type STRING, event_type_raw STRING, event_ts TIMESTAMP, price_ghs DECIMAL(12,2),
    device STRING, city STRING, referrer STRING, order_id STRING, app_version STRING,
    platform STRING, source_file STRING)
USING iceberg
PARTITIONED BY (months(event_ts))
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd', 'write.distribution-mode'='none')"""

# discount_ghs_recorded / correction_reason: filled only on lines Finance corrected (see apply_corrections).
# merge-on-read: corrections write small delete files instead of rewriting data files; compaction folds them in.
ORDER_LINES = """
CREATE TABLE IF NOT EXISTS lake.kk.order_lines (
    order_id STRING, line_no INT, customer_id BIGINT, product_id INT, quantity INT,
    unit_price_ghs DECIMAL(12,2), discount_ghs DECIMAL(12,2), promo_code STRING,
    order_ts TIMESTAMP, order_ts_recorded TIMESTAMP, ts_adjusted BOOLEAN,
    channel STRING, city STRING, status STRING, exported_at TIMESTAMP,
    platform STRING, source_file STRING,
    discount_ghs_recorded DECIMAL(12,2), correction_reason STRING)
USING iceberg
PARTITIONED BY (months(order_ts))
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd',
               'write.merge.mode'='merge-on-read', 'write.update.mode'='merge-on-read',
               'write.delete.mode'='merge-on-read')"""

AUDIT = """
CREATE TABLE IF NOT EXISTS lake.kk_audit.rejected_rows (
    source STRING, month STRING, outcome STRING, row_key STRING,
    source_file STRING, row_json STRING, written_at TIMESTAMP)
USING iceberg
PARTITIONED BY (source, month)
TBLPROPERTIES ('format-version'='2', 'write.parquet.compression-codec'='zstd')"""


def main():
    spark = SparkSession.builder.appName("create_tables").config("spark.sql.session.timeZone", "UTC").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.kk")
    spark.sql(EVENTS)
    spark.sql(ORDER_LINES)
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.kk_audit")
    spark.sql(AUDIT)

    spark.sql("SHOW TABLES IN lake.kk").show()
    spark.sql("SHOW TABLES IN lake.kk_audit").show()
    spark.sql("DESCRIBE TABLE EXTENDED lake.kk.events").filter("col_name LIKE '%Part%' OR col_name = 'Provider'").show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()