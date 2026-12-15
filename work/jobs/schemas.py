"""Explicit schemas for every raw export (from data_findings.md, F9 / check A2)."""
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType, LongType,
                               DoubleType, DecimalType, TimestampType, TimestampNTZType)

def _s(*cols):
    return StructType([StructField(name, typ, True) for name, typ in cols])

MONEY = DecimalType(12, 2)

EVENTS_OLD = _s(("event_id", StringType()), ("session_id", StringType()), ("customer_id", LongType()),
                ("product_id", IntegerType()), ("event_type", StringType()), ("event_ts", TimestampNTZType()),
                ("price_ghs", DoubleType()), ("device", StringType()), ("city", StringType()),
                ("referrer", StringType()), ("order_id", StringType()))

EVENTS_NEW = _s(("event_id", StringType()), ("session_id", StringType()), ("customer_id", LongType()),
                ("product_id", IntegerType()), ("event_type", StringType()), ("event_ts", TimestampType()),
                ("price_pesewas", LongType()), ("device", StringType()), ("city", StringType()),
                ("referrer", StringType()), ("order_id", StringType()), ("app_version", StringType()))

_ORDER_COLS = [("product_id", IntegerType()), ("quantity", IntegerType()), ("unit_price_ghs", MONEY),
               ("discount_ghs", MONEY), ("promo_code", StringType()), ("order_ts", TimestampNTZType()),
               ("channel", StringType()), ("city", StringType()), ("status", StringType()),
               ("exported_at", TimestampNTZType())]
ORDERS_OLD = _s(("order_id", StringType()), ("line_no", IntegerType()), ("customer_id", LongType()), *_ORDER_COLS)
ORDERS_NEW = _s(("order_id", StringType()), ("line_no", IntegerType()), ("customer_id", StringType()), *_ORDER_COLS)