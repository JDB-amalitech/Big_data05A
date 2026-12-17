"""3c: rebuild ONE month of the curated tables. Re-running gives the same result:
only that month is replaced, never appended to, and no other month is touched.
process_months() also serves rebuild_all.py: it reads, checks and labels a range of months
once, then writes them month by month (see runtime_report.md)."""
import argparse
import datetime as dt
import time

from pyspark.sql import SparkSession, functions as F

from schemas import EVENTS_OLD, EVENTS_NEW, ORDERS_OLD, ORDERS_NEW
from sources import (read, check_contract, month_bounds,
                     event_folders_for_month, order_folders_for_month)
from cleaning import (unify_old_events, unify_new_events, label_events,
                      unify_old_orders, unify_new_orders, fix_app_clock, label_orders,
                      HISTORY_START, HISTORY_END)

EVENT_COLS = ["event_id", "session_id", "customer_id", "product_id", "event_type", "event_type_raw",
              "event_ts", "price_ghs", "device", "city", "referrer", "order_id", "app_version",
              "platform", "source_file"]
ORDER_COLS = ["order_id", "line_no", "customer_id", "product_id", "quantity", "unit_price_ghs",
              "discount_ghs", "promo_code", "order_ts", "order_ts_recorded", "ts_adjusted",
              "channel", "city", "status", "exported_at", "platform", "source_file"]


def between(col, start, end):
    """Rows whose timestamp falls in [start, end): start included, end excluded."""
    return (F.col(col) >= F.lit(str(start)).cast("timestamp")) & (F.col(col) < F.lit(str(end)).cast("timestamp"))


def show_counts(name, labelled):
    """Print how many rows got each outcome (the reconciliation of this pass)."""
    print(f"{name}:", {r["outcome"]: r["count"] for r in labelled.groupBy("outcome").count().collect()})


def quarantine(labelled, source, month, key):
    """Store every non-clean row with its reason. Replaces only this source + month (idempotent)."""
    data_cols = [c for c in labelled.columns if c != "outcome"]
    rows = (labelled.filter("outcome <> 'clean'")
            .select(F.lit(source).alias("source"), F.lit(month).alias("month"), "outcome",
                    key.alias("row_key"), "source_file",
                    F.to_json(F.struct(*data_cols)).alias("row_json"),
                    F.current_timestamp().alias("written_at")))
    rows.writeTo("lake.kk_audit.rejected_rows").overwrite((F.col("source") == source) & (F.col("month") == month))


def months(first, last):
    """All months 'YYYY-MM' from first to last, inclusive."""
    d = dt.date.fromisoformat(first + "-01")
    while d.strftime("%Y-%m") <= last:
        yield d.strftime("%Y-%m")
        d = (d.replace(day=28) + dt.timedelta(days=4)).replace(day=1)


def event_keep(start, end):
    """Events that belong to [start, end). The history's first/last month also keep events
    outside the history, so they are quarantined instead of lost (F12)."""
    keep = between("event_ts", start, end)
    if start.isoformat() == HISTORY_START:
        keep = keep | (F.col("event_ts") < HISTORY_START)
    if end.isoformat() == HISTORY_END:
        keep = keep | (F.col("event_ts") >= HISTORY_END)
    return keep


def process_months(spark, data, first_month, last_month):
    """Read, check and label a range of whole months once, then write them month by month.
    One month (first_month == last_month) is the single-month reprocess. Each month is
    overwritten on its own, so any month can be re-run alone with the same result."""
    start, _ = month_bounds(first_month)
    _, end = month_bounds(last_month)
    label = first_month if first_month == last_month else f"{first_month}..{last_month}"
    e_old, e_new = event_folders_for_month(data, start, end,
                                           include_before=start.isoformat() == HISTORY_START,
                                           include_after=end.isoformat() == HISTORY_END)
    o_old, o_new = order_folders_for_month(data, start)

    # 1. contract check on every file this range needs, before reading anything
    n = (check_contract(EVENTS_OLD, e_old) + check_contract(EVENTS_NEW, e_new)
         + check_contract(ORDERS_OLD, o_old) + check_contract(ORDERS_NEW, o_new))
    print(f"{label}: contract OK for {n} files")

    # 2. read and label once for the whole range
    events = (unify_old_events(read(spark, EVENTS_OLD, e_old))
              .unionByName(unify_new_events(read(spark, EVENTS_NEW, e_new)))
              .filter(event_keep(start, end)))
    ev = label_events(events).cache()
    show_counts("events", ev)

    day = dt.timedelta(days=1)   # coarse filter: copies share the recorded time
    orders = (unify_old_orders(read(spark, ORDERS_OLD, o_old))
              .unionByName(unify_new_orders(read(spark, ORDERS_NEW, o_new)))
              .filter(between("order_ts", start - day, end + day)))
    ol = label_orders(fix_app_clock(orders)).filter(between("order_ts", start, end)).cache()
    show_counts("order lines", ol)

    # 3. write month by month (same overwrite and quarantine as before)
    for m in months(first_month, last_month):
        ms, me = month_bounds(m)
        ev_m = ev.filter(event_keep(ms, me))
        ev_m.filter("outcome = 'clean'").select(*EVENT_COLS) \
            .writeTo("lake.kk.events").overwrite(between("event_ts", ms, me))
        quarantine(ev_m, "events", m, F.col("event_id"))

        ol_m = ol.filter(between("order_ts", ms, me))
        ol_m.filter("outcome = 'clean'").select(*ORDER_COLS) \
            .writeTo("lake.kk.order_lines").overwrite(between("order_ts", ms, me))
        quarantine(ol_m, "order_lines", m, F.concat_ws("#", "order_id", F.col("line_no").cast("string")))
    ev.unpersist()
    ol.unpersist()


def process_month(spark, data, month):
    """Single-month reprocess (unchanged command): a range of one month."""
    process_months(spark, data, month, month)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", required=True, help="YYYY-MM")
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder
             .appName(f"ingest_month_{a.month}")
             .config("spark.sql.session.timeZone", "UTC")     # cut days/months in UTC (= Ghana time)
             .config("spark.sql.shuffle.partitions", "16")   # tuned: 4 cores x 4, see runtime_report.md
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.time()
    process_month(spark, a.data, a.month)
    print(f"{a.month}: done in {time.time() - t0:.1f} s")
    start, end = month_bounds(a.month)
    for t, c in [("events", "event_ts"), ("order_lines", "order_ts")]:
        print(f"  lake.kk.{t} rows in {a.month}:", spark.table(f"lake.kk.{t}").filter(between(c, start, end)).count())
    spark.stop()


if __name__ == "__main__":
    main()