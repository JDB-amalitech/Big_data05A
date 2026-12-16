"""Find, check and read the raw exports with explicit schemas (reused by every job)."""
import datetime as dt
import glob

import pyarrow.parquet as pq
from pyspark.sql import functions as F
from pyspark.sql.types import (StringType, LongType, IntegerType, DoubleType,
                               DecimalType, TimestampType, TimestampNTZType)

ORDERS_NEW_FROM = "export_date=2025-08-02"     # F9: orders switch format with this export
LATENESS_DAYS = 7                              # F8: events arrive up to 3 days late; the re-sent copies up to 7 days


class SchemaChanged(Exception):
    """Raised when a raw file is missing columns or has changed types."""


def _arrow_type(t):
    """The type name a Parquet file header shows for each Spark type in schemas.py."""
    if isinstance(t, DecimalType):
        return f"decimal128({t.precision}, {t.scale})"
    return {StringType: "string", LongType: "int64", IntegerType: "int32", DoubleType: "double",
            TimestampNTZType: "timestamp[us]", TimestampType: "timestamp[us, tz=UTC]"}[type(t)]


def check_contract(schema, folders):
    """Compare each file's header with the schema.
    Adapts to: columns in another order (read by name), extra new columns (warned, not used yet).
    Stops on: missing/renamed columns or changed types, because their meaning is unknown."""
    expected = {f.name: _arrow_type(f.dataType) for f in schema.fields}
    errors, warnings, n_files = [], [], 0
    for folder in folders:
        for path in sorted(glob.glob(f"{folder}/**/*.parquet", recursive=True)):
            n_files += 1
            actual = {c.name: str(c.type) for c in pq.read_schema(path)}
            missing = [c for c in expected if c not in actual]
            changed = [f"{c}: {expected[c]} -> {actual[c]}" for c in expected if c in actual and actual[c] != expected[c]]
            extra = [f"{c} ({t})" for c, t in actual.items() if c not in expected]
            if missing or changed:
                errors.append(f"{path}\n   missing: {missing}\n   type changed: {changed}\n   new: {extra}")
            elif extra:
                warnings.append(f"{path}: new column(s) not used yet: {extra}")
    if warnings:
        print(f"WARNING: {len(warnings)} file(s) have new columns. Continuing; add them to schemas.py to use them.")
        print("\n".join(warnings[:10]))
    if errors:
        raise SchemaChanged(f"STOPPED: {len(errors)} of {n_files} file(s) are missing columns or changed types. "
                            "Nothing was read or written. Add a mapping for the new layout, then re-run the affected month.\n"
                            + "\n".join(errors[:20]))
    return n_files


def read(spark, schema, folders):
    """Read the files inside the folders with an explicit schema; keep each row's file name.
    An empty folder list gives an empty table with the same columns."""
    if not folders:
        return spark.createDataFrame([], schema).withColumn("source_file", F.lit(None).cast("string"))
    return (spark.read.schema(schema).option("recursiveFileLookup", "true").parquet(*folders)
                 .withColumn("source_file", F.col("_metadata.file_path")))


def event_folders(data):
    """All clickstream folders: old layout (year=…) and new layout (ingest_date=…)."""
    old = sorted(glob.glob(f"{data}/clickstream/year=*"))
    new = sorted(glob.glob(f"{data}/clickstream/ingest_date=*"))
    if not old and not new:
        raise FileNotFoundError(f"STOPPED: no clickstream folders under {data}. Check --data.")
    return old, new


def order_folders(data):
    """All order exports, split into old format and new format (F9)."""
    exports = sorted(glob.glob(f"{data}/orders/export_date=*"))
    if not exports:
        raise FileNotFoundError(f"STOPPED: no order exports under {data}. Check --data.")
    return ([e for e in exports if e.split("/")[-1] < ORDERS_NEW_FROM],
            [e for e in exports if e.split("/")[-1] >= ORDERS_NEW_FROM])


def month_bounds(month):
    """'2026-02' -> (2026-02-01, 2026-03-01): start included, end excluded."""
    start = dt.date.fromisoformat(month + "-01")
    end = (start.replace(day=28) + dt.timedelta(days=4)).replace(day=1)
    return start, end


def event_folders_for_month(data, start, end, include_before=False, include_after=False):
    """Only the folders that can hold this month's events (F8: folders are by arrival date).
    include_before / include_after: the first / last month of the history also read the folders
    outside it, so events dated outside the history are labelled and quarantined, never missed (F12)."""
    def old_month(p):                      # ".../year=2024/month=09" -> 2024-09-01
        return dt.date(int(p.split("year=")[1][:4]), int(p.split("month=")[1][:2]), 1)

    def new_day(p):                        # ".../ingest_date=2025-07-14" -> 2025-07-14
        return dt.date.fromisoformat(p.split("ingest_date=")[1][:10])

    last_day = end + dt.timedelta(days=LATENESS_DAYS)
    old = [p for p in sorted(glob.glob(f"{data}/clickstream/year=*/month=*"))
           if start <= old_month(p) <= end                  # the month's folder and the next month's
           or (include_before and old_month(p) < start)
           or (include_after and old_month(p) > end)]
    new = [p for p in sorted(glob.glob(f"{data}/clickstream/ingest_date=*"))
           if start <= new_day(p) < last_day                # the month's days plus the lateness margin
           or (include_before and new_day(p) < start)
           or (include_after and new_day(p) >= last_day)]
    return old, new


def order_folders_for_month(data, start):
    """Every export made after the month began (includes late re-exports, F2)."""
    old, new = order_folders(data)
    after = lambda e: e.split("=")[-1] > start.isoformat()
    return [e for e in old if after(e)], [e for e in new if after(e)]