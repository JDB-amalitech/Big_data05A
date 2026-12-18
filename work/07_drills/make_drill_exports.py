"""Drill 2: build two changed copies of one new-platform clickstream file, in the drill folder only.
The generator's file is only read, never changed.
  case_extra:   an extra column 'loyalty_tier' (should be accepted with a warning)
  case_renamed: 'price_pesewas' renamed to 'price_minor' (should stop the job before any write)"""
import glob
import os

import pyarrow as pa
import pyarrow.parquet as pq

SRC_DIR = "/home/jovyan/data/dev/clickstream/ingest_date=2026-09-15"
DRILLS = "/home/jovyan/lake/drills"

src = sorted(glob.glob(f"{SRC_DIR}/*.parquet"))[0]
t = pq.read_table(src, partitioning=None)   # read the file's own columns only, not the folder name
cases = {
    "case_extra": t.append_column("loyalty_tier", pa.array(["gold"] * t.num_rows)),
    "case_renamed": t.rename_columns(["price_minor" if c == "price_pesewas" else c for c in t.column_names]),
}
for name, table in cases.items():
    out_dir = f"{DRILLS}/{name}/ingest_date=2026-09-15"
    os.makedirs(out_dir, exist_ok=True)
    pq.write_table(table, f"{out_dir}/part-drill.parquet")
    print(f"{name}: {table.num_rows} rows, columns: {', '.join(table.column_names)}")