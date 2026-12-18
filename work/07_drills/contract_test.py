"""Drill 2: run the pipeline's own contract check on the two changed exports. Reads file footers only."""
import sys

sys.path.insert(0, "/home/jovyan/work/jobs")

from schemas import EVENTS_NEW  # noqa: E402
from sources import SchemaChanged, check_contract  # noqa: E402

for case in ["case_extra", "case_renamed"]:
    folder = f"/home/jovyan/lake/drills/{case}/ingest_date=2026-09-15"
    try:
        n = check_contract(EVENTS_NEW, [folder])
        print(f"{case}: ACCEPTED ({n} file)")
    except SchemaChanged as e:
        print(f"{case}: STOPPED LOUDLY: {e}")