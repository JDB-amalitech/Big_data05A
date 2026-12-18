# Improvement beyond the brief: an automatic health check

## The problem
Drill 1 showed that a run killed between two writes can leave the events and order-lines tables
from different runs, with no alarm. Checking the lake meant reading numbers by eye
(runbook section 7), and nobody does that after every run.

## The improvement
`work/jobs/check_health.py` checks the rules every correct lake must follow and **exits with code 1**
if any rule fails, so it can run after every job, or on a schedule, and stop anything downstream.
It checks rules, not fixed numbers, so it stays valid as new months arrive:

| Rule | Why it matters |
|---|---|
| no event appears twice | duplicates inflate views and promotion results |
| no order line appears twice | double-counted revenue |
| no event outside the history | out-of-range events belong in quarantine |
| every month present in events | a failed run must not leave a gap |
| every month present in order lines | same, for revenue |
| corrected lines keep the exported discount | the original value must stay traceable |
| corrected lines = valid Finance corrections | a reprocessed month must not lose its corrections |
| every quarantined row has a known reason | nothing is set aside without a recorded reason |

## Evidence
- On the real lake: **8 of 8 checks passed, exit code 0**
  (`work/07_drills/evidence/12_health_check_script.txt`).
- Pointed at a corrections file that does not match the lake, the correction rule fails and the
  script **exits with code 1** (`work/07_drills/evidence/13_health_check_fails.txt`). It only reads, so nothing changed.

## How to use it
```bash
dcx spark spark-submit /home/jovyan/work/jobs/check_health.py --data /home/jovyan/data/history
```
Run it after `ingest_month.py`, `rebuild_all.py` or `apply_corrections.py`. On exit code 1, follow
`runbooks/recovery.md`; in most cases the fix is re-running the affected month (section 1).