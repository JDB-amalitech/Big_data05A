# Recovery runbook: Kloud Kart history pipeline

How to recover from the failures we have seen or rehearsed. Every command was run in this lab.
Each section says what you see, what to do, and how you know it worked.

## 0. Before anything
- Copy `.env.example` to `.env` and set your own values. Never commit `.env`.
- In Git Bash, use the alias below for container commands. Without it, Git Bash rewrites
  container paths (`No FileSystem for scheme "C"`). Do not set `MSYS_NO_PATHCONV` globally:
  it breaks the company pre-commit hook.
  ```bash
  alias dcx='MSYS_NO_PATHCONV=1 docker compose exec'     # add to ~/.bashrc
  ```
- Start: `docker compose up -d`, then the history server: `docker compose --profile history up -d`
  (wait about 40 s before using it).
- Stop for the day: `docker compose down`. Data and tables survive.
- **Never run `docker compose down -v`.** It deletes the generated data and the whole lake.
- Do not open raw export files in JupyterLab: it writes `.ipynb_checkpoints` into the raw folders.

## 1. A month job was killed or failed mid-run
**You see:** the run log stops without a `done in` line, or the job exits non-zero.

**What the tables look like:** each table write is all-or-nothing, so no month is half-written.
But tables written before the failure hold the new run while the others hold the previous one
(drill 1: events new, order_lines old). Files from an interrupted write are orphans: nothing
reads them.

**Do:** re-run the same month. The job is idempotent and re-applies the Finance corrections.
```bash
dcx spark spark-submit /home/jovyan/work/jobs/ingest_month.py --month YYYY-MM --data /home/jovyan/data/history
```
**Worked when:** the run ends with `done in`, and both tables show a fresh commit:
```bash
dcx spark spark-sql -e "SELECT max(committed_at) FROM lake.kk.events.snapshots; SELECT max(committed_at) FROM lake.kk.order_lines.snapshots; SELECT count(correction_reason) FROM lake.kk.order_lines" 2>/dev/null
```
(the corrected-lines count must stay **1,884**).
Orphan files are removed by the maintenance job once older than 3 days (section 5).

## 2. "STOPPED: … missing columns or changed types"
**You see:** the job stops before reading anything, naming the file and the columns
(drill 2: `missing: ['price_pesewas']`, `new: ['price_minor (int64)']`). No table changed.

**Do:**
1. Confirm with the source team that the change is intended and what the new column means.
2. Add a mapping for the new layout in `work/jobs/cleaning.py` (`unify_new_events` or the orders
   equivalent) and its schema in `work/jobs/schemas.py`. Never edit the export file.
3. Re-run each affected month (section 1 command).

An **extra** column only produces a warning (`new column(s) not used yet`), and the run continues.

## 3. Bad data was written and must be undone
Find the last good snapshot, then roll back. This changes only which version is current;
the newer files stay until maintenance expires them.
```bash
dcx spark spark-sql -e "SELECT snapshot_id, committed_at, operation FROM lake.kk.order_lines.snapshots ORDER BY committed_at DESC LIMIT 10" 2>/dev/null
dcx spark spark-sql -e "CALL lake.system.rollback_to_snapshot('lake.kk.order_lines', <snapshot_id>)" 2>/dev/null
```
The tag `before_finance_corrections` marks order_lines before any correction. To compare, read it
with `VERSION AS OF 'before_finance_corrections'`. Rolling back to it would remove all 1,884 corrections.

## 4. A notebook or long-running session shows old numbers
A Spark session keeps the table version it first read. Refresh it:
```sql
REFRESH TABLE lake.kk.events;
```
Stop notebook Spark sessions before any timing run. One running notebook session spoiled the
first full-rebuild timing. Check that this prints `0`:
`dcx spark bash -c "ps aux | grep -c '[S]parkSubmit'"`.

## 5. Disk filling up, many small files, slow reads
Every rewrite keeps the old files for time travel until snapshots are expired. Run maintenance
(compaction, expire snapshots, remove orphan files older than 3 days). Do not run it while a month
job or a rebuild is writing.
```bash
dcx spark spark-submit /home/jovyan/work/jobs/maintain_tables.py                  # keeps 7 days, at least 5 snapshots
dcx spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --keep-days 0    # keeps only the last 5 snapshots
```
**Worked when:** events live files drop to one per month (monthly months) or one per day (daily
months), and a second run reports `0 files rewritten`.

## 6. Rebuild everything from scratch (after losing the lake)
About 30 minutes, plus generation. The same cohort gives the same data.
```bash
dcx spark python /home/jovyan/tools/generate_history.py --cohort <your cohort> --scale 1.0 --out /home/jovyan/data/history   # only if the data is gone
dcx spark spark-submit /home/jovyan/work/jobs/create_tables.py
dcx spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --data /home/jovyan/data/history       # about 23.5 min; corrections applied inside
dcx spark spark-sql -e "ALTER TABLE lake.kk.order_lines CREATE TAG before_finance_corrections" 2>/dev/null   # optional: no uncorrected version exists after a rebuild
dcx spark spark-sql -e "ALTER TABLE lake.kk.events REPLACE PARTITION FIELD event_ts_month WITH days(event_ts) AS event_ts_day; ALTER TABLE lake.kk.events SET TBLPROPERTIES ('write.distribution-mode'='hash')" 2>/dev/null
for m in 2026-07 2026-08 2026-09; do dcx spark spark-submit /home/jovyan/work/jobs/ingest_month.py --month $m --data /home/jovyan/data/history; done
dcx spark spark-submit /home/jovyan/work/jobs/build_promo_performance.py --data /home/jovyan/data/history
dcx spark spark-submit /home/jovyan/work/jobs/build_daily_category.py --data /home/jovyan/data/history
dcx spark spark-submit /home/jovyan/work/jobs/maintain_tables.py --keep-days 0
```
Check the result with section 7.

## 7. Health check: the numbers a correct lake has
```bash
dcx spark spark-sql -e "
SELECT 'events', count(*) FROM lake.kk.events UNION ALL
SELECT 'order_lines', count(*) FROM lake.kk.order_lines UNION ALL
SELECT 'corrected order lines', count(correction_reason) FROM lake.kk.order_lines UNION ALL
SELECT concat('quarantined ', source), count(*) FROM lake.kk_audit.rejected_rows GROUP BY source UNION ALL
SELECT 'promotions', count(*) FROM lake.kk.promo_performance UNION ALL
SELECT 'daily category rows', count(*) FROM lake.kk.daily_category_90d" 2>/dev/null
```
| Check | Expected |
|---|---|
| events | 107,493,310 |
| order_lines | 5,089,479 |
| corrected order lines | 1,884 |
| quarantined events | 430,078 (429,495 duplicates + 583 outside the history) |
| quarantined order_lines | 220,811 (superseded by the Nov 2025 re-export) |
| quarantined corrections | 7 (5 orphans + 2 duplicates) |
| promotions | 74 |
| daily category rows | 360 (90 days × 4 categories) |

Raw rows always reconcile: events 107,493,310 + 430,078 = 107,923,388; order lines
5,089,479 + 220,811 = 5,310,290.
Automatic version: `work/jobs/check_health.py` checks the same rules and exits with code 1 on any failure (see `IMPROVEMENT.md`).

## 8. Known environment notes
- The DuckDB experiment needs `pip install duckdb==2.0.1` inside the spark container. The install
  is lost when the container is recreated (`down` + `up`), but survives `restart`.
- Timings vary with laptop load (the same job took 98.7 s to 177.8 s on one day). Measure
  before/after pairs on the same day, with nothing else running.