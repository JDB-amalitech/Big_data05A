# Kloud Kart history lab: do promotions pay?

Kloud Kart wants to know whether its flash sales pay. The analyst's Pandas script runs out of memory
on the two-year history, and the raw exports are messy. This repo rebuilds the history as cleaned,
reconciled Iceberg tables with PySpark and answers the question.

### The lab's original instructions are kept unchanged in `LAB_README.md`.

- **Answer:** 70 of 74 promotions pay (57 certainly), judged on revenue after discount over the week
  around each sale; New Year sales do not. See `memo/memo_to_nana.md`.
- **Data:** every raw row is kept or quarantined with a reason: 107,493,310 + 430,078 = 107,923,388 events.
- **Speed:** one month in 103.3–111.5 s (target 180 s, met); full rebuild 1,408.1 s (target 1,200 s, missed).
- **Tested against:** a single-machine engine (DuckDB) and two incident drills.

## Prerequisites
- Docker Desktop. Containers and limits come from `docker-compose.yml` (Spark 4 CPUs / 6 GB,
  Pandas 2 CPUs / 2 GB). Do not change the limits.
- Tested with Spark 4.1.2, Iceberg 1.11.0, Java 21 and Python 3.13 (inside the containers),
  and DuckDB 2.0.1 for the experiment only (`work/06_single_machine/requirements-experiment.txt`).
- Copy `.env.example` to `.env` and set your own values. **Never commit `.env`** (it is in `.gitignore`).
- On Git Bash, use the alias from `runbooks/recovery.md` §0:
  `alias dcx='MSYS_NO_PATHCONV=1 docker compose exec'`.

## How to run (in order)
```bash
docker compose up -d && docker compose --profile history up -d
dcx spark python /home/jovyan/tools/generate_history.py --cohort <your cohort> --scale 1.0 --out /home/jovyan/data/history
dcx spark spark-submit /home/jovyan/work/jobs/create_tables.py
dcx spark spark-submit /home/jovyan/work/jobs/rebuild_all.py --data /home/jovyan/data/history         # about 23.5 min
dcx spark spark-submit /home/jovyan/work/jobs/build_promo_performance.py --data /home/jovyan/data/history
dcx spark spark-submit /home/jovyan/work/jobs/build_daily_category.py --data /home/jovyan/data/history
dcx spark spark-submit /home/jovyan/work/jobs/maintain_tables.py
dcx spark spark-submit /home/jovyan/work/jobs/check_health.py --data /home/jovyan/data/history         # expect 8 of 8 PASS, exit 0
```
Reprocess one month: `dcx spark spark-submit /home/jovyan/work/jobs/ingest_month.py --month YYYY-MM --data /home/jovyan/data/history`.
The mid-lab partition change and the recovery steps are in `runbooks/recovery.md` §6.
`rebuild_all.py` replaces the curated tables, so never point it at a scaled test dataset.

## Deliverables
| Brief asks for | File |
|---|---|
| Data problems, detection, effect, reconciliation, decoys | `work/01_data_profiling/data_findings.md` |
| Pipeline, single-month reprocess, maintenance | `work/jobs/` |
| Promotion-performance table | `work/jobs/build_promo_performance.py`, `work/04_promotions/` |
| ADRs (4–6) | `decisions/` (5) |
| Runtime report | `work/03_runtime/runtime_report.md` |
| Memo to Nana | `memo/memo_to_nana.md` |
| Improvement beyond the brief | `IMPROVEMENT.md` |
| Recovery runbook | `runbooks/recovery.md` |
| Drills and post-mortems | `work/07_drills/`, `postmortems/` |
| Analyst claims checked | `work/report_on_adwoa_claims/` |

## Repository layout
```
.env.example                  docker-compose.yml   spark-defaults.conf   (lab files, unchanged)
analyst_promo_report.py       generate_history.py                         (lab files, unchanged)
README.md   IMPROVEMENT.md
decisions/      ADR-001-is-spark-justified.md, ADR-002-table-layout.md, ADR-003-duplicates-and-corrections.md,
                ADR-004-uneven-work-and-skew.md, ADR-005-measuring-whether-a-promotion-pays.md
memo/           memo_to_nana.md
postmortems/    drill1_job_killed_mid_write.md, drill2_changed_column_in_export.md
runbooks/       recovery.md
work/
  jobs/                     schemas.py, sources.py, cleaning.py (shared modules)
                            read_raw_check.py, check_clean_events.py, check_clean_orders.py, check_corrections.py (checks)
                            create_tables.py, ingest_month.py, rebuild_all.py, apply_corrections.py,
                            build_promo_performance.py, build_daily_category.py, maintain_tables.py, check_health.py
  report_on_adwoa_claims/   report_on_adwoa_claims.md, README.md, evidence/ (01–10 + memory samples)
  01_data_profiling/        profiling.ipynb, data_findings.md
  02_pipeline_checks/       checks.ipynb, evidence/ 01–10
  03_runtime/               runtime_report.md, stage_report.py, evidence/ 03–32 (index: evidence/README.md)
  04_promotions/            evidence/ 01–06 (index: evidence/README.md)
  05_midlab/                evidence/ 01–06
  06_single_machine/        duckdb_events.py, spark_events.py, requirements-experiment.txt, evidence/ 01–09
  07_drills/                make_drill_exports.py, contract_test.py, evidence/ 01–13
```
Evidence files are numbered in the order they were produced; gaps (e.g. `03_runtime` has no
`01_`, `02_`, `04_` or `23_`) are runs whose output was not kept.