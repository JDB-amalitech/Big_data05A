# Runtime report: Kloud Kart history pipeline

All measurements were taken inside the provided containers with their pinned limits:
**Spark 4 CPUs / 6 GB** (driver 4 GB), **Pandas 2 CPUs / 2 GB**. Limits were never changed.
Software: Spark 4.1.2, Iceberg 1.11.0, Java 21, DuckDB 2.0.1 (experiment only).
Host: a shared Windows laptop running Docker Desktop (WSL2). Runs: 2026-12-15 to 2026-12-18.
Times are the shell's `real` (wall clock), e.g. `real 1m43.302s` = 60 + 43.302 = 103.3 s.
Unless stated otherwise, each setting was run 3 times and the median is reported.
Evidence: `work/03_runtime/evidence/` (index in its `README.md`), `work/06_single_machine/evidence/`,
`work/05_midlab/evidence/`, `work/report_on_adwoa_claims/`.

**Noise:** the same code took 98.7 s at 11:48 and 177.8 s at 13:50 on 2026-12-17 (`15_`, `22_`).
So every before/after pair was measured on the same day, and from `14_` onwards the two settings
were alternated run by run.

## 1. The Pandas baseline fails
Adwoa's script was run in the Pandas container (2 CPUs, 2 GB). Full details are in `work/report_on_adwoa_claims/`.

| Scale | Result | Peak memory (sampled) |
|---|---|---|
| 0.02 (dev) | passes | below the limit |
| 0.03 | killed, exit 137 (out of memory) | 1.541 GiB |
| 0.05 | killed, exit 137 | 1.82 GiB |
| 1.0 (full history) | killed, exit 137 | 1.904 GiB |

**Largest surviving scale: 0.02.** At 666–996 bytes per event in memory, the full history
(about 107.5 million events) would need roughly 67–100 GiB.

## 2. Spark baseline: one month (Nov 2025), default settings
| Run | real |
|---|---|
| 1 / 2 / 3 | 260.4 s / 215.2 s / 237.3 s |
| **Median** | **237.3 s** (over the 180 s target) |

Where the time went (history server stage report, `05_`): app 224.6 s, all stages 194.7 s, spill 0 MB.
- **duplicate/conflict check: 82.7 s with 200 tasks** (default 200 shuffle partitions, about 1.8 MB each)
- **Iceberg write: 30.8 s with 1 task** (`hash` mode sends the whole month to one writer)

AQE could not merge the 200 partitions, because the month is cached.

## 3. Tuning: before/after
| # | Change | Before | After | Evidence |
|---|---|---|---|---|
| 1 | shuffle partitions 200 → 16 (4 cores × 4) | duplicate check 82.7 s / 200 tasks; stages 194.7 s | 57.3 s / 16 tasks; stages 151.2 s | `05_`, `07_` |
| 2 | Iceberg write `hash` → `none` (same day) | median 136.8 s; write 26.5 s with 1 task | **median 103.3 s**; write 15.9 s with 16 tasks | `12_`/`13_` vs `09_`/`10_` |
| 2b | same, largest month Aug 2026 (alternated) | median 123.4 s | **median 111.5 s** | `14_` |
| 3 | AQE on → off (alternated) | median 98.7 s | median 98.4 s; stages identical: **no effect, AQE kept on** | `15_`, `16_` |
| 4 | duplicate check sha2 + list → xxhash64 min/max (alternated) | median 124.3 s | **median 104.7 s**; Feb 2026 labels identical (4,419,701 clean, 429,495 duplicate) | `21_`, `29_` |
| 5 | full rebuild: 1 → 3 months per pass (+ row 4) | 1,941.0 s | **1,408.1 s** | `18_`, `31_` |

Row 1's wall-clock medians (237.3 s → 245.8 s) were drowned by laptop noise, so the stage times are
the evidence for that row. Rows 2–5 were measured same-day or alternated.
**Why AQE did nothing:** the partitions were already set by hand, and AQE cannot re-plan cached data.
It is kept on because it costs nothing and can split skewed partitions if the data changes shape.

## 4. File-layout experiments
| Layout | Files | Size | Note | Evidence |
|---|---|---|---|---|
| Nov 2025, `hash` (monthly) | 1 | 80.3 MB | one writer | `08_` |
| Nov 2025, `none` | 16 | 87.7 MB (5.5 MB each) | 9% bigger: small files compress less | `11_` |
| events after full rebuild with `none` | 384 | 2,026.2 MB | 16 per month | `25_`, `32_` |
| after compaction (maintenance) | **24** | **1,847.6 MB** | one file per month; snapshots 191 → 5; lake 8.1 → 4.1 GB | `25_`, `26_` |
| Jul–Sep 2026, daily partitions + `hash` | 92 | 257.6 MB (2.8 MB each) | vs 309.3 MB as 3 monthly files | `work/05_midlab/evidence/03_` |

Decision: write with `none` (fast), let maintenance compact (fast to read).
For the daily months, `hash` gives one file per day and still keeps all cores busy (about 30 partitions per month).
Daily month writes: Jul 101.6 s, Aug 114.1 s, Sep 108.3 s (single runs).
The 90-day request reads 90 daily files (252.6 MB) and skips 36 monthly files (1,572.8 MB) (`work/05_midlab/evidence/06_`).

## 5. Did the targets hold?
| Target | Result | Verdict |
|---|---|---|
| One month < 3 min (180 s) | Nov 2025 median **103.3 s**; largest month Aug 2026 median **111.5 s** | **Met** |
| Full rebuild < 20 min (1,200 s) | **1,408.1 s** (23m28.066s), single run | **Missed by 208.1 s (17%)** |

Full rebuild history: 3,350 s (55m50s, before tuning, with a notebook Spark session competing; output not saved)
→ 1,941.0 s (tuned settings) → 1,408.1 s (cheaper duplicate check + 3 months per pass).
Reconciliation was exact in every run: events 107,493,310 + 430,078 = 107,923,388;
order lines 5,089,479 + 220,811 = 5,310,290.

**Why we stopped at 1,408 s:** bigger passes (e.g. 6 months) mean caching about 2 GB of labelled
data in a 6 GB container, and a failed pass would cost more to redo. Month-by-month writes are
what make the 3-minute reprocess and idempotent recovery possible, which Kloud Kart needs
day to day. Limitation: one full run only (each costs about 23 minutes).

## 6. Is Spark justified? Same events job in Spark and DuckDB
Same job (read every raw clickstream file, unify, label, write clean Parquet), same container
(4 CPUs, 6 GB). The counts were **identical** at each size.

| Size | Raw rows | DuckDB time | DuckDB peak | Spark time | Spark peak |
|---|---|---|---|---|---|
| 1× (full history) | 107,923,388 | **523.4 s** | 5.61 GiB | 1,243.2 s | 5.326 GiB |
| 2× (generator maximum) | 216,001,964 | **1,063.4 s** | 5.87 GiB | 2,306.4 s | 5.729 GiB |
| 3× (projected) | about 324 million | about 1,603 s | n/a | about 3,370 s | n/a |

- DuckDB is 2.4× faster at 1× (1,243.2 ÷ 523.4) and 2.2× faster at 2× (2,306.4 ÷ 1,063.4).
  Neither ran out of memory: both stayed under 6 GB by spilling to disk.
- **3× is projected, not measured:** the generator caps `--scale` at 2.0, and the 1× and 2×
  datasets share 72,113,948 event IDs, so they cannot be combined. The projection adds the
  measured 1× → 2× step once more (DuckDB 1,063.4 + 540.0; Spark 2,306.4 + 1,063.2).
- Conclusion and the decision: `decisions/` (ADR on whether Spark is justified).

## 7. Other jobs (single runs, full history)
| Job | real |
|---|---|
| maintenance, first run (191 + 328 snapshots expired) | 484.6 s |
| maintenance, second run (nothing to do) | 105.8 s |
| maintenance after the full rebuild | 328.0 s |
| promotion-performance table | 73.3 s |
| 90-day daily category table | 31.4 s |
| month reprocess incl. Finance corrections (Mar 2026) | done in 103.4 s |