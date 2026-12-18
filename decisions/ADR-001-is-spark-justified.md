# ADR-001: Is Spark justified?

**Status:** Accepted · **Date:** 2026-12-18

## Context
Adwoa's Pandas report cannot run on the full history: it is killed for lack of memory above scale
0.02 (peak 1.904 GiB of 2 GiB at 1.0). We built the pipeline in Spark. The brief asks whether
Spark is justified against a single-machine alternative, at today's volume and at 3×.

## Options considered
1. **Spark** (distributed engine, here on one machine): 4 CPUs / 6 GB.
2. **DuckDB** (single-machine engine that spills to disk): same container, same limits.
3. **Pandas**: already ruled out (out of memory).

## Test
The same events-cleaning job (read every raw file, unify, label duplicates and out-of-range
rows, write clean Parquet) in both engines. The counts were identical at each size.

| Size | Raw rows | DuckDB | Spark |
|---|---|---|---|
| 1× | 107,923,388 | 523.4 s, peak 5.61 GiB | 1,243.2 s, peak 5.326 GiB |
| 2× (generator maximum) | 216,001,964 | 1,063.4 s, peak 5.87 GiB | 2,306.4 s, peak 5.729 GiB |
| 3× (projected) | about 324 million | about 1,603 s | about 3,370 s |

3× is projected because the generator caps `--scale` at 2.0, and the 1× and 2× datasets share
72,113,948 event IDs, so they cannot be combined.

## Decision
**Spark is not justified by speed on this machine:** DuckDB did the same work 2.2–2.4× faster at
1× and 2×, and both fit in 6 GB by spilling. We keep Spark for this pipeline for other reasons:
- it runs the Iceberg operations the pipeline depends on, all tested here: MERGE (Finance
  corrections), tags and time travel, partition evolution, compaction, snapshot expiry and
  orphan clean-up;
- it can spread the same code over several machines if the data outgrows one; DuckDB cannot;
- the targets that matter day to day are met: one month in 103.3–111.5 s against 180 s.

## Consequences
- We pay about 2.3× more runtime than a single-machine engine would need today.
- Revisit if Kloud Kart stays on one machine and the full rebuild time matters: the measured
  DuckDB job would be the starting point. Its Iceberg write support was not tested in this lab.
- The 20-minute full rebuild target is missed (1,408.1 s); see the runtime report.

## Evidence
`work/06_single_machine/evidence/` (01–09), `work/report_on_adwoa_claims/`, `work/03_runtime/runtime_report.md` §6.