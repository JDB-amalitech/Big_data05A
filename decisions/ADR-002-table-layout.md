# ADR-002: Table layout: partitions, write mode, file sizes

**Status:** Accepted · **Date:** 2026-12-18

## Context
The curated tables hold 107,493,310 events and 5,089,479 order lines over 24 months. A month
must be reprocessed on its own in under 3 minutes, and a mid-lab change asked for the last
90 days by day and category without rewriting history.

## Options considered
1. Partition by day everywhere: precise, but about 730 small files per table (events about 2.8 MB a day).
2. Partition by month everywhere: one file of 59–104 MB per month; a daily question reads a whole month.
3. **Monthly, with recent events evolved to daily**: Iceberg partition evolution, old files untouched.

## Decision
- `events` and `order_lines`: `months(ts)`, format v2, zstd.
- From July 2026, `events` uses `days(event_ts)` (partition evolution). Only Jul–Sep 2026 were
  rewritten (92 daily files). Older months keep the monthly layout.
- `order_lines` stays monthly: about 7,000 rows a day would make tiny daily files.
- Write mode: `none` for monthly events (16 parallel writers: Nov 2025 median 136.8 s → 103.3 s),
  `hash` once events are daily (about 30 partitions per month, so still parallel, and one file per day).
- The maintenance job compacts small files (384 → 24 after a full rebuild) and expires snapshots.
- Quarantine `rejected_rows` is partitioned by (source, month), so a month's quarantine is replaced on its own.

## Consequences
- The 90-day request reads 90 daily files (252.6 MB) and skips 36 monthly files (1,572.8 MB).
- `none` writes create 16 small files per month until maintenance compacts them.
- A full rebuild now writes every month daily (the current spec). The runbook (section 6) rebuilds
  monthly first and evolves afterwards.

## Evidence
`work/03_runtime/evidence/` 08–14, 25–28, 32; `work/05_midlab/evidence/` 01–06.