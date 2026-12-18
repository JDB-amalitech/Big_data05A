# ADR-004: Uneven work and skew

**Status:** Accepted · **Date:** 2026-12-18

## Context
Work is not spread evenly:
- months differ in size (59.3 MB in Oct 2024 to 104.1 MB in Aug 2026);
- all 429,495 duplicates sit in one month (Feb 2026);
- one product draws about 14% of views (profiling);
- one bulk buyer (customer 100001) places very large orders.

The first stage report also showed the Iceberg write running as **1 task for 30.8 s** while
3 cores sat idle.

## Options considered
1. Leave the defaults (200 shuffle partitions, `hash` writes) and rely on AQE.
2. **Choose keys and settings so that no single task gets a hot key**, and measure.

## Decision
- The heavy shuffle (the duplicate check) is keyed on `event_id`, which has millions of distinct
  values, so the 14% product never lands in one task.
- 16 shuffle partitions (4 cores × 4): duplicate check 82.7 s / 200 tasks → 57.3 s / 16 tasks.
- Monthly writes use `none` (16 writers instead of 1): write 26.5 s → 15.9 s.
- Small tables (products, promotion windows) are broadcast, never shuffled.
- The promotion table first sums per category and hour (about 90,000 rows), then matches the
  74 promotions to those, instead of scanning 107 million events once per promotion.
- AQE stays on: it had no measurable effect here (98.7 s vs 98.4 s) but can split skewed
  partitions if the data changes shape.
- The bulk buyer is excluded from the business metrics, not from the curated data.

## Consequences
- Bigger months take longer (Aug 2026, the largest, 111.5 s median vs Nov 2025 103.3 s), but every month stays under 3 minutes.
- Task-level skew (slowest vs median task) was not measured separately; stage times are the evidence.

## Evidence
`work/03_runtime/evidence/` 05, 07, 10, 13, 14, 15, 16; `work/04_promotions/evidence/01_`.