# ADR-003: Duplicates, re-exports and Finance corrections

**Status:** Accepted · **Date:** 2026-12-18

## Context
- 429,495 events arrived twice (a resend in Feb 2026).
- 220,811 order lines were exported twice (the Nov 2025 re-export with final statuses).
- Finance sent 1,891 discount corrections: 1,884 for real lines, 2 repeats, 5 for orders that
  do not exist. The app had recorded no discount on those promo orders.

## Options considered
1. Drop duplicates and bad corrections silently: simple, but rows disappear without trace.
2. Keep a separate corrections table and join it at read time: every reader must remember to.
3. **Label every row, keep one version in the curated tables, quarantine the rest with a
   reason; apply corrections in place with history kept.**

## Decision
- **Events:** copies of an `event_id` are compared by a content hash (xxhash64, min = max).
  The first copy (by source file) is kept; identical extra copies are `duplicate`; different
  copies would be `conflict` (none found). Events outside Oct 2024 – Sep 2026 are quarantined.
- **Order lines:** the latest export wins; earlier versions are `superseded by later export`.
- **Corrections:** one per order line; the latest `raised_on` wins; different values on the same
  day are not guessed (`conflict`); orphans and repeats are quarantined. They are applied with MERGE
  (merge-on-read), keeping the exported value in `discount_ghs_recorded` and the reason in
  `correction_reason` (the mid-lab change, added without rewriting data). Only lines whose values
  differ are touched, so a re-run changes nothing. Reprocessing a month re-applies its corrections.
- The tag `before_finance_corrections` keeps the uncorrected table readable.

## Consequences
- Every raw row is accounted for: events 107,493,310 + 430,078 = 107,923,388; order lines
  5,089,479 + 220,811 = 5,310,290; corrections 1,884 + 2 + 5 = 1,891.
- Corrections add GHS 347,582.51 of discount (113,329,123.69 → 113,676,706.20).
- A kill between the order-lines write and the corrections step leaves that month uncorrected
  until it is re-run (runbook section 1).

## Evidence
`work/02_pipeline_checks/evidence/` 04–10, `work/03_runtime/evidence/21_`, `work/01_data_profiling/data_findings.md`.