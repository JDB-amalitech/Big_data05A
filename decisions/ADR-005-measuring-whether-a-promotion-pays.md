# ADR-005: How we measure whether a promotion pays

**Status:** Accepted · **Date:** 2026-12-18

## Context
Adwoa's report counted activity inside each promotion with no comparison, missed renamed event
types (43 of 43 new-platform promotions showed 0 views) and used uncorrected discounts.
There is no product cost data, so profit cannot be measured; only revenue after discount.

## Options considered
1. Sales inside the 2-hour window only (Adwoa's approach): no baseline.
2. 2-hour window vs the same hours in earlier weeks: shows the spike, but cannot see customers
   who wait for the sale or buy less afterwards.
3. **7 days around the promotion vs the same 7 days in up to 4 earlier weeks without a promotion.**

## Decision
- `pays` is decided on the **7-day** net uplift (revenue after the corrected discount); the
  2-hour uplift is kept to show the spike.
- Normal weeks overlapping a promotion of the same category (or an ALL promotion) are dropped. For
  the 2-hour comparison, any overlapping promotion is dropped: FREEGIFT lines appear across the store.
- Revenue counts delivered lines. Pending lines (month-end exports that were never updated) count at
  the **measured settle rate of 90.7%** (31,012 lines from the Nov 2025 re-export). `certain` says
  whether the verdict holds if none or all of them settle.
- FREEGIFT lines (price 0) are not sales; the bulk buyer is excluded.

## Consequences
- 70 of 74 promotions pay (57 certainly); 3 do not; 1 has no baseline (the first promotion).
- The 3 that do not pay all fall in the New Year week, compared with December peak weeks: partly
  a season effect the method cannot fully separate.
- The 7-day uplift (GHS 283,953,966.41) exceeds the 2-hour uplift (GHS 266,662,738.64), so sales around
  promotions do not dip.
- Without product costs, "pays" means more revenue after discount, not more profit.

## Evidence
`work/04_promotions/evidence/` 01–06.