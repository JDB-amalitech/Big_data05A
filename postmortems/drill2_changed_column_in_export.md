# Post-mortem: changed column in a new export (drill 2)

**Date:** 2026-12-18 · **Type:** planned drill · **Status:** resolved: the pipeline stopped as designed

## Summary
A new-platform clickstream export arrived in which `price_pesewas` had been renamed to
`price_minor`. The contract check found it before any data was read and stopped the September
2026 job with a message naming the file, the missing column and the new one. No table changed.
A second export with an extra column (`loyalty_tier`) was accepted with a warning, because
nothing the pipeline uses was missing.

## How it was run
Changed copies were made in the drill folder (`/home/jovyan/lake/drills`) from one dev file;
the generator's files were only read. The real month job was pointed at a full copy of the
dev data containing the renamed file.

## Results
| Case | Contract check | Effect on the tables |
|---|---|---|
| extra column `loyalty_tier` | warning, accepted | none needed: the column is not used yet |
| `price_pesewas` renamed to `price_minor` | stopped: "missing: price_pesewas, new: price_minor (int64)" | none: September stayed at 5,429,284 events, commit times unchanged |

## Why it worked
- The contract check reads only file footers and runs before any read or write.
- Explicit schemas: a column the pipeline needs cannot silently become null.
- Extra columns are tolerated, so harmless additions do not stop the business.

## What could go wrong
- A rename where the new column has the same name and type but a different meaning
  (for example pesewas sent as cedis) would pass the check. That is caught by value checks,
  such as the price ratio checks used in profiling, not by schema checks.

## Actions
| Action | Owner | Status |
|---|---|---|
| Runbook: on "STOPPED: missing columns", add a mapping for the new layout in `unify_new_events`, then re-run the affected month | pipeline team | done (`runbooks/recovery.md`) |
| Keep the drill folder out of the generator's data folders | pipeline team | in place |

## Evidence
`work/07_drills/evidence/06_drill2_exports.txt` … `10_drill2_after.txt`