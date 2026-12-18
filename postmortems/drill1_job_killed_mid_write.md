# Post-mortem: monthly job killed mid-write (drill 1)

**Date:** 2026-12-18 · **Type:** planned drill (simulates a crash) · **Status:** resolved

## Summary
The single-month job for March 2026 was killed with SIGKILL 75 s after it started, while it was
between writes. No table was left half-written and no data was lost. For about 10 minutes the
events table held the new run of March while order_lines still held the previous run. Re-running
the month (86.8 s) brought both tables back to one consistent run.

## Timeline (UTC)
| Time | Event |
|---|---|
| 12:56:29.737 | events for March 2026 committed (new snapshot) |
| 12:56:34 | job killed with SIGKILL (no clean-up), before order_lines were written |
| ~13:05 | state checked: counts unchanged, order_lines commit still from 10:02:54; 0 orphan files in all three tables |
| ~13:07 | recovery: March 2026 re-run, done in 77.2 s (real 86.8 s) |

## Impact
- No half-written month: Iceberg commits each table write all at once or not at all.
- Counts unchanged before, after the kill and after recovery: 4,951,418 events, 233,853 order lines, 1,884 corrected lines.
- Risk shown: the two tables came from different runs. With new raw data, events and order lines would have disagreed until the re-run.

## Detection
The run log stops after `order lines: {...}` with no `done in` line, and the job exits non-zero.
A run without a `done in` line is a failed run.

## What went well
- Per-table atomic commits: no partial month in any table.
- The month job is idempotent: recovery is one command, with an identical result.
- Corrections are re-applied inside the same job, so a re-run restores them.

## What could go wrong next time
- A kill after the order-lines write but before `apply_corrections` would leave March's 1,884
  corrected lines with the exported discount until the month is re-run.
- Files from a write interrupted mid-way become orphans. Nothing reads them; maintenance removes them after 3 days.

## Actions
| Action | Owner | Status |
|---|---|---|
| Runbook: after any failed or killed run, re-run the same month before anything reads the tables | pipeline team | done (`runbooks/recovery.md`) |
| Treat a run log without `done in` as failed | pipeline team | done (runbook) |
| Keep the maintenance job's orphan clean-up (files older than 3 days) | pipeline team | in place |

## Evidence
`work/07_drills/evidence/01_drill1_before.txt` … `05_drill1_after_recovery.txt`