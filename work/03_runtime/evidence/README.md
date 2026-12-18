# Runtime evidence index

All runs inside the `spark` container (4 CPUs, 6 GB, limits unchanged), full history unless marked dev.
Times are `real` in seconds (e.g. `real 1m43.302s` = 103.3 s). Before/after pairs were run on the same day;
from `14_` onwards the two settings were alternated run by run, because laptop load drifted during the day.

| Files | Experiment | Result |
|---|---|---|
| `03_` run1–3 | Nov 2025, defaults (200 shuffle partitions, `hash` writes) | 260.4 / 215.2 / 237.3 s, median 237.3 s |
| `05_` | stage report of the baseline | duplicate check 82.7 s with 200 tasks; write 30.8 s with 1 task; all stages 194.7 s; spill 0 MB |
| `06_` run1–3 | shuffle partitions 200 → 16 (2026-12-16) | 245.8 / 275.3 / 192.8 s, median 245.8 s (noise larger than the effect) |
| `07_` | stage report, 16 partitions | duplicate check 57.3 s with 16 tasks; all stages 151.2 s |
| `08_` | events file layout before | Nov 2025: 1 file, 80.3 MB |
| `09_` run1–3 | write mode `none` (2026-12-17) | 93.6 / 103.3 / 106.5 s, median 103.3 s |
| `10_` | stage report, `none` | write 15.9 s with 16 tasks |
| `11_` | events file layout after | Nov 2025: 16 files, 5.5 MB each, 87.7 MB total |
| `12_` run1–3 | write mode `hash`, same day as `09_` | 136.8 / 142.2 / 132.6 s, median 136.8 s |
| `13_` | stage report, `hash` | write 6.9 s + 19.6 s with 1 task = 26.5 s |
| `14_` none/hash run1–3 | largest month Aug 2026, alternated | none 102.8 / 111.5 / 136.6 s, median 111.5 s; hash 123.4 / 127.5 / 118.6 s, median 123.4 s |
| `15_` true/false run1–3 | AQE on vs off, alternated | on 90.6 / 99.6 / 98.7 s, median 98.7 s; off 104.6 / 98.4 / 97.4 s, median 98.4 s |
| `16_` | stage report, AQE off | stages identical to `10_` (16 tasks); all stages 77.6 s |
| `17_` | dev rebuild after tuning (smoke test) | 157.3 s; events 2,156,785 + 8,288 = 2,165,073; orders 101,727 + 4,296 = 106,023 |
| `18_` | full rebuild, tuned settings | 1,941.0 s; events 107,493,310 + 430,078 = 107,923,388; orders 5,089,479 + 220,811 = 5,310,290 |
| `19_`, `20_` | xxhash duplicate check, not alternated | median 146.6 s: laptop drifting, no conclusion drawn |
| `21_` | Feb 2026 with xxhash (correctness) | 4,419,701 clean, 429,495 duplicate: identical to `18_` |
| `22_` | sha2 re-run, same afternoon | median 177.8 s: the same code that took 98.7 s in `15_` (drift) |
| `24_`, `26_`, `28_` | lake size before/after maintenance | `kk` 8.1 GB → 4.1 GB; `kk_audit` 409 MB → 91 MB |
| `25_` | maintenance run 1 (`--keep-days 0`) | events 384 → 24 files, 2,026.2 → 1,847.6 MB; snapshots 191 → 5; 484.6 s |
| `27_` | maintenance run 2 | nothing to do: 0 rewritten, 0 expired, 0 orphans; 105.8 s |
| `29_` xxhash/sha2 run1–3 | duplicate check, alternated | xxhash 126.6 / 92.4 / 104.7 s, median 104.7 s; sha2 127.3 / 111.6 / 124.3 s, median 124.3 s |
| `30_` | dev rebuild, 3 months per pass (correctness) | 202.3 s; same reconciliation as `17_` |
| `31_` | full rebuild, xxhash + 3 months per pass | 1,408.1 s (target 1,200 s, missed by 208.1 s); same reconciliation as `18_` |
| `32_` | maintenance after `31_` | events 384 → 24 files; snapshots 60 → 5; 328.0 s |

Stage reports come from `../stage_report.py`, which reads the Spark history server.