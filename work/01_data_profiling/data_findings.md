# Data findings: Kloud Kart two-year history

Every problem found in the raw exports, how it was detected, how many rows it
touches, what it would do to Nana's promotion numbers if nobody fixed it, and
how the pipeline now handles it. Problems are ranked by danger to the promotion
decision. The file ends with the things that looked wrong but are not, the
verified results of the cleaning pipeline, and a row-by-row reconciliation.

- **Data:** development copy `/home/jovyan/data/dev` (`enter pin`, `--scale 0.02`, 2% of the full history). Every count below is from this copy; full-history counts are added from the full rebuild's reconciliation (`../03_runtime/`).
- **Dates:** profiling 2026-12-15; pipeline checks 2026-12-16; Africa/Accra (GMT)
- **Evidence:**
  - profiling: `profiling.ipynb` in this folder; each check has an ID (A1, B2 …) and the notebook section with the same ID holds the code and its output
  - pipeline: `../02_pipeline_checks/evidence/` (job outputs) and `../02_pipeline_checks/checks.ipynb` (Iceberg snapshots, F12 check)
  - pipeline code: `../jobs/`
- **Read-only:** neither profiling nor the pipeline changes anything in `/home/jovyan/data`; cleaned rows go to the Iceberg catalog `lake`.

## 1. What Nana needs, and which checks protect it

| Nana's number (brief) | Checks that affect it |
|---|---|
| Views, cart adds, purchases per promotion | Folder layouts; Columns and types, old vs new; When each source switched; Dates in the old July folder; Event names in each era; Duplicate event IDs; Days between an event and its arrival folder; Time zone, old vs new |
| Orders and revenue net of discount per promotion | The extra 5 Jan 2026 export; Order lines exported twice; Status by day of month; Order time vs purchase-click time (and by city); Zero-price lines and large quantities; Promo code but zero discount; Price units, cedis vs pesewas; Product IDs unique in the catalogue |
| Comparison with comparable ordinary days | Days with no data (12–13 Jul 2025); Duplicate event IDs; Promotion dates and overlaps |
| Finance's corrections, with before/after | Promo code but zero discount; Finance's correction list (repeats, lines that don't exist) |
| Every raw row accounted for | Duplicate event IDs; Order lines exported twice; Purchase clicks vs order lines; Event products exist in the catalogue; Events outside the history period |

## 2. Problems, ranked by danger to the promotion decision

Status: ✅ handled and verified · ⏳ planned for a later step.

| Rank | ID | Problem | Rows affected (dev copy) | Effect on Nana's numbers if uncaught | Handling in the pipeline (`../jobs/`) | Status |
|---|---|---|---|---|---|---|
| 1 | F1 | Event names renamed on the new platform | 1,086,982 views and 148,089 cart adds use the new names | Views and cart adds read as 0 for every promotion from 14 Jul 2025 | Both vocabularies mapped to one set of names; any unknown name labelled `rejected: unknown event type` and quarantined (`cleaning.py` → `event_name`, `label_events`) | ✅ |
| 2 | F2 | November 2025 order lines exported twice, with different statuses | 4,296 lines | Those lines' revenue is counted twice, in the month of Black Friday 2025 | One row per `(order_id, line_no)`, the latest export kept; older copy labelled `superseded by later export` and quarantined (`cleaning.py` → `label_orders`) | ✅ |
| 3 | F3 | App orders recorded one hour late, Mar 2025 – Apr 2026 | 25,469 app order lines | Orders and revenue fall in the wrong 2-hour promotion window | One hour subtracted from app orders in the exports dated 2 Apr 2025 – 2 May 2026; recorded time kept in `order_ts_recorded`, flag `ts_adjusted` (`cleaning.py` → `fix_app_clock`) | ✅ |
| 4 | F4 | One promotion's app discounts not recorded | 28 lines, promotion `FS2603A` | That promotion's revenue net of discount is overstated | Apply Finance's corrections with a merge; before/after by time travel | ⏳ corrections step |
| 5 | F5 | Finance's correction list contains repeated rows and rows for orders that do not exist | 2 repeated rows, 5 rows for missing lines, out of 35 | A merge fails on the repeats or silently ignores the orphans | Remove exact repeats; quarantine orphans with a reason; then merge | ⏳ corrections step |
| 6 | F6 | Month-end orders exported before they settled (`pending`) | about 70% of lines on days 27–31; 11,042 clean lines in total | Revenue of month-end promotions cannot be fully verified | Kept as exported (the status is true); reported separately as unsettled | ⏳ promotion table |
| 7 | F7 | Events re-sent as an extra file | 8,242 rows | Views and purchases of 9–12 Feb 2026 inflated; distorts nearby normal-day comparisons | One row per `event_id`, the copy from the earliest file kept on every run; extra copies labelled `duplicate` and quarantined (`cleaning.py` → `label_events`) | ✅ |
| 8 | F8 | Folders are grouped by arrival date, not event date | 35,086 rows in the July 2025 folder include 28–30 Jun events | Rebuilding one month from its own folder only loses late rows | A month reads its folders plus the next month's old-layout folder and 7 extra days of new-layout folders, then keeps rows by event time (`sources.py` → `event_folders_for_month`, `LATENESS_DAYS`) | ✅ |
| 9 | F9 | The same values are written differently in the two eras | see section 3, F9 | Prices ×100; anonymous shoppers look like one customer `0`; customers cannot be joined across eras | Each era read with its own schema, then unified: prices ÷ 100, `0` → empty, `C0100001` → 100001, both timestamps → UTC (`schemas.py`; `cleaning.py` → `unify_old_events`, `unify_new_events`, `unify_new_orders`) | ✅ |
| 10 | F10 | No data on 12–13 Jul 2025 | 0 rows on 2 days | Those days look like zero sales | Excluded from normal-day baselines | ⏳ promotion table |
| 11 | F11 | Thousands of tiny files from the early new exporter | about 8,800 files | No wrong numbers; slow reads (months Jul–Oct 2025 take 15–23 s on dev, other months 9–16 s) | Curated tables are written per month; compaction and layout experiments later | 🟡 partly |
| 12 | F12 | Events dated after the history ends | 46 rows, all on 1 Oct 2026 | No promotion is affected; table totals would disagree with the reconciliation | Labelled `outside history range` and quarantined under month `2026-09` (`cleaning.py` → `label_events`; `ingest_month.py` → `process_month`) | ✅ |

Two further safeguards, not tied to a finding in today's data:

| Safeguard | Behaviour | Where |
|---|---|---|
| Contract check on every raw file before reading | Accepts extra or reordered columns (warns); stops the job loudly, before anything is read or written, if a column is missing, renamed or retyped | `sources.py` → `check_contract` |
| Same `event_id` with different content | Labelled `conflict: same id, different content` and quarantined instead of hidden as a duplicate (0 rows today) | `cleaning.py` → `label_events` |

## 3. Evidence for each problem

### F1. Event names renamed (checks B2, Adwoa's report check)

| Event | Old platform | New platform |
|---|---|---|
| views | `page_view` 534,569 | `view` 1,086,982 |
| cart adds | `cart_add` 72,714 | `add_to_cart` 148,089 |
| searches | `search` 44,708 | `search` 90,811 |
| purchases | `purchase` 33,537 | `purchase` 68,589 |
| wishlists | `wishlist` 27,993 | `wishlist` 57,081 |
| **total rows** | **713,521** | **1,451,552** |

- Share of views under the new name: 1,086,982 ÷ (534,569 + 1,086,982) = 1,086,982 ÷ 1,621,551 = **67.0%**. Cart adds: 148,089 ÷ 220,803 = **67.1%**.
- Adwoa's report (`work/baseline_report.csv`, dev run): **43 of 43** promotions starting on or after 14 Jul 2025 show 0 views; **0 of 31** before that date do.

### F2. November 2025 exported twice (checks C1, C2)

- 106,023 order lines read; 101,727 unique `(order_id, line_no)`; 106,023 − 101,727 = **4,296** repeated.
- Every repeated line sits in both `export_date=2025-12-02` (the regular November export) and `export_date=2026-01-05` (an extra export). The extra export holds 4,295 lines dated November and 1 dated December as recorded; after the F3 clock fix all 4,296 fall in November.
- The copies differ in status. Every `pending` line in the first export has a final status in the second:

| Status | `2025-12-02` | `2026-01-05` | Change |
|---|---|---|---|
| pending | 563 | 0 | −563 |
| delivered | 3,375 | 3,886 | +511 |
| cancelled | 230 | 263 | +33 |
| returned | 128 | 147 | +19 |

511 + 33 + 19 = 563. Because the copies are not identical, a plain "drop duplicates" would not remove them; the latest export is kept because it carries the settled status.

### F3. App orders recorded one hour late (checks C4, C4b)

- Each purchase click carries an `order_id`, so order time − click time can be measured for every order.
- Median gap: **38–42 s** for web and WhatsApp in every month; the same for app, except **March 2025 to April 2026**, when app orders show **3,639–3,641 s** (one hour plus about 40 s).
- The shift starts four months before the platform change (14 Jul 2025) and ends after it, so it is not caused by the new platform.
- The gap is the same in every city (check C4b), so it is caused by the app channel, not by location.
- Consistent with two side observations: the one December line in the November re-export (F2), and the 0.5% `pending` share on day 1 of the month (F6). Both fit late-evening app orders pushed past midnight.
- Rule used in the pipeline: each monthly export holds the previous month's orders, so the affected orders are the app lines in exports dated **2 Apr 2025 – 2 May 2026** (including the 5 Jan 2026 re-export). Verified in section 6.

### F4. Unrecorded app discounts (check C6)

- **28** order lines carry a promotion code (not `FREEGIFT`) and a price but a discount of 0. All 28 belong to promotion **`FS2603A`** and to the **app** channel.

### F5. Finance's correction list (check D3)

- `corrections/finance_corrections.csv`: **35** rows, **33** distinct, so **2** rows are exact repeats.
- **5** rows refer to order lines that do not exist in any export: order IDs of the form `KK-9xxxxxxx`, all with reason `customer complaint refund`.
- 35 − 2 − 5 = **28** usable corrections, the same count as the 28 lines in F4. The key-by-key match is to be confirmed when the corrections are merged.

### F6. Month-end orders not yet settled (check C3)

Share of `pending` lines by day of the month (regular monthly exports only):

| Day of month | 1 | 2–23 | 24 | 25 | 26 | 27–31 |
|---|---|---|---|---|---|---|
| `pending` share | 0.5% | 0.0% | 5.9% | 5.9% | 30.7% | 69.3–70.9% |

Exports are made on the 2nd of the following month, so orders from the last week had not settled. On settled days about 6% of lines end cancelled and 3.5% returned (check C3, days 2–23), so a share of month-end `pending` revenue may never be earned. November 2025 is the exception: its re-export (F2) has final statuses. After cleaning, **11,042** of 101,727 clean lines (10.9%) are `pending`.

### F7. Re-sent events (checks B3, B3b)

- Old platform: 713,521 rows, 0 repeated `event_id`. New platform: 1,451,552 rows, 1,443,310 unique, **8,242** repeated.
- The copies are identical in every column checked (`event_id`, `event_ts`, `event_type`, `customer_id`, `product_id`); the pipeline's `conflict` label also finds 0 copies with different content.
- All 8,242 extra copies are in one file: `clickstream/ingest_date=2026-02-16/part-00001-resend.parquet`. The originals are in the folders of 10–15 Feb.
- Events re-sent, by event date: 9 Feb 2, 10 Feb 2,407, 11 Feb 2,884, 12 Feb 2,949 (total 8,242).

### F8. Folder date is arrival date (checks B1, B4)

- The old layout's July 2025 folder holds 35,086 rows with event dates from **28 Jun to 11 Jul 2025**: June events that arrived in July.
- New platform, days between an event and the folder it arrived in: 0 days 1,259,720; 1 day 157,084; 2 days 21,133; 3 days 5,373. The rows at 4–7 days (2,949 + 2,884 + 2,407 + 2 = 8,242) are exactly the re-sent copies of F7, so ordinary lateness is **at most 3 days**. The pipeline reads 7 extra days, which covers the re-sent copies too.

### F9. Same values written differently (checks A1, A2, A3, B5, B6, C5)

| What | Old | New | From | Evidence |
|---|---|---|---|---|
| Clickstream folders | `year=YYYY/month=MM`, by month | `ingest_date=YYYY-MM-DD`, by day | 14 Jul 2025 (447 daily folders, 14 Jul 2025 – 3 Oct 2026, none missing) | A1, A3 |
| Event price | `price_ghs`, cedis | `price_pesewas`, pesewas | 14 Jul 2025 | A2; B5: median event price ÷ list price = 1.0 (old), 100.0 (new), 1.0 (new ÷ 100) |
| Event time type | timestamp without time zone | timestamp in UTC | 14 Jul 2025 | A2 (see decoy D-1) |
| Extra column | none | `app_version` | 14 Jul 2025 | A2 |
| Anonymous shopper | `customer_id` empty: 223,708 rows (31.4%) | `customer_id` = 0: 452,687 rows (31.2%) | 14 Jul 2025 | B6 |
| Order `customer_id` | number, e.g. `100001` | text, e.g. `C0100001` | export of 2 Aug 2025 (July orders onwards) | A3, C5 |

The two sources switch at different points: the clickstream on 14 Jul 2025, the orders with the export of 2 Aug 2025, which already covers all of July.

### F10. Cut-over weekend (checks B1, B1b)

The last old-platform event is on 11 Jul 2025; the earliest new-platform event is at 2025-07-14 00:22:52 UTC; neither layout has an event dated 12 or 13 Jul 2025 (a Saturday and Sunday).

### F11. Tiny files (pre-validation, rebuild timings)

The dev copy has 9,224 Parquet files for 0.08 GB; 8,855 of them were written between the generator's `2025-07-01` and `2025-11-01` progress lines. New-platform file names start with `mb-` (micro-batch). See `../report_on_adwoa_claims/report_on_adwoa_claims.md`, section 7. In the dev rebuild, the months that read these files (2025-07 to 2025-10: 1,287–3,664 files each) took 15.0–23.0 s; months reading 20–50 files took 9.0–16.4 s, apart from the first month (38.3 s), which includes Spark's start-up.

### F12. Events dated after the history ends (found by the rebuild reconciliation)

- The first full rebuild held 2,156,785 events, 46 fewer than the 2,156,831 unique events profiled. The missing rows were clean events that belong to no month of the history.
- Check (`../02_pipeline_checks/checks.ipynb`): **46** clean events dated **1 Oct 2026**: 35 `view`, 5 `cart_add`, 3 `search`, 3 `wishlist`; **no purchases**, so no order is affected.
- All 46 are anonymous: removing them lowered new-platform clean events from 1,443,310 to 1,443,264 while rows with a customer stayed at 993,365.
- Most likely browsing sessions that began late on 30 Sep 2026 and ran past midnight. They are real events outside the history the brief defines (1 Oct 2024 – 30 Sep 2026), so they are kept out of the curated tables and stored with their reason.

## 4. Looked wrong, but is not

These are kept exactly as exported; changing them would make the numbers wrong.

| ID | Looked like | Actually | Evidence |
|---|---|---|---|
| D-1 | Old and new timestamps disagree (no zone vs UTC) | Same instant: Ghana is UTC+0 all year with no daylight saving | C4: web and WhatsApp gaps of 38–42 s in both eras |
| D-2 | Lagos customers (UTC+1) cause the one-hour shift | The shift is the app channel, in every city | C4b |
| D-3 | 223 order lines at price 0 | Free gifts, all with promotion code `FREEGIFT` | C5 |
| D-4 | Lines of 20–200 items | One bulk buyer, `100001` / `C0100001`: 477 + 222 = 699 lines. Real revenue, reported separately so one buyer cannot drive a promotion's result | C5 |
| D-5 | One product with 14.4% of all product events (the next 11.5%) | Real best-sellers. Causes uneven work across tasks, not wrong numbers | B8 |
| D-6 | About 31% of shoppers with no customer ID | Guest shoppers; the same share in both eras (31.4% old, 31.2% new, before and after cleaning) | B6, section 6 |
| D-7 | Folders dated after the history ends (up to 3 Oct 2026) | Late arrivals of September events (and the 46 events of F12) | A1, F8, F12 |
| D-8 | Possible duplicate products or overlapping promotions | None: 1,200 products with 1,200 unique IDs; 74 promotions (72 category flash sales, 2 `ALL` Black Fridays), no overlaps | D1, D2 |

## 5. Where removed rows go (quarantine)

No row is deleted silently. The cleaning labels every row with an `outcome`; only `clean` rows are written to the curated tables, and every other row is stored in **`lake.kk_audit.rejected_rows`** with its reason (`outcome`), key (`event_id`, or `order_id#line_no`), source file, the full row as JSON, and the time it was written. Each month's quarantined rows are replaced, never appended, when the month is re-run (`ingest_month.py` → `quarantine`).

| Outcome label | Source | Finding | Dev rows |
|---|---|---|---|
| `duplicate` | events | F7 | 8,242 |
| `outside history range` | events | F12 | 46 |
| `superseded by later export` | order lines | F2 | 4,296 |
| `conflict: same id, different content` | events | safeguard | 0 |
| `rejected: unknown event type` | events | F1 safeguard | 0 |
| `rejected: missing key`, `rejected: unknown status`, `rejected: unreadable customer_id` | order lines | F9 safeguard | 0 |

Known limit: a row with no timestamp at all could not be placed in a month and would not reach the quarantine. There are 0 such rows (the reconciliation in section 7 balances exactly).

## 6. Verified results of the cleaning pipeline (dev copy)

Evidence: `../02_pipeline_checks/evidence/` (outputs of the jobs below).

**Events** (`check_clean_events.py`): contract check passed for 9,198 files; outcomes `clean` 2,156,785, `duplicate` 8,242, `outside history range` 46.

| Event type | Old platform | New platform |
|---|---|---|
| view | 534,569 | 1,080,776 |
| cart_add | 72,714 | 147,235 |
| search | 44,708 | 90,285 |
| purchase | 33,537 | 68,190 |
| wishlist | 27,993 | 56,778 |
| **total** | **713,521** | **1,443,264** |

Only the five canonical names remain in both eras. Anonymous shoppers after cleaning: 713,521 − 489,813 = 223,708 (31.4%) old; 1,443,264 − 993,365 = 449,899 (31.2%) new.

**Order lines** (`check_clean_orders.py`): contract check passed for 25 files; outcomes `clean` 101,727, `superseded by later export` 4,296. Clean statuses: delivered 81,919, pending 11,042, cancelled 5,557, returned 3,209. App lines shifted by F3: 25,469 of 43,897 (58.0%), consistent with 14 of 24 months.

Proof of the F3 fix, seconds between the purchase click and the corrected order time:

| Channel | Min | Median | Max | Orders |
|---|---|---|---|---|
| app | 5 | 40 | 59 | 25,069 |
| web | 5 | 40 | 59 | 27,081 |
| whatsapp | 5 | 40 | 59 | 5,759 |

An uncorrected app order would show about 3,600 s; a wrongly corrected one a negative gap. Neither occurs.

**Curated tables** (`rebuild_all.py`, all 24 months, 342.5 s on dev): `lake.kk.events` 2,156,785 rows, `lake.kk.order_lines` 101,727 rows, `lake.kk_audit.rejected_rows` 8,288 event rows and 4,296 order-line rows. The single-month job and the full rebuild produce the same counts.

**Idempotency** (`../02_pipeline_checks/checks.ipynb`, `lake.kk.events.snapshots`): re-running February 2026 committed one overwrite that added 88,361 rows and deleted 88,361 rows, leaving the table total unchanged at 181,892; other months were not touched.

## 7. Reconciliation (dev copy)

| Source | Raw rows | Clean (curated table) | Quarantined | Reason |
|---|---|---|---|---|
| Events | 713,521 + 1,451,552 = 2,165,073 | 2,156,785 | 8,242 + 46 = 8,288 | re-sent copies (F7); after the history ends (F12) |
| Order lines | 106,023 | 101,727 | 4,296 | older copy of the November re-export (F2) |
| Corrections | 35 | 28 usable (to be merged) | 2 + 5 | exact repeats; lines that do not exist (F5) |

Raw = clean + quarantined: 2,156,785 + 8,288 = 2,165,073 events; 101,727 + 4,296 = 106,023 order lines. Both are counted from the Iceberg tables, not from a job's printout.

Cross-checks:
- Clean events + events outside the history = 2,156,785 + 46 = **2,156,831**, the event count the generator reported for this copy (`../report_on_adwoa_claims/evidence/01_generate_dev.txt`).
- Files read: 10 old + 9,188 new = 9,198 clickstream files, the number Adwoa's script reported reading.
- **E1:** 33,537 + 68,190 = **101,727** clean purchase events = 101,727 clean order lines.
- **E2:** 0 product IDs in the events are missing from the product catalogue, so every product event can be given a category.

Here are the totals for the full history (1×), from your own evidence:

| What | Number | Where it comes from |
|---|---|---|
| Events the generator created | **107,493,893** | generator output (full history run) |
| Raw rows in the files | **107,923,388** | 107,493,893 events + 429,495 resent duplicate copies |
| Clean events (kept) | **107,493,310** | Spark and DuckDB, identical |
| Duplicates (quarantined) | **429,495** | the February 2026 resend |
| Outside history range (quarantined) | **583** | events dated before Oct 2024 or after Sep 2026 |
| Size on disk | **2.16 GB**, 9,255 files | generator output |

How the numbers fit together:
- **clean + outside = generator events:** 107,493,310 + 583 = **107,493,893**
- **generator events + duplicates = raw rows:** 107,493,893 + 429,495 = **107,923,388**

So "107.9 million" in my table means the **raw rows read (107,923,388)**. That's what both engines had to process.

For comparison, the **2× data** we just generated:

| What | 1× (real history) | 2× (generator maximum) |
|---|---|---|
| Events created | 107,493,893 | 215,138,822 |
| Size on disk | 2.16 GB | 4.13 GB |
| Files | 9,255 | 9,279 |

The 2× raw-row total (events + its own duplicates) will show up in the DuckDB and Spark outputs when you run them. Both must show the same number.
### Measured on dev data (scale 0.02); full-history results are in section 8
## 8. Full-history results (scale 1.0)

Sections 1–7 were measured on the dev data (scale 0.02). The pipeline was then run on the full
history; every raw row is accounted for.

| Source | Raw rows | Kept (curated) | Quarantined, with reason | Evidence |
|---|---|---|---|---|
| events | 107,923,388 | 107,493,310 | 430,078 = 429,495 duplicate + 583 outside history range | `work/03_runtime/evidence/31_rebuild_full_xxhash_3pp.txt` |
| order lines | 5,310,290 | 5,089,479 | 220,811 superseded by later export (Nov 2025 re-export) | same |
| Finance corrections | 1,891 | 1,884 applied | 7 = 5 orphan (no such order line) + 2 duplicate | `work/02_pipeline_checks/evidence/06_`–`09_` |

- Clean events + outside-range events = 107,493,310 + 583 = **107,493,893**, exactly the number of
  events the generator reported.
- **F12 at full scale:** 583 events fall outside 1 Oct 2024 – 30 Sep 2026: 113 before the start
  (10 of them in the `year=2024/month=09` folder, read only for the first month) and 470 after the end.
- **F7 at full scale:** all 429,495 duplicates are in February 2026 (`21_month_2026-02_xxhash_correctness.txt`).
- Corrections add GHS 347,582.51 of discount (113,329,123.69 → 113,676,706.20, `08_corrections_before_after.txt`).