# Data findings: Kloud Kart two-year history

Every problem found in the raw exports, how it was detected, how many rows it
touches, and what it would do to Nana's promotion numbers if nobody fixed it.
Problems are ranked by danger to the promotion decision. The list ends with the
things that looked wrong but are not, and a row-by-row reconciliation.

- **Data profiled:** development copy `/home/jovyan/data/dev` (`Enter your pin`, `--scale 0.02`, 2% of the full history). Every count below is from this copy; full-history counts come from the pipeline's reconciliation later.
- **Date:** 2026-12-15, Africa/Accra (GMT)
- **Evidence:** `profiling.ipynb` in this folder. Each check has an ID (A1, B2 …); the notebook section with the same ID holds the code and its output.
- **Read-only:** profiling only read the exports; nothing in `/home/jovyan/data` was changed.

## 1. What Nana needs, and which checks protect it

| Nana's number (brief) | Checks that affect it |
|---|---|
| Views, cart adds, purchases per promotion | A1–A3, B1–B4, B7 |
| Orders and revenue net of discount per promotion | C1–C6, B5, D1 |
| Comparison with comparable ordinary days | B1b, B3, D2 |
| Finance's corrections, with before/after | C6, D3 |
| Every raw row accounted for | B3, C2, E1, E2 |

## 2. Problems, ranked by danger to the promotion decision

| Rank | ID | Problem | Rows affected (dev copy) | Effect on Nana's numbers if uncaught | Planned handling in the pipeline |
|---|---|---|---|---|---|
| 1 | F1 | Event names renamed on the new platform | 1,086,982 views and 148,089 cart adds use the new names | Views and cart adds read as 0 for every promotion from 14 Jul 2025 | Map both vocabularies to one set of names; stop on any unknown name |
| 2 | F2 | November 2025 order lines exported twice, with different statuses | 4,296 lines | Those lines' revenue is counted twice, in the month of Black Friday 2025 | Keep one row per `(order_id, line_no)`: the latest export |
| 3 | F3 | App orders recorded one hour late, Mar 2025 – Apr 2026 | all app orders in those 14 months | Orders and revenue fall in the wrong 2-hour promotion window | Subtract one hour from app orders in that period; verify against purchase clicks |
| 4 | F4 | One promotion's app discounts not recorded | 28 lines, promotion `FS2603A` | That promotion's revenue net of discount is overstated | Apply Finance's corrections |
| 5 | F5 | Finance's correction list contains repeated rows and rows for orders that do not exist | 2 repeated rows, 5 rows for missing lines, out of 35 | A merge fails on the repeats or silently ignores the orphans | Remove exact repeats; reject orphans with a reason; then merge |
| 6 | F6 | Month-end orders exported before they settled (`pending`) | about 70% of lines on days 27–31 | Revenue of month-end promotions cannot be fully verified | Report `pending` lines separately as unsettled |
| 7 | F7 | Events re-sent as an extra file | 8,242 rows | Views and purchases of 9–12 Feb 2026 inflated; distorts nearby normal-day comparisons | Keep one row per `event_id` |
| 8 | F8 | Folders are grouped by arrival date, not event date | 35,086 rows in the July 2025 folder include 28–30 Jun events | Rebuilding one month from its own folder only loses late rows | Read the month's folders plus the next days; filter on event time |
| 9 | F9 | The same values are written differently in the two eras | see section 3, F9 | Prices ×100; anonymous shoppers look like one customer `0`; customers cannot be joined across eras | Normalise prices, customer IDs and anonymous markers |
| 10 | F10 | No data on 12–13 Jul 2025 | 0 rows on 2 days | Those days look like zero sales | Exclude them from normal-day baselines |
| 11 | F11 | Thousands of tiny files from the early new exporter | about 8,800 files | No wrong numbers; slow reads | Compact in the curated tables |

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
- Every repeated line sits in both `export_date=2025-12-02` (the regular November export) and `export_date=2026-01-05` (an extra export). The extra export holds 4,295 November lines and 1 December line.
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

Exports are made on the 2nd of the following month, so orders from the last week had not settled. On settled days about 6% of lines end cancelled and 3.5% returned (check C3, days 2–23), so a share of month-end `pending` revenue may never be earned. November 2025 is the exception: its re-export (F2) has final statuses.

### F7. Re-sent events (checks B3, B3b)

- Old platform: 713,521 rows, 0 repeated `event_id`. New platform: 1,451,552 rows, 1,443,310 unique, **8,242** repeated.
- The copies are identical in every column checked (`event_id`, `event_ts`, `event_type`, `customer_id`, `product_id`).
- All 8,242 extra copies are in one file: `clickstream/ingest_date=2026-02-16/part-00001-resend.parquet`. The originals are in the folders of 10–15 Feb.
- Events re-sent, by event date: 9 Feb 2, 10 Feb 2,407, 11 Feb 2,884, 12 Feb 2,949 (total 8,242).

### F8. Folder date is arrival date (checks B1, B4)

- The old layout's July 2025 folder holds 35,086 rows with event dates from **28 Jun to 11 Jul 2025**: June events that arrived in July.
- New platform, days between an event and the folder it arrived in: 0 days 1,259,720; 1 day 157,084; 2 days 21,133; 3 days 5,373. The rows at 4–7 days (2,949 + 2,884 + 2,407 + 2 = 8,242) are exactly the re-sent copies of F7, so ordinary lateness is **at most 3 days**.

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

### F11. Tiny files (pre-validation)

The dev copy has 9,224 Parquet files for 0.08 GB; 8,855 of them were written between the generator's `2025-07-01` and `2025-11-01` progress lines. New-platform file names start with `mb-` (micro-batch). See `../report_on_adwoa_claims/report_on_adwoa_claims.md`, section 7.

## 4. Looked wrong, but is not

| ID | Looked like | Actually | Evidence |
|---|---|---|---|
| D-1 | Old and new timestamps disagree (no zone vs UTC) | Same instant: Ghana is UTC+0 all year with no daylight saving | C4: web and WhatsApp gaps of 38–42 s in both eras |
| D-2 | Lagos customers (UTC+1) cause the one-hour shift | The shift is the app channel, in every city | C4b |
| D-3 | 223 order lines at price 0 | Free gifts, all with promotion code `FREEGIFT` | C5 |
| D-4 | Lines of 20–200 items | One bulk buyer, `100001` / `C0100001`: 477 + 222 = 699 lines. Real revenue, reported separately so one buyer cannot drive a promotion's result | C5 |
| D-5 | One product with 14.4% of all product events (the next 11.5%) | Real best-sellers. Causes uneven work across tasks, not wrong numbers | B8 |
| D-6 | About 31% of shoppers with no customer ID | Guest shoppers; the same share in both eras | B6 |
| D-7 | Folders dated after the history ends (up to 3 Oct 2026) | Late arrivals of September events | A1, F8 |
| D-8 | Possible duplicate products or overlapping promotions | None: 1,200 products with 1,200 unique IDs; 74 promotions (72 category flash sales, 2 `ALL` Black Fridays), no overlaps | D1, D2 |

## 5. Reconciliation (dev copy)

| Source | Raw rows | Unique rows | Removed | Reason |
|---|---|---|---|---|
| Events | 713,521 + 1,451,552 = 2,165,073 | 2,156,831 | 8,242 | identical re-sent copies (F7) |
| Order lines | 106,023 | 101,727 | 4,296 | older copy of the November re-export (F2) |
| Corrections | 35 | 28 usable | 2 + 5 | exact repeats; lines that do not exist (F5) |

Cross-checks:
- **2,156,831** unique events equals the event count the generator reported for this copy (`../report_on_adwoa_claims/evidence/01_generate_dev.txt`).
- Files read: 10 old + 9,188 new = 9,198 clickstream files, the number Adwoa's script reported reading.
- **E1:** 101,727 unique purchase events = 101,727 unique order lines.
- **E2:** 0 product IDs in the events are missing from the product catalogue, so every product event can be given a category.