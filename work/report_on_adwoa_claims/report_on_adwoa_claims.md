# Report on Adwoa's claims: does the promotion report really fail, and why?

**Cohort:** `cohort_1` (generator v2026.09) · **Runs:** 2026-12-15, Africa/Accra (GMT)
**Environment:** lab Docker stack. Adwoa's script runs in the `pandas` "laptop" service, pinned to 2 CPU and 2 GB of memory with no swap. The generator runs in the `spark` service (4 CPU, 6 GB).
**Script under test:** `analyst_promo_report.py`, unchanged.

## 1. Summary

- **Confirmed:** Adwoa's script fails on the full history. Two runs were killed by the kernel for running out of memory (exit code `137`), 29 s after start, while still loading files, before computing any promotion.
- **Confirmed:** it works on small data. Four runs on a 2% copy all completed and wrote 74 promotions.
- **New:** the 2 GB laptop runs it on at most **2%** of the history. It fails at **3%**, 5% and 100%.
- **Not supported:** "a bigger laptop would do", for this script as written. A rough estimate (section 5) puts the memory it needs for the full history at about **67–100 GiB**, far beyond a laptop.
- **Still open:** "rent a cluster". Nothing here tests Spark or a better single-machine approach; that is the next stage of the work.

## 2. The claims and the verdicts

| # | Claim (source: the brief) | Verdict | Evidence |
|---|---|---|---|
| C1 | The script "worked on a few months of data" | **Confirmed on small data.** Completes at scale 0.02 in 4 of 4 runs; scale 0.02 is a 2% sample of the whole two years, not literally "a few months" | `evidence/03_baseline_dev_runs.txt`, `evidence/05_baseline_dev_rerun.txt` |
| C2 | On the full history it "is killed for running out of memory on her laptop before it prints a line" | **Confirmed.** Exit `137` in 2 of 2 runs. It prints its progress line `reading 9,229 files …` and nothing after it | `evidence/04_baseline_history.txt`, `evidence/06_baseline_history_rerun.txt` |
| C3 | "A bigger laptop would do" | **Not supported for this script.** The 2 GB limit is exceeded at 3% of the data; the estimate for 100% is about 67–100 GiB | sections 4 and 5 |
| C4 | "Renting a cluster" is needed | **Open.** Not tested here | next stage |

## 3. Where it fails: the loading stage

In every failed run the last line printed is `reading N files from …/clickstream`. The next line the script would print, `loaded … events and … order lines`, never appears. So the process dies **while loading the clickstream files**, before the orders are read and before any per-promotion calculation.

This matches how the script loads data: `load_folder()` in `analyst_promo_report.py` reads every column of every Parquet file into a list of DataFrames and then concatenates them, so the whole history (plus a copy during the concatenation) must fit in memory at once.

## 4. Results by data size (the memory ladder)

Events, files and size come from the generator's own summary line; outcomes from the baseline runs.

| Copy | Scale | Events | Parquet files | Size on disk | Runs | Exit code | Wall time | Highest memory sampled | Outcome |
|---|---|---|---|---|---|---|---|---|---|
| `dev` | 0.02 | 2,156,831 | 9,224 | 0.08 GB | 4 | `0` (run D; A–C not captured) | 35.8 s (run D) | not sampled | **completed** |
| `s003` | 0.03 | 3,223,678 | 9,225 | 0.11 GB | 2 | `137` (run 1; run 2 not captured) | 41.9 s, 55.6 s | 1.541 GiB (run 2) | killed |
| `s005` | 0.05 | 5,375,020 | 9,225 | 0.15 GB | 1 | `137` | 49.0 s | 1.82 GiB | killed |
| `s010` | 0.1 | 10,768,351 | 9,229 | 0.26 GB | 0 | not run (already failing at 0.03) | | | |
| `s020` | 0.2 | 21,503,565 | 9,227 | 0.49 GB | 0 | not run | | | |
| `history` | 1.0 | 107,493,893 | 9,255 | 2.16 GB | 2 | `137`, `137` | 29.0 s (run 2) | 1.904 GiB | killed |

**Largest scale that survives: 0.02.** The limit lies between 0.02 (2,156,831 events) and 0.03 (3,223,678 events), so the laptop handles at most about **1/50th** of the history: 2,156,831 ÷ 107,493,893 = 2.0%.

**About the memory figures:** `docker stats` takes one reading about every 2–3 s, so every highest *sampled* value (1.541, 1.82 and 1.904 GiB of 2 GiB) is a lower bound, and the differences between them come from when the last reading happened, not from the data size. Exit code `137` shows each container reached its 2 GiB limit.

Evidence: `evidence/05`, `06`, `08`, `10` (baseline runs); `evidence/01`, `02`, `07`, `09` (generation); `evidence/06_mem_history.csv`, `evidence/08_mem_s005.csv`, `evidence/10_mem_s003.csv` (memory samples).

## 5. Estimate: how much memory would the full history need?

*An estimate, not a measurement. It assumes memory grows in proportion to the number of rows, which the ladder supports but does not prove.*

- Scale 0.03 **fails**, so loading needs **more than** 2 GiB ÷ 3,223,678 events = 2,147,483,648 B ÷ 3,223,678 ≈ **666 bytes per event** (orders and overhead included in the total).
- Scale 0.02 **completes**, so it needs **less than** 2,147,483,648 B ÷ 2,156,831 ≈ **996 bytes per event**.
- Full history: 107,493,893 events × 666–996 bytes ≈ **67–100 GiB of memory**.
- On disk the same data takes 2.16 GB ÷ 107,493,893 ≈ **20 bytes per event**. In memory it takes about **33–50 times more** (666 ÷ 20 ≈ 33; 996 ÷ 20 ≈ 50).

**What this means for the "bigger laptop" claim:** a laptop with 8, 16 or even 32 GB would still fail with this script. The size of the history on disk (2.16 GB) is not the problem; the way the script holds it in memory is. Whether a *different* single-machine approach would work is a separate question, tested in the next stage.

## 6. Limitations of this evidence

| # | Limitation | Effect on the conclusions |
|---|---|---|
| L1 | `s003` memory was sampled for run 2 only (one stray reading from run 1 is ignored); run 2's last reading, 1.338 GiB, was taken as the process was being killed | Peak reported from run 2 only; its failure is shown by the same stop line as run 1 |
| L2 | Exit code not captured for dev runs A–C and `s003` run 2 | No effect: A–C wrote their report (success), and `s003` run 2 stopped at the same line as run 1 (failure) |
| L3 | Peaks are sampled about every 2–3 s | Highest sampled values are lower bounds |
| L4 | Wall times of the same dev run varied from 32 s to 88 s (runs A–D) | Single timings are not reliable; later timing claims will use the median of repeated runs |
| L5 | The estimate in section 5 assumes linear growth | Treat 67–100 GiB as an order of magnitude |
| L6 | A run at scale 0.04 was also made; its capture was incomplete, so it is left out | None: 0.02 passing and 0.03 failing already bound the limit |

## 7. Side observations for the data profiling stage

These came up while validating the claims. They are hypotheses until profiling confirms them.

- **Possible duplicate events.** The generator reported 2,156,831 events for `dev`, but the script loaded 2,165,073 event rows: 8,242 more (0.38%). To check: is `event_id` unique?
- **Possible double export of orders.** There are 25 order-export files for a 24-month history (25 order files read in `dev`; 9,255 − 9,229 − 1 product file = 25 in `history`). To check: is `(order_id, line_no)` unique?
- **Small files set by the exporter, not by volume.** Every copy has 9,224–9,255 files, whether it holds 2.2 million or 107 million events. Most of them are written between July and November 2025 (in `history`: 8,904 − 38 = 8,866 files added between the `2025-07-01` and `2025-11-01` progress lines). This matches the brief's platform change in mid-2025.

## 8. Next steps

1. Profile the data (explicit schemas; check the three observations above).
2. Run the same job in Spark, with UI evidence, at today's volume.
3. Run a single-machine alternative under the same 2 GB limit, at today's volume and at about 3×.
4. Answer C4 (cluster or not) from steps 2–3.
