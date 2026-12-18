# Promotion evidence index

| File | What it shows |
|---|---|
| `01_build_promo_performance.txt` | final job run: settle rate 0.907 of 31,012 lines; 74 rows; 57 pay (certain) + 13 pay (not certain) + 2 do not pay (certain) + 1 does not pay (not certain) + 1 no baseline; discount GHS 58,247,568.52; uplift 2h GHS 266,662,738.64, 7d GHS 283,953,966.41 |
| `02_sanity_checks.txt` | **first version** (superseded): found the month-end "not settled" problem and the 11.6× / 18.5× / 14.9× promotion spikes that led to the 7-day comparison |
| `03_check_fs2410b_windows.txt` | **middle version** (superseded): FS2410B normal window with 92 orders but GHS 0.00 net |
| `04_check_zero_net_groceries.txt` | why: all 105 grocery lines during FS2410A were FREEGIFT at price 0 |
| `05_pending_settle_rate.txt` | settle rate: 28,123 of 31,012 pending lines delivered (90.7%) |
| `06_promo_results_summary.txt` | final: the 4 promotions that do not pay or are uncertain, and totals by category |