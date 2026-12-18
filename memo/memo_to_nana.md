# Do our promotions pay?

**To:** Nana, Kloud Kart · **From:** Joseph, data engineering · **Date:** 18 December 2026
**Period covered:** 1 October 2024 – 30 September 2026 (74 flash sales)

## The short answer
**Yes, almost all of them do.** 70 of the 74 flash sales brought in more money, after paying for
the discount, than comparable normal weeks; for 57 of them the result is certain. Across the
week around each sale, Kloud Kart took in **GHS 283,953,966.41 more after discounts** than in
normal weeks, while the discounts in those weeks cost **GHS 58,247,568.52**. Customers do not simply
wait for the sale: the days just before and after a promotion are not weaker than usual.

## Where promotions pay most
| Category | Sales run | Sales that paid | Extra revenue after discount (week around each sale) |
|---|---|---|---|
| Appliances | 18 | 17 | GHS 186.2 million |
| Phones and Accessories | 13 | 13 | GHS 52.1 million |
| Store-wide (e.g. Black Friday) | 2 | 2 | GHS 20.6 million |
| Fashion | 18 | 16 | GHS 19.6 million |
| Groceries | 23 | 22 | GHS 5.4 million |

## What did not pay
The **three sales that lost** all ran in the **New Year week** (30 December – 3 January). They were
measured against the busy December weeks before them, so part of the weakness is the season,
not the sale. Either way, New Year sales added nothing worth their discount.

## One important limit
We measured **revenue after discount, not profit**. We do not have what each product costs
Kloud Kart, so a deep discount (some appliance sales were 40% off) can raise revenue and still
lose money. With product margins from Finance, the same results can be turned into profit.

## Why these numbers differ from the earlier report
The earlier report could not handle two years of records, and it counted the raw exports as they
were. Before measuring anything, we fixed:
- **429,495 activity records sent twice**, now counted once;
- **app orders that never recorded their promotion discount**: Finance's corrections add
  GHS 347,582.51 of discount the app had missed;
- **activity names that changed** when the new app launched (the old report showed zero views
  for every new-app promotion);
- **orders still "pending" at month end**, which were never updated; about 9 in 10 of them end
  up delivered, and they are counted that way.

Every record received is either used or set aside with a written reason, and the totals reconcile exactly.

## Recommendations
1. **Keep running flash sales**, with priority for Appliances and Phones.
2. **Skip the New Year week**, or run it as a small test.
3. **Ask Finance for product margins**, so the next review can answer "does it make a profit".
4. **Ask for order statuses to be updated after month end**, as was done once for November 2025.

The history can be refreshed one month at a time in under two minutes, or rebuilt in full in
about 24 minutes.

*Detailed workings: `work/04_promotions/`, `decisions/ADR-005-measuring-whether-a-promotion-pays.md`.*