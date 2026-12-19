# Memo: what two years of flash sales actually did

**To:** Nana · **About:** next quarter's promotion budget · **Date:** 18 December 2026

## In short

Keep running flash sales. On revenue alone, every one of the 74 sales earned more extra
than it gave away in discounts. Whether they make a *profit* depends on product margins,
which are not in the data. Get those from Finance before you raise the budget. You do not
need to pay for a cluster.

## What the promotions did

Each sale is compared with the same hours on ordinary days in the four weeks before it.

| Across all 74 sales | During the sales | Same hours, ordinary days |
|---|---:|---:|
| Orders | 195,632 | about 17,400 |
| Revenue after discount | GHS 447.7 million | GHS 31.5 million |
| Discounts given | GHS 104.6 million | none |

- **The sales work on revenue.** They brought in GHS 416 million more than ordinary days,
  for GHS 105 million of discounts. The weakest sale still more than doubled its usual
  orders. A typical sale brought in 18 times the usual orders.
- **Appliances carry the result:** 18 sales and GHS 307 million, 69% of all sale revenue.
- **One reseller account buys a third of the discounted goods.** It bought GHS 127 million
  of the GHS 364 million sold with a promotion code (35%). It is a real customer, but you
  may not want to give flash-sale prices to stock that will be resold. A limit per
  customer would stop that.
- **Profit is the open question.** Shoppers paid on average 19% below list price during
  sales. If a category earns less than that on its goods, its sales can lose money even
  as revenue soars. That is where Finance and Marketing disagree, and only the margins
  can settle it.

## Do you need to pay for a cluster?

No. Rebuilding all two years of figures takes **22 minutes on one ordinary computer**, and
refreshing one month takes **3 to 4½ minutes**. The target was 20 minutes for the full
rebuild, so it is close but slightly over. The analyst's current script fails, though: it
runs out of memory at **one twentieth** of today's data. Replacing it with software made for
one machine fixes that. In a test, such software built the full promotion report in
**5 minutes** on a laptop-sized machine. Neither option needs any cloud spending.

The data can also grow. With **three times today's volume**, the same computer still
rebuilt everything correctly, in **76 minutes**. That is fine for an overnight job but
not for a 20-minute target. A larger single computer would bring it back near 20 minutes.
A cluster is still not needed.

## What the corrections changed

- **Finance's list:** 1,884 app orders in the March 2026 sale (FS2603A) were saved with no
  discount. Corrected, that sale's revenue falls from **GHS 1,390,310 to GHS 1,042,728**:
  it was overstated by 33%.
- **7 rows of Finance's list could not be used:** 5 refer to orders that do not exist, and
  2 were pasted twice. They are set aside, with reasons, for Finance to check.
- **Bigger problems were fixed before any number was produced.** These include:
  - **Black Friday 2025** was in the files twice, which would have doubled it.
  - **After the July 2025 platform switch,** views and basket adds were renamed. Without a
    fix, 43 of the 74 sales would have shown no shoppers at all.
  - **App orders** were recorded one hour late for 14 months.

## What I could not verify

- **Profit:** product costs and margins are not in the data.
- **Sales borrowed from later days:** whether shoppers simply wait for sales and buy less
  in the weeks after. The comparison only looks at the weeks before each sale.
- **The reseller's intent:** whether its discounted purchases are resold.
