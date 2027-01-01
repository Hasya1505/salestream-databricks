# SaleStream — Which CSV is good for the project? Raw or 4 new CSVs?

## Final answer (simple words)

**Use BOTH, but in correct place. Do not start Bronze from enriched CSV.**

| File | Use in project | Why |
|---|---|---|
| `retail_store_sales.csv` (raw, 12,575 rows, 11 cols) | **Bronze input** | Production rule: Bronze = raw data as received. This shows real cleaning work. |
| `dim_customer.csv` (25 rows) | **Reference / Silver join** | Good dimension. Upload to Volume, join in Silver. |
| `dim_product.csv` (200 rows) | **Reference / Silver join** | Good dimension. Upload to Volume, join in Silver. |
| `salestream_enriched.csv` (12,575 rows, 44 cols) | **Expected-output check only** | Do not ingest as Bronze. We will rebuild this logic ourselves in Silver notebook, then compare our Silver output with this file. |
| `salestream_dq_quarantine_test.csv` (250 rows) | **Silver quarantine test batch only** | Send separately in replay test to prove bad rows go to quarantine. Do not mix with main data. |

If you start directly from enriched CSV, project looks ready-made: no cleaning, no joins, no dedupe, no quarantine learning. Interviewer/Director will ask "what did YOU build?" — answer becomes weak. If you start from raw + dims and build enrichment in Databricks Silver, same final KPIs, but full production story is yours.

## Evidence — what I checked (real numbers)

### Enriched CSV — good points
- Same 12,575 transactions as raw, 0 duplicate `txn_id`, 34 columns added.
- Maths is perfect: `gross = price × quantity`, `net = gross − discount`, `profit = net − COGS`, margin — **0 mismatches** in all rows.
- Date logic perfect: event date = transaction date, hour/year/month/day/weekend — 0 mismatches. `event_time` is useful for micro-batch replay ordering.
- Payment story is useful for streaming/CDC: PAID 11,264, FAILED 765 (retry 1–3), REFUNDED 546 (refund amount = net amount exactly).
- Joins are perfect: every customer/product matches dims, state/city/segment/channel and product name/category/cost — 0 mismatches.

### Enriched CSV — problems (fix/decide before trusting it)
1. **Blank discount silently became "discount applied".** Raw: True 4,219, False 4,157, blank 4,199. Enriched: 1 = 8,418, 0 = 4,157. So all 4,199 blanks were treated as discount with 8–18% rate. This changes net revenue and profit a lot. **You must decide: blank = no discount, or unknown?** My recommendation: blank = unknown → discount_rate 0 in Silver v1, flag `discount_unknown = 1`. Do not invent discount.
2. **Missing values silently filled, no flag.** Enriched has 0 nulls, but raw had Item null 1,213, Price null 609, Quantity/Total null 604. Enriched filled product, price, quantity, total without any `is_imputed` flag. In production, either quarantine these rows or fill with a documented rule + flag. Silent filling is not audit-safe.
3. **Future leakage:** `customer_txn_count` is the customer's full 3-year count (465–544) on every row, including their first transaction. In real streaming replay, at event time you cannot know future count. Compute this in Gold as-of aggregation, not as a Bronze/Silver input column. Same caution for `customer_freq_tier`.
4. **Synthetic columns are not labelled synthetic** (state/city/segment, unit_cost, payment_status/gateway, fulfillment, delivery days). Fine for a portfolio project, but README/Genie instructions must say "synthetic enrichment for demo" — honest story.
5. Only 25 customers and 200 products — region/segment KPIs will look neat but small. State it clearly; do not present as real market data.

### dim_customer / dim_product — good, use them
- dim_customer: 25 unique customers, 10 states, segments Retail 12 / Repeat 8 / VIP 3 / Value 2. Deterministic: 1 row per customer, enriched matches 100%.
- dim_product: 200 unique products, 25 per category × 8 categories, `list_price` matches enriched price in all 12,575 rows, cost/margin match 100%.
- These two are the strongest part of the 4 CSVs. Keep them as governed reference data in Unity Catalog.

### DQ quarantine CSV — useful, but incomplete
- 250 rows: NULL_PRICE 80, NEGATIVE_QTY 80, NONE 90. **No DUPLICATE_TXN rows**, even though PDF mentioned it.
- All 250 `txn_id`s already exist in enriched. If you load both files together, you create duplicates yourself. Use it only as a separate test batch after main load.
- Good test expectation: 160 rows → quarantine with reason, 90 NONE rows → pass (but dedupe must catch them as already-seen txn_id — that actually becomes your duplicate test).

## Raw vs 4 CSVs — decision table

| Point | Previous raw CSV | 4 new CSVs |
|---|---|---|
| Bronze correctness | ✅ Correct raw input | ❌ Enriched in Bronze breaks medallion rule |
| Cleaning/DQ demo | ✅ Real nulls to handle | ❌ Nulls already hidden |
| Join demo | Needs dims | ✅ Dims ready |
| Streaming fields (event_time, payment_status) | ❌ Missing | ✅ Present in enriched |
| KPI readiness | Slow, build yourself | ✅ Ready, but ready-made |
| Interview story | Strong if you build Silver | Weak if you only load enriched |
| Trust/audit | Honest raw | ⚠️ Blank-discount + silent fills |

## What changes in Step 1 / Step 2

- **Step 1 (already given): keep it.** Only add: upload `dim_customer.csv` and `dim_product.csv` also to the Volume. Do not upload enriched/DQ yet.
- **Step 2 (next): Silver enrichment notebook** — we rebuild enriched logic in Databricks: clean raw, join dims, add event_time/payment fields with documented synthetic rules, discount-blank decision, imputation flags or quarantine, dedupe. Then compare row count/KPIs against `salestream_enriched.csv` as expected output and explain differences (mainly discount-blank rows).
- **Later:** DQ file as separate replay batch to test quarantine + dedupe; Gold KPIs exclude FAILED, subtract REFUNDED.

**One line:** Previous CSV for Bronze, dims for joins, enriched for checking, DQ file for testing. That is the production-level way.
