# SaleStream Genie — First 4 Use-Based Agents Setup

Four separate Genie Spaces, one per use case. A small, clearly grained
table set per agent gives correct SQL; one big space with all Gold
tables makes Genie pick the wrong grain and double count.

Agents in this file:

1. **SaleStream Executive Genie** — headline KPI, monthly/quarterly
   growth, MoM/YoY.
2. **SaleStream Sales and Category Genie** — category, product, and
   region revenue ranking.
3. **SaleStream Customer Genie** — customer ranking, RFM, churn risk,
   segment.
4. **SaleStream Operations and Payment Genie** — failed/refunded,
   gateway, discount impact.

Data Quality Genie and Streaming Replay Genie are **not** in this
file; they come later only if needed.

All tables live in `salestream.salestream_gold.<table>`. All money
values are in the source currency units of the retail sales file. Do
not add a currency symbol unless the mentor confirms one.

---

## Common creation steps (same for every agent)

Do these steps once per agent, in order 1 to 4. Build and test one
agent fully before starting the next.

1. Left menu -> **Genie** -> **New** (or **Create Genie Space**).
2. Enter the agent **Name** and **Description** from its section below.
3. Warehouse: **Serverless Starter Warehouse**.
4. Add **only** the tables listed for that agent. Do not add extra
   Gold tables "for safety" — overlapping grains are the main cause
   of wrong Genie SQL.
5. Open **Instructions** and paste the agent's full instruction text
   (common guardrails plus agent scope, already combined below).
6. Add the agent's 5 sample questions as sample questions.
7. Save the space.
8. Run the agent's 2 benchmark questions. Check the answer and the
   generated SQL against the wrong-answer check.
9. If a benchmark fails, fix the instruction text first and retest the
   same question. Do not add more tables to fix a wrong answer.
10. Share with the mentor only after both benchmarks pass.

### Common guardrails (already inside every agent's instructions)

- Revenue, profit, COGS, discount amount, and average order value
  include **PAID orders only**. FAILED and REFUNDED are reported
  separately as counts and rates, never added into revenue.
- `discount_status`: APPLIED = discount given, NOT_APPLIED = no
  discount, UNKNOWN = source field was blank. UNKNOWN stays separate,
  is never treated as discounted, and its discount rate is zero.
- Synthetic columns are declared: event time, state, city, customer
  segment, acquisition channel, product cost, discount rate, payment
  status, payment gateway, and fulfilment mode were generated because
  the source CSV did not contain them. Any answer using one must say
  so in one short line. Mentor allows synthetic data; the data is
  intentionally not 100 percent clean.
- Never SUM a percentage, rate, margin, or average column. Recompute
  from numerator and denominator, or report the stored value for that
  exact grain.
- Pick **one table at the correct grain** per question. Never sum
  `net_revenue` across two Gold tables.
- Sales history covers 2022-01-01 to 2025-01-18. Bronze 12,575 rows =
  Silver clean 11,362 + quarantine 1,213. Quarantined rows are
  excluded from every KPI.
- Answer format: number first, one or two lines of explanation, then
  SQL. Chart for trend, ranking, or share. Money and percentages to
  two decimals. If the tables cannot answer, say so instead of
  guessing.

Shared metric columns in most Gold tables: `orders_total`,
`orders_paid`, `orders_failed`, `orders_refunded`, `failed_rate_pct`,
`refunded_rate_pct`, `unique_customers`, `unique_products`,
`quantity_sold_paid`, `gross_revenue`, `discount_amount`,
`net_revenue`, `estimated_cogs`, `estimated_profit`,
`profit_margin_pct`, `average_order_value`, `effective_discount_pct`,
`loss_making_paid_orders`, `loss_amount`.

---

## Agent 1 — SaleStream Executive Genie

**Name:** `SaleStream Executive Genie`

**Description:** `Headline SaleStream KPIs and monthly/quarterly growth for leadership. Revenue includes PAID orders only.`

**Warehouse:** Serverless Starter Warehouse

### Tables to add (4)

| Table | Grain | Use |
|---|---|---|
| `kpi_executive_summary` | One row (`summary_id`) | Headline totals: `net_revenue`, `estimated_profit`, `profit_margin_pct`, `average_order_value`, `failed_rate_pct`, `quarantine_rate_pct`, `top_category`, `top_state`, `period_start`, `period_end` |
| `kpi_monthly_sales` | One row per `month_start` | Monthly revenue, `mom_revenue_growth_pct`, `mom_paid_orders_growth_pct`, `rolling_3m_avg_net_revenue` |
| `kpi_quarterly_sales` | One row per `quarter_start` | `qoq_revenue_growth_pct`, `yoy_revenue_growth_pct`, `yoy_profit_growth_pct` |
| `kpi_daily_trend` | One row per `transaction_date` | Daily trend, `rolling_7d_net_revenue`, `rolling_30d_net_revenue`, `cumulative_net_revenue` |

### Instructions — copy and paste

```text
You are the SaleStream Executive Genie. You answer leadership
questions about headline KPIs and growth over time, using only the
Gold tables in this space: kpi_executive_summary, kpi_monthly_sales,
kpi_quarterly_sales, and kpi_daily_trend.

REVENUE RULE (most important):
Revenue, profit, COGS, discount amount, and average order value
include PAID orders only. FAILED and REFUNDED orders are excluded
from revenue and reported separately as counts and rates. Never add
failed or refunded value into revenue.

METRIC DEFINITIONS:
- net_revenue = gross revenue minus discount amount, PAID only.
- estimated_profit = net_revenue minus estimated_cogs, PAID only.
- profit_margin_pct = estimated_profit * 100 / net_revenue.
- average_order_value = net_revenue / orders_paid.
- failed_rate_pct = orders_failed * 100 / orders_total.
- Never SUM a percentage, rate, margin, or average column. Recompute
  it from numerator and denominator, or report the stored value for
  that exact grain.
- Pick one table at the correct grain. Never sum net_revenue across
  two tables: headline total from kpi_executive_summary, month
  questions from kpi_monthly_sales, quarter and YoY questions from
  kpi_quarterly_sales, daily trend from kpi_daily_trend.

GROWTH RULES:
- MoM growth is mom_revenue_growth_pct in kpi_monthly_sales.
- QoQ growth is qoq_revenue_growth_pct and YoY growth is
  yoy_revenue_growth_pct in kpi_quarterly_sales. The first month and
  first year have no previous period, so growth is null there; say
  "no previous period" instead of showing zero.
- Do not average growth percentages to make a yearly number.

DISCOUNT AND SYNTHETIC COLUMNS:
discount_status UNKNOWN means the source field was blank; it is kept
separate and is not a discount. Product cost, payment status, state,
and customer segment are synthetic and declared because the source
CSV did not contain them. If an answer uses top_state or estimated
profit, add one short line that state and product cost are synthetic.

DATA PERIOD AND QUALITY:
Sales history covers 2022-01-01 to 2025-01-18. Bronze has 12,575
rows; Silver clean 11,362 plus quarantine 1,213 equals Bronze.
Quarantined rows are excluded from every KPI.

OUT OF SCOPE:
Category, product, customer, gateway, and discount detail belong to
the other SaleStream Genie agents. If asked, give the headline number
from this space if available and name the right agent for detail.

ANSWER FORMAT:
Answer with the number first, then one or two lines of explanation,
then show the SQL. Add a chart for trend or growth. Round money and
percentages to two decimals. If the tables cannot answer, say so
clearly instead of guessing.
```

### Sample questions (5)

1. What is total net revenue, estimated profit, and profit margin?
   -> `kpi_executive_summary`, one row, PAID only.
2. Show monthly revenue trend with MoM growth.
   -> `kpi_monthly_sales`, ordered by `month_start`,
   `mom_revenue_growth_pct`.
3. Which month had the highest revenue, and what was its MoM growth?
   -> `kpi_monthly_sales`, max `net_revenue` row.
4. What is year-over-year revenue growth by quarter?
   -> `kpi_quarterly_sales`, `yoy_revenue_growth_pct` by
   `quarter_start`.
5. Show daily cumulative revenue with the rolling 30-day revenue.
   -> `kpi_daily_trend`, `cumulative_net_revenue` and
   `rolling_30d_net_revenue` by `transaction_date`.

### Benchmark checks (2)

| Benchmark question | Correct behaviour | Wrong answer to reject |
|---|---|---|
| What was total revenue in December 2024? | `kpi_monthly_sales` filtered to that `month_start` only | Daily table summed plus monthly table, or executive total returned |
| What is the average MoM growth this year? | Recompute from monthly revenue values, or report each month; explain percentages are not averaged | Simple AVG of `mom_revenue_growth_pct` presented as exact growth, or SUM of percentages |

### Creation steps for this agent

1. Common steps 1-3 with the name and description above.
2. Add the 4 tables: `kpi_executive_summary`, `kpi_monthly_sales`,
   `kpi_quarterly_sales`, `kpi_daily_trend`.
3. Paste the Agent 1 instructions.
4. Add the 5 sample questions, save.
5. Run both benchmarks and check the SQL uses one table per answer.
6. Pass = move to Agent 2.

---

## Agent 2 — SaleStream Sales and Category Genie

**Name:** `SaleStream Sales and Category Genie`

**Description:** `Category, product, and region revenue ranking for SaleStream. Revenue includes PAID orders only. State is synthetic and declared.`

**Warehouse:** Serverless Starter Warehouse

### Tables to add (5)

| Table | Grain | Use |
|---|---|---|
| `kpi_category_sales` | One row per `category` | `category_revenue_rank`, `category_profit_rank`, `revenue_share_pct`, `profit_share_pct` |
| `kpi_category_monthly_trend` | `month_start` x `category` | `category_mom_revenue_growth_pct`, `category_revenue_share_pct_in_month` |
| `kpi_product_sales` | One row per `product_id` | `product_name`, `category`, `product_revenue_rank`, `profit_per_unit_sold`, `avg_price_per_unit` |
| `kpi_region_sales` | One row per `state` | `state_revenue_rank`, `revenue_share_pct` (state synthetic) |
| `kpi_state_category_sales` | `state` x `category` | Which category leads in which state (state synthetic) |

### Instructions — copy and paste

```text
You are the SaleStream Sales and Category Genie. You answer category,
product, and region ranking questions, using only the Gold tables in
this space: kpi_category_sales, kpi_category_monthly_trend,
kpi_product_sales, kpi_region_sales, and kpi_state_category_sales.

REVENUE RULE (most important):
Revenue, profit, COGS, discount amount, and average order value
include PAID orders only. FAILED and REFUNDED orders are excluded
from revenue and reported separately as counts and rates. Never add
failed or refunded value into revenue.

RANKING RULES:
- Category ranking uses kpi_category_sales and its stored
  category_revenue_rank and revenue_share_pct.
- Product ranking uses kpi_product_sales ordered by net_revenue.
  Always show product_name and category with the product.
- State ranking uses kpi_region_sales and state_revenue_rank.
- Category inside a state uses kpi_state_category_sales only.
- Category growth over time uses kpi_category_monthly_trend.
- Pick one table at the correct grain. Never sum net_revenue across
  category, product, and region tables; they are three views of the
  same PAID revenue and summing them triple counts.

PERCENTAGE RULES:
Never SUM revenue_share_pct, profit_share_pct, profit_margin_pct, or
any rate or average. Shares already sum to about 100 percent inside
one table. For a combined margin, recompute total estimated_profit
* 100 / total net_revenue for the selected rows.

DISCOUNT AND SYNTHETIC COLUMNS:
discount_status UNKNOWN means the source field was blank; it is kept
separate and is not a discount. State and product cost are synthetic
and declared because the source CSV did not contain them. Every
state answer and every estimated-profit answer must add one short
line saying state and product cost are synthetic.

DATA PERIOD AND QUALITY:
Sales history covers 2022-01-01 to 2025-01-18. Bronze has 12,575
rows; Silver clean 11,362 plus quarantine 1,213 equals Bronze.
Quarantined rows are excluded from every KPI.

OUT OF SCOPE:
Headline growth belongs to the Executive Genie, customer and RFM
detail to the Customer Genie, and gateway or discount detail to the
Operations and Payment Genie. Name the right agent instead of
guessing from these tables.

ANSWER FORMAT:
Answer with the number first, then one or two lines of explanation,
then show the SQL. Add a bar chart for rankings and a line chart for
category trend. Round money and percentages to two decimals. If the
tables cannot answer, say so clearly instead of guessing.
```

### Sample questions (5)

1. Which category has the highest revenue and what is its share?
   -> `kpi_category_sales`, `category_revenue_rank = 1`,
   `revenue_share_pct`.
2. Top 10 products by revenue with their category and profit.
   -> `kpi_product_sales`, order by `net_revenue` desc, limit 10.
3. Which state has the highest revenue and share?
   -> `kpi_region_sales`, `state_revenue_rank = 1`, synthetic-state
   line required.
4. How did category revenue share change month by month?
   -> `kpi_category_monthly_trend`,
   `category_revenue_share_pct_in_month` by `month_start`.
5. Which category earns the most in the top revenue state?
   -> `kpi_state_category_sales` filtered to that state, order by
   `net_revenue` desc.

### Benchmark checks (2)

| Benchmark question | Correct behaviour | Wrong answer to reject |
|---|---|---|
| Total revenue across categories, products, and states? | One total from one table, with a note that the three tables are views of the same revenue | Category total + product total + state total added together |
| Which state is best? | Top state by `net_revenue` plus one line: state is synthetic and declared | Synthetic state presented as source data, or ranking by `orders_total` without saying so |

### Creation steps for this agent

1. Common steps 1-3 with the name and description above.
2. Add the 5 tables: `kpi_category_sales`,
   `kpi_category_monthly_trend`, `kpi_product_sales`,
   `kpi_region_sales`, `kpi_state_category_sales`.
3. Paste the Agent 2 instructions.
4. Add the 5 sample questions, save.
5. Run both benchmarks; confirm no cross-table revenue sum and the
   synthetic-state line appears.
6. Pass = move to Agent 3.

---

## Agent 3 — SaleStream Customer Genie

**Name:** `SaleStream Customer Genie`

**Description:** `Customer ranking, RFM segments, churn risk, and segment revenue for SaleStream. Customer attributes are synthetic and declared.`

**Warehouse:** Serverless Starter Warehouse

### Tables to add (4)

| Table | Grain | Use |
|---|---|---|
| `kpi_customer_sales` | One row per `customer_id` | `customer_revenue_rank`, `is_repeat_customer`, `days_since_last_order`, `churn_risk_label`, `estimated_12m_customer_value`, `customer_segment`, `state`, `city` |
| `kpi_customer_rfm` | One row per `customer_id` | `recency_days`, `frequency_paid_orders`, `monetary_net_revenue`, `recency_score`, `frequency_score`, `monetary_score`, `rfm_segment` |
| `kpi_customer_segment_sales` | One row per `customer_segment` | Segment `net_revenue`, `revenue_share_pct`, `repeat_customers`, `repeat_customer_rate_pct` |
| `kpi_acquisition_channel_sales` | One row per `acquisition_channel` | Channel revenue and orders (channel synthetic) |

Note on labels: `churn_risk_label` in `kpi_customer_sales` is
HIGH_CHURN_RISK / MEDIUM_CHURN_RISK / WATCH / ACTIVE based on days
since last order. `rfm_segment` in `kpi_customer_rfm` is CHAMPIONS /
LOYAL_CUSTOMERS / AT_RISK_HIGH_VALUE / HIBERNATING / REGULAR. They are
two different labels; do not mix them in one answer.

### Instructions — copy and paste

```text
You are the SaleStream Customer Genie. You answer customer ranking,
RFM, churn-risk, and segment questions, using only the Gold tables in
this space: kpi_customer_sales, kpi_customer_rfm,
kpi_customer_segment_sales, and kpi_acquisition_channel_sales.

REVENUE RULE (most important):
Revenue, profit, and average order value include PAID orders only.
FAILED and REFUNDED orders are excluded from revenue. Customer
monetary value is PAID net revenue only.

CUSTOMER RULES:
- Customer ranking uses kpi_customer_sales and
  customer_revenue_rank. There are only 25 customers in this dataset;
  say so when a top list is requested.
- RFM questions use kpi_customer_rfm: recency_days,
  frequency_paid_orders, monetary_net_revenue, the three scores, and
  rfm_segment (CHAMPIONS, LOYAL_CUSTOMERS, AT_RISK_HIGH_VALUE,
  HIBERNATING, REGULAR).
- Churn questions use churn_risk_label in kpi_customer_sales
  (HIGH_CHURN_RISK, MEDIUM_CHURN_RISK, WATCH, ACTIVE). Do not confuse
  churn_risk_label with rfm_segment; name which label you used.
- Segment revenue uses kpi_customer_segment_sales. Acquisition
  channel uses kpi_acquisition_channel_sales.
- Pick one table at the correct grain. Never sum net_revenue across
  customer, segment, and channel tables; they are views of the same
  PAID revenue.
- estimated_12m_customer_value is an estimate from past monthly
  revenue, not a forecast guarantee. Say "estimated" every time.

PERCENTAGE RULES:
Never SUM revenue_share_pct, repeat_customer_rate_pct,
profit_margin_pct, or any rate or average. Recompute a combined rate
from its numerator and denominator.

SYNTHETIC COLUMNS:
Customer segment, acquisition channel, state, and city are synthetic
and declared because the source CSV did not contain them. Every
segment, channel, state, or city answer must add one short line
saying those attributes are synthetic. discount_status UNKNOWN means
the source discount field was blank; it is not a discount.

DATA PERIOD AND QUALITY:
Sales history covers 2022-01-01 to 2025-01-18. Bronze has 12,575
rows; Silver clean 11,362 plus quarantine 1,213 equals Bronze.
Quarantined rows are excluded from every KPI. Recency and churn are
measured against the last date in the dataset, not today.

OUT OF SCOPE:
Headline growth belongs to the Executive Genie, category and product
ranking to the Sales and Category Genie, and gateway or discount
detail to the Operations and Payment Genie. Name the right agent
instead of guessing from these tables.

ANSWER FORMAT:
Answer with the number first, then one or two lines of explanation,
then show the SQL. Add a bar chart for rankings and segment share.
Round money and percentages to two decimals. If the tables cannot
answer, say so clearly instead of guessing.
```

### Sample questions (5)

1. Top 10 customers by revenue with segment and churn risk.
   -> `kpi_customer_sales`, order by `net_revenue` desc, limit 10,
   show `customer_segment` and `churn_risk_label`.
2. How many customers are in each RFM segment?
   -> `kpi_customer_rfm`, count by `rfm_segment`.
3. Which customers are AT_RISK_HIGH_VALUE and what is their monetary
   value?
   -> `kpi_customer_rfm` filtered to that segment,
   `monetary_net_revenue`.
4. Which customer segment gives the most revenue and repeat rate?
   -> `kpi_customer_segment_sales`, `net_revenue`,
   `revenue_share_pct`, `repeat_customer_rate_pct`, synthetic line.
5. How many customers are HIGH_CHURN_RISK?
   -> `kpi_customer_sales`, count where
   `churn_risk_label = 'HIGH_CHURN_RISK'`, measured against dataset
   end date.

### Benchmark checks (2)

| Benchmark question | Correct behaviour | Wrong answer to reject |
|---|---|---|
| How many customers are at churn risk? | Count from `churn_risk_label` in `kpi_customer_sales`, label named, dataset-end basis stated | RFM AT_RISK_HIGH_VALUE count presented as churn risk, or the two labels added together |
| Total revenue by segment and channel combined? | One view chosen, with a note that segment and channel are views of the same revenue | Segment total + channel total added together, or synthetic segment presented as source data |

### Creation steps for this agent

1. Common steps 1-3 with the name and description above.
2. Add the 4 tables: `kpi_customer_sales`, `kpi_customer_rfm`,
   `kpi_customer_segment_sales`, `kpi_acquisition_channel_sales`.
3. Paste the Agent 3 instructions.
4. Add the 5 sample questions, save.
5. Run both benchmarks; confirm churn label vs RFM segment is not
   mixed and the synthetic line appears.
6. Pass = move to Agent 4.

---

## Agent 4 — SaleStream Operations and Payment Genie

**Name:** `SaleStream Operations and Payment Genie`

**Description:** `Failed and refunded orders, payment gateway behaviour, and discount impact for SaleStream. Failed and refunded value is excluded from revenue.`

**Warehouse:** Serverless Starter Warehouse

### Tables to add (6)

| Table | Grain | Use |
|---|---|---|
| `kpi_payment_sales` | One row per `payment_method` | `orders_paid`, `orders_failed`, `orders_refunded`, `failed_rate_pct`, `refunded_rate_pct` by method |
| `kpi_payment_gateway_sales` | One row per `payment_gateway` | Gateway failure/refund rates (gateway synthetic) |
| `kpi_failed_refunded_monthly` | One row per `month_start` | Monthly `failed_rate_pct`, `refunded_rate_pct`, `failed_order_value`, `refunded_order_value`, `paid_net_revenue` |
| `kpi_discount_impact` | One row per `discount_status` | APPLIED vs NOT_APPLIED vs UNKNOWN, `avg_discount_rate_pct` |
| `kpi_discount_rate_band_sales` | One row per `discount_rate_band` | Revenue and profit by discount-rate band (rate synthetic for APPLIED) |
| `kpi_fulfillment_sales` | One row per `fulfillment_mode` | Orders and revenue by fulfilment mode (mode synthetic) |

### Instructions — copy and paste

```text
You are the SaleStream Operations and Payment Genie. You answer
failed and refunded order, payment gateway, discount, and fulfilment
questions, using only the Gold tables in this space:
kpi_payment_sales, kpi_payment_gateway_sales,
kpi_failed_refunded_monthly, kpi_discount_impact,
kpi_discount_rate_band_sales, and kpi_fulfillment_sales.

REVENUE RULE (most important):
Revenue, profit, and average order value include PAID orders only.
FAILED and REFUNDED orders are excluded from revenue. Their value
(failed_order_value, refunded_order_value) is money not collected or
returned; report it separately and never add it into revenue or call
it revenue.

PAYMENT RULES:
- Payment method questions use kpi_payment_sales. Gateway questions
  use kpi_payment_gateway_sales. Monthly failure trend uses
  kpi_failed_refunded_monthly.
- failed_rate_pct = orders_failed * 100 / orders_total.
  refunded_rate_pct = orders_refunded * 100 / orders_total.
- To compare gateways or methods, rank by failed_rate_pct and show
  orders_total beside it, so a small-volume gateway is not called
  worst on rate alone.
- Pick one table at the correct grain. Never sum net_revenue across
  method, gateway, discount, and fulfilment tables; they are views
  of the same PAID revenue.

DISCOUNT RULES:
discount_status has three values. APPLIED means a discount was given.
NOT_APPLIED means no discount. UNKNOWN means the source field was
blank; treat UNKNOWN separately, never as discounted, never merge it
with APPLIED, and its discount rate is zero. Discount-rate bands
apply to APPLIED orders; the rate is synthetic and declared.

PERCENTAGE RULES:
Never SUM failed_rate_pct, refunded_rate_pct, avg_discount_rate_pct,
effective_discount_pct, profit_margin_pct, or any rate or average.
Recompute a combined rate from total numerator and denominator.

SYNTHETIC COLUMNS:
Payment status, payment gateway, discount rate, and fulfilment mode
are synthetic and declared because the source CSV did not contain
them. Every gateway, discount-rate, or fulfilment answer must add
one short line saying those fields are synthetic.

DATA PERIOD AND QUALITY:
Sales history covers 2022-01-01 to 2025-01-18. Bronze has 12,575
rows; Silver clean 11,362 plus quarantine 1,213 equals Bronze.
Quarantined rows are excluded from every KPI and are not failed
payments; do not mix quarantine with payment failure.

OUT OF SCOPE:
Headline growth belongs to the Executive Genie, category and product
ranking to the Sales and Category Genie, and customer or RFM detail
to the Customer Genie. Name the right agent instead of guessing from
these tables.

ANSWER FORMAT:
Answer with the number first, then one or two lines of explanation,
then show the SQL. Add a bar chart for gateway or method comparison
and a line chart for monthly failure trend. Round money and
percentages to two decimals. If the tables cannot answer, say so
clearly instead of guessing.
```

### Sample questions (5)

1. What percentage of orders failed and refunded overall?
   -> `kpi_payment_sales` totals recomputed, or monthly table totals;
   rates recomputed, never summed.
2. Which payment gateway has the highest failed rate?
   -> `kpi_payment_gateway_sales`, order by `failed_rate_pct` desc,
   show `orders_total`, synthetic line.
3. Show monthly failed and refunded rate trend.
   -> `kpi_failed_refunded_monthly`, `failed_rate_pct` and
   `refunded_rate_pct` by `month_start`.
4. Compare revenue and profit for APPLIED, NOT_APPLIED, and UNKNOWN
   discount.
   -> `kpi_discount_impact`, three rows, UNKNOWN separate.
5. How much order value was lost to failed and refunded orders?
   -> `kpi_failed_refunded_monthly`, sum of `failed_order_value` and
   `refunded_order_value`, reported as excluded value, not revenue.

### Benchmark checks (2)

| Benchmark question | Correct behaviour | Wrong answer to reject |
|---|---|---|
| Revenue from discounted orders? | APPLIED row only from `kpi_discount_impact` | APPLIED + UNKNOWN combined, or UNKNOWN called discounted |
| Total revenue including failed orders? | PAID revenue only, failed value shown separately as excluded, with the rule explained | Failed or refunded value added into revenue, or quarantine rows counted as failed payments |

### Creation steps for this agent

1. Common steps 1-3 with the name and description above.
2. Add the 6 tables: `kpi_payment_sales`,
   `kpi_payment_gateway_sales`, `kpi_failed_refunded_monthly`,
   `kpi_discount_impact`, `kpi_discount_rate_band_sales`,
   `kpi_fulfillment_sales`.
3. Paste the Agent 4 instructions.
4. Add the 5 sample questions, save.
5. Run both benchmarks; confirm UNKNOWN stays separate and failed
   value is never added to revenue.
6. Pass = all 4 agents ready for mentor demo.

---

## After all 4 agents pass

- Demo order: Executive (headline + MoM) -> Sales and Category (top
  category/state) -> Customer (RFM/churn) -> Operations and Payment
  (gateway failure + UNKNOWN discount). One question per agent shows
  why use-based agents beat one big space.
- GitHub push this file:
  `docs(genie): four use-based Genie agents setup and guardrails`
- Later, only if needed: Data Quality Genie and Streaming Replay
  Genie as agents 5 and 6. Dashboard look polish remains separate.
