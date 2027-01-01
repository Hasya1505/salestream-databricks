# SaleStream Executive Dashboard — Design, Pages, and Queries

Priority 4 deliverable. One file, copy-paste ready. Every query reads a Gold
table in `salestream.salestream_gold` (plus the streaming replay KPI table in
the same schema). Table and column names were verified against
`03_gold_kpis.py` and `04_streaming_replay.py` — nothing is invented.

Revenue rule shown on every page footer: **Revenue, profit, COGS, and
discount include PAID orders only. FAILED and REFUNDED orders are counted
separately. UNKNOWN discount is never guessed. Synthetic columns are declared
in `kpi_synthetic_column_declaration`.**

---

## 1. Design system — dark premium theme

Databricks AI/BI dashboards support a dashboard theme plus per-series colors.
Apply the theme first, then set series colors per visual exactly as listed.
If a workspace theme option is unavailable, keep the default background and
still apply the series colors — color meaning matters more than background.

### 1.1 Palette

| Role | Hex | Use |
|---|---|---|
| Page background | `#0B1220` | Dashboard canvas |
| Card background | `#111A2E` | Every visual card |
| Card border | `#1E2A44` | 1px card outline, gridlines at 40% opacity |
| Primary text | `#E6EDF7` | Titles, counter values |
| Secondary text | `#94A3B8` | Axis labels, subtitles, footnotes |
| Revenue (primary) | `#14B8A6` | Teal — net revenue series everywhere |
| Revenue alt / volume | `#38BDF8` | Sky blue — orders, quantity |
| Profit | `#22C55E` | Green — estimated profit, positive growth |
| Failed / loss | `#F43F5E` | Rose red — FAILED, loss-making, negative growth |
| Refunded / warning | `#F59E0B` | Amber — REFUNDED, quarantine, UNKNOWN discount |
| Discount cost | `#A78BFA` | Violet — discount amount, discount bands |
| Neutral comparison | `#64748B` | Slate — previous period, rolling average, NOT_APPLIED |
| Cumulative | `#FACC15` | Gold — cumulative revenue line only |

Rules: one meaning per color on every page. Revenue is always teal, profit
always green, failed always rose, quarantine always amber. Never use red for
a category and green for another category — red/green are reserved for
bad/good.

### 1.2 Category colors (same on every chart, every page)

| Category | Hex |
|---|---|
| Beverages | `#38BDF8` |
| Butchers | `#F43F5E` |
| Computers and electric accessories | `#818CF8` |
| Electric household essentials | `#FACC15` |
| Food | `#22C55E` |
| Furniture | `#FB923C` |
| Milk Products | `#E6EDF7` |
| Patisserie | `#F472B6` |

Payment status: PAID `#22C55E`, FAILED `#F43F5E`, REFUNDED `#F59E0B`.
Discount status: APPLIED `#A78BFA`, NOT_APPLIED `#64748B`, UNKNOWN `#F59E0B`.
Location: Online `#38BDF8`, In-store `#FB923C`.
RFM: CHAMPIONS `#22C55E`, LOYAL_CUSTOMERS `#14B8A6`, REGULAR `#38BDF8`,
AT_RISK_HIGH_VALUE `#F59E0B`, HIBERNATING `#64748B`.
Churn risk: ACTIVE `#22C55E`, WATCH `#FACC15`, MEDIUM_CHURN_RISK `#FB923C`,
HIGH_CHURN_RISK `#F43F5E`.

### 1.3 Typography, spacing, cards

- Font: dashboard default sans (Inter-like). Page title 20px semibold,
  visual title 14px semibold `#E6EDF7`, subtitle 11px `#94A3B8`,
  counter value 32px bold, axis labels 11px.
- Every visual gets a title in business words and a one-line subtitle naming
  the source table, e.g. "Source: kpi_monthly_sales · PAID revenue only".
- Card padding 16px, gap between cards 16px, corner radius 12px where the
  theme allows it. Counter cards in one row must share height and width.
- Number formats: currency values with thousands separators and 0 decimals on
  cards, 2 decimals in tables; percentages with 1 decimal and `%` suffix;
  counts with thousands separators. Do not add a currency symbol unless the
  mentor confirms the currency — source data does not declare one.
- Sort bars descending by value unless the axis is time, band, hour, or
  weekday — those keep natural order.
- Donut/pie only for share of a whole with 8 or fewer slices. Everything else
  is bar, line, area, heatmap, scatter, or table.
- Add the revenue-rule footer text box at the bottom of every page.

### 1.4 Page map (7 pages, 38 visuals)

| Page | Visuals | Mentor question it answers |
|---|---|---|
| 1 Executive Overview | 8 | How is the business doing overall? |
| 2 Sales Analysis | 7 | When and where does revenue come from? |
| 3 Product Deep Dive | 6 | Which products and categories win or lose? |
| 4 Customer | 5 | Who buys, who repeats, who may churn? |
| 5 Operations & Payment | 5 | Where do orders fail or get refunded? |
| 6 Data Quality & Pipeline | 4 | Can we trust this data? |
| 7 Streaming Replay | 3 | What happens live, batch by batch? |

---

## 2. Page 1 — Executive Overview

Layout: 6 counter cards in one row, then daily trend full width, then monthly
growth and category share side by side.

### 1.1–1.6 KPI counter cards

- Table: `kpi_executive_summary` (one row)
- Chart: Counter, one per field — `net_revenue` teal, `estimated_profit`
  green, `profit_margin_pct` green, `average_order_value` sky,
  `failed_rate_pct` rose, `quarantine_rate_pct` amber.
- Why counter: single headline numbers; mentor reads them in 5 seconds.

```sql
SELECT
    net_revenue,
    estimated_profit,
    profit_margin_pct,
    average_order_value,
    failed_rate_pct,
    quarantine_rate_pct,
    orders_paid,
    orders_total,
    period_start,
    period_end,
    top_category,
    top_state,
    repeat_customer_rate_pct
FROM salestream.salestream_gold.kpi_executive_summary;
```

Create one dataset from this query and six counter visuals from it. Add a
small text box under the cards: period, paid orders of total orders, top
category, top state — read from the same row.

### 1.7 Daily revenue trend with rolling average

- Table: `kpi_daily_trend`
- Chart: Line + area. X `transaction_date`; Y `net_revenue` teal area at 25%
  opacity, `rolling_7d_avg_daily_revenue` slate dashed line,
  `cumulative_net_revenue` gold line on secondary axis.
- Why: daily revenue is noisy; the 7-day average shows direction and the
  cumulative line shows total growth. Three facts, one chart.

```sql
SELECT
    transaction_date,
    net_revenue,
    rolling_7d_avg_daily_revenue,
    rolling_30d_avg_daily_revenue,
    cumulative_net_revenue,
    orders_paid
FROM salestream.salestream_gold.kpi_daily_trend
ORDER BY transaction_date;
```

### 1.8 Monthly revenue and MoM growth

- Table: `kpi_monthly_sales`
- Chart: Column + line combo. X `month_start`; bars `net_revenue` teal;
  line `mom_revenue_growth_pct` green, negative points rose if conditional
  formatting is available.
- Why: bars show size, line shows momentum — growth story in one visual.

```sql
SELECT
    month_start,
    year_month,
    net_revenue,
    estimated_profit,
    orders_paid,
    mom_revenue_growth_pct,
    rolling_3m_avg_net_revenue
FROM salestream.salestream_gold.kpi_monthly_sales
ORDER BY month_start;
```

---

## 3. Page 2 — Sales Analysis

### 2.1 Quarterly revenue with YoY growth

- Table: `kpi_quarterly_sales`
- Chart: Column + line. Bars `net_revenue` teal, line
  `yoy_revenue_growth_pct` green. X `quarter_start`.
- Why: quarterly view removes monthly noise; YoY is the fairest growth test.

```sql
SELECT
    quarter_start,
    order_year,
    order_quarter,
    net_revenue,
    estimated_profit,
    qoq_revenue_growth_pct,
    yoy_revenue_growth_pct,
    yoy_profit_growth_pct
FROM salestream.salestream_gold.kpi_quarterly_sales
ORDER BY quarter_start;
```

### 2.2 Category revenue share

- Table: `kpi_category_sales`
- Chart: Horizontal bar sorted descending, category colors from §1.2,
  data labels `revenue_share_pct`. X `net_revenue`, Y `category`.
- Why: 8 categories with long names read best as horizontal bars; share
  labels answer "how much of the business is this?"

```sql
SELECT
    category,
    net_revenue,
    estimated_profit,
    profit_margin_pct,
    revenue_share_pct,
    category_revenue_rank,
    orders_paid
FROM salestream.salestream_gold.kpi_category_sales
ORDER BY net_revenue DESC;
```

### 2.3 Category monthly trend (small multiples by color)

- Table: `kpi_category_monthly_trend`
- Chart: Line, X `month_start`, Y `net_revenue`, series `category` with
  §1.2 colors. Add a category filter widget on this visual.
- Why: shows which categories grow or fade over time; filter keeps it readable.

```sql
SELECT
    month_start,
    category,
    net_revenue,
    category_mom_revenue_growth_pct,
    category_revenue_share_pct_in_month
FROM salestream.salestream_gold.kpi_category_monthly_trend
ORDER BY month_start, category;
```

### 2.4 State revenue ranking

- Table: `kpi_region_sales`
- Chart: Horizontal bar descending, teal, labels `revenue_share_pct`.
  Note in subtitle: state is synthetic, declared in Silver.
- Why: ranking bars beat a map when exact values matter and geography is
  synthetic — a map would imply real geographic precision.

```sql
SELECT
    state,
    net_revenue,
    estimated_profit,
    revenue_share_pct,
    state_revenue_rank,
    orders_paid,
    unique_customers
FROM salestream.salestream_gold.kpi_region_sales
ORDER BY net_revenue DESC;
```

### 2.5 Online vs In-store

- Table: `kpi_location_type_sales`
- Chart: Donut of `net_revenue` by `location` (Online sky, In-store orange),
  center label total revenue. Side table with margin and failed rate.
- Why: exactly two slices — the one case where a donut is clearer than bars.

```sql
SELECT
    location,
    net_revenue,
    revenue_share_pct,
    orders_paid,
    paid_orders_share_pct,
    profit_margin_pct,
    failed_rate_pct
FROM salestream.salestream_gold.kpi_location_type_sales
ORDER BY net_revenue DESC;
```

### 2.6 Hourly order pattern

- Table: `kpi_hourly_sales`
- Chart: Column, X `event_hour` natural order, Y `orders_paid` sky, line
  overlay `net_revenue` teal on secondary axis.
- Why: peak-hour shape is a column story; subtitle must declare event hour
  is synthetic.

```sql
SELECT
    event_hour,
    orders_paid,
    orders_total,
    net_revenue,
    average_order_value,
    failed_rate_pct
FROM salestream.salestream_gold.kpi_hourly_sales
ORDER BY event_hour;
```

### 2.7 Weekday vs weekend

- Table: `kpi_weekday_sales`
- Chart: Column, X `weekday_name` ordered by `weekday_number`, Y
  `net_revenue`; weekend bars orange, weekday bars teal.
- Why: one glance shows whether weekends carry the business.

```sql
SELECT
    weekday_number,
    weekday_name,
    is_weekend,
    net_revenue,
    orders_paid,
    average_order_value
FROM salestream.salestream_gold.kpi_weekday_sales
ORDER BY weekday_number;
```

---

## 4. Page 3 — Product Deep Dive

### 3.1 Top 10 and Bottom 10 products

- Table: `kpi_product_top_bottom_10`
- Chart: Two horizontal bar visuals from one dataset, filter
  `rank_type = 'TOP_10_BY_REVENUE'` teal and
  `rank_type = 'BOTTOM_10_BY_REVENUE'` rose. Y `product_name`, X `net_revenue`.
- Why: winners and losers side by side; rose reserved for the bottom list.

```sql
SELECT
    rank_type,
    rank_position,
    product_id,
    product_name,
    category,
    net_revenue,
    estimated_profit,
    quantity_sold_paid,
    orders_paid
FROM salestream.salestream_gold.kpi_product_top_bottom_10
ORDER BY rank_type, rank_position;
```

### 3.2 Margin vs revenue scatter (all 200 products)

- Table: `kpi_product_sales`
- Chart: Scatter. X `net_revenue`, Y `profit_margin_pct`, point size
  `quantity_sold_paid`, color by `category` (§1.2). Reference line at 0%
  margin in rose.
- Why: four quadrants in one view — stars top-right, loss-makers below zero,
  niche high-margin top-left. Bars cannot show this.

```sql
SELECT
    product_id,
    product_name,
    category,
    net_revenue,
    estimated_profit,
    profit_margin_pct,
    quantity_sold_paid,
    profit_per_unit_sold,
    product_revenue_rank
FROM salestream.salestream_gold.kpi_product_sales
ORDER BY product_revenue_rank;
```

### 3.3 Category × Location heatmap

- Table: `kpi_category_location`
- Chart: Heatmap, X `location`, Y `category`, cell color `net_revenue`
  teal intensity scale, value labels on.
- Why: 8×2 grid; heatmap shows channel strength per category instantly.

```sql
SELECT
    category,
    location,
    net_revenue,
    orders_paid,
    profit_margin_pct
FROM salestream.salestream_gold.kpi_category_location
ORDER BY category, location;
```

### 3.4 State × Category heatmap

- Table: `kpi_state_category_sales`
- Chart: Heatmap, X `category`, Y `state`, color `net_revenue`.
  Subtitle: state is synthetic.
- Why: 80 cells; only a heatmap keeps this readable. Shows where each
  category sells.

```sql
SELECT
    state,
    category,
    net_revenue,
    orders_paid
FROM salestream.salestream_gold.kpi_state_category_sales
ORDER BY state, category;
```

### 3.5 Price band concentration

- Table: `kpi_price_band_sales`
- Chart: Column in band order, Y `net_revenue` teal, line
  `profit_margin_pct` green secondary axis.
- Why: shows whether revenue lives in cheap volume or premium items, and
  whether margin follows price.

```sql
SELECT
    price_band,
    net_revenue,
    estimated_profit,
    profit_margin_pct,
    orders_paid,
    quantity_sold_paid
FROM salestream.salestream_gold.kpi_price_band_sales
ORDER BY price_band;
```

### 3.6 Basket size (quantity band)

- Table: `kpi_quantity_band_sales`
- Chart: Column in band order, Y `orders_paid` sky, labels
  `average_order_value`.
- Why: single-item vs large-basket mix drives fulfilment and discount policy.

```sql
SELECT
    quantity_band,
    orders_paid,
    net_revenue,
    average_order_value,
    avg_quantity_per_paid_order,
    profit_margin_pct
FROM salestream.salestream_gold.kpi_quantity_band_sales
ORDER BY quantity_band;
```

---

## 5. Page 4 — Customer

Note for the whole page subtitle: customer state, segment, and channel are
synthetic and declared in Silver. Customer count is small (25), so customer
visuals are ranking/table first, charts second.

### 4.1 Customer revenue ranking

- Table: `kpi_customer_sales`
- Chart: Horizontal bar, Y `customer_id`, X `net_revenue` teal, sorted by
  `customer_revenue_rank`. Tooltip: segment, state, churn risk.
- Why: with 25 customers, a ranked bar is the honest concentration view.

```sql
SELECT
    customer_id,
    customer_segment,
    state,
    net_revenue,
    estimated_profit,
    orders_paid,
    average_order_value,
    is_repeat_customer,
    days_since_last_order,
    churn_risk_label,
    customer_revenue_rank
FROM salestream.salestream_gold.kpi_customer_sales
ORDER BY customer_revenue_rank;
```

### 4.2 RFM segment donut

- Table: `kpi_customer_rfm` aggregated in the query
- Chart: Donut, slice = customer count by `rfm_segment`, RFM colors §1.2,
  labels show count and monetary revenue.
- Why: 5 segments, share-of-customers question — donut is correct here.

```sql
SELECT
    rfm_segment,
    COUNT(*) AS customers,
    ROUND(SUM(monetary_net_revenue), 2) AS monetary_net_revenue,
    ROUND(AVG(rfm_total_score), 2) AS avg_rfm_score
FROM salestream.salestream_gold.kpi_customer_rfm
GROUP BY rfm_segment
ORDER BY customers DESC;
```

### 4.3 Churn-risk table

- Table: `kpi_customer_sales`
- Chart: Table sorted by `days_since_last_order` descending, conditional
  color on `churn_risk_label` (churn colors §1.2).
- Why: churn is an action list, not a chart — names, days, value at risk.

```sql
SELECT
    customer_id,
    customer_segment,
    state,
    last_order_date,
    days_since_last_order,
    churn_risk_label,
    net_revenue,
    estimated_12m_customer_value,
    orders_paid
FROM salestream.salestream_gold.kpi_customer_sales
ORDER BY days_since_last_order DESC;
```

### 4.4 Segment revenue and repeat rate

- Table: `kpi_customer_segment_sales`
- Chart: Horizontal bar `net_revenue` by `customer_segment`, labels
  `revenue_share_pct` and `repeat_customer_rate_pct`.
- Why: segment value plus loyalty in one ranked view.

```sql
SELECT
    customer_segment,
    net_revenue,
    revenue_share_pct,
    unique_customers,
    repeat_customers,
    repeat_customer_rate_pct,
    average_order_value,
    profit_margin_pct
FROM salestream.salestream_gold.kpi_customer_segment_sales
ORDER BY net_revenue DESC;
```

### 4.5 Acquisition channel

- Table: `kpi_acquisition_channel_sales`
- Chart: Horizontal bar `net_revenue` by `acquisition_channel`, sky.
  Subtitle: channel is synthetic.
- Why: channel ranking; keep expectations honest with the synthetic note.

```sql
SELECT
    acquisition_channel,
    net_revenue,
    orders_paid,
    unique_customers,
    average_order_value,
    profit_margin_pct,
    failed_rate_pct
FROM salestream.salestream_gold.kpi_acquisition_channel_sales
ORDER BY net_revenue DESC;
```

---

## 6. Page 5 — Operations & Payment

Subtitle for the page: payment status, gateway, and fulfilment mode are
synthetic and declared in Silver.

### 5.1 Payment method outcome funnel

- Table: `kpi_payment_sales`
- Chart: Stacked horizontal bar per `payment_method`: `orders_paid` green,
  `orders_failed` rose, `orders_refunded` amber. Labels `failed_rate_pct`.
- Why: outcome mix per method; stacking shows total volume and failure share
  together. A true funnel would hide the method comparison.

```sql
SELECT
    payment_method,
    orders_total,
    orders_paid,
    orders_failed,
    orders_refunded,
    failed_rate_pct,
    refunded_rate_pct,
    net_revenue
FROM salestream.salestream_gold.kpi_payment_sales
ORDER BY orders_total DESC;
```

### 5.2 Gateway failure rate

- Table: `kpi_payment_gateway_sales`
- Chart: Column, X `payment_gateway`, Y `failed_rate_pct` rose, labels
  `orders_failed`. Secondary table with revenue.
- Why: failure rate is the gateway quality metric; rate chart, not volume.

```sql
SELECT
    payment_gateway,
    orders_total,
    orders_failed,
    failed_rate_pct,
    refunded_rate_pct,
    net_revenue
FROM salestream.salestream_gold.kpi_payment_gateway_sales
ORDER BY failed_rate_pct DESC;
```

### 5.3 Failed and refunded monthly trend

- Table: `kpi_failed_refunded_monthly`
- Chart: Line, X `month_start`, Y `failed_rate_pct` rose and
  `refunded_rate_pct` amber. Bars behind: `orders_total` slate at 30%.
- Why: rates over time expose operational drift; volume bars give context.

```sql
SELECT
    month_start,
    year_month,
    orders_total,
    orders_failed,
    orders_refunded,
    failed_rate_pct,
    refunded_rate_pct,
    failed_order_value,
    refunded_order_value,
    paid_net_revenue
FROM salestream.salestream_gold.kpi_failed_refunded_monthly
ORDER BY month_start;
```

### 5.4 Fulfilment mode

- Table: `kpi_fulfillment_sales`
- Chart: Horizontal bar `orders_paid` by `fulfillment_mode`, sky, labels
  `average_order_value` and `failed_rate_pct`.
- Why: fulfilment mix with value and failure context.

```sql
SELECT
    fulfillment_mode,
    orders_paid,
    orders_total,
    net_revenue,
    average_order_value,
    failed_rate_pct
FROM salestream.salestream_gold.kpi_fulfillment_sales
ORDER BY orders_paid DESC;
```

### 5.5 Discount impact and margin bands

- Tables: `kpi_discount_impact`, `kpi_discount_rate_band_sales`,
  `kpi_margin_band_sales`, `kpi_loss_making_by_category`
- Charts: (a) Grouped bar by `discount_status` (discount colors §1.2) with
  `average_order_value` and `profit_margin_pct` labels — UNKNOWN stays amber
  and separate, never merged. (b) Column by `margin_band` in band order,
  loss band rose, others green scale. (c) Horizontal bar
  `loss_making_paid_orders` by category, rose, labels `total_loss_amount`.
- Why: discount must prove it earns more than it costs; margin bands and
  loss-makers show where profit leaks.

```sql
SELECT
    discount_status,
    avg_discount_rate_pct,
    orders_paid,
    net_revenue,
    discount_amount,
    effective_discount_pct,
    average_order_value,
    profit_margin_pct
FROM salestream.salestream_gold.kpi_discount_impact
ORDER BY discount_status;
```

```sql
SELECT
    discount_rate_band,
    orders_paid,
    net_revenue,
    discount_amount,
    average_order_value,
    profit_margin_pct
FROM salestream.salestream_gold.kpi_discount_rate_band_sales
ORDER BY discount_rate_band;
```

```sql
SELECT
    margin_band,
    orders_paid,
    net_revenue,
    estimated_profit,
    loss_making_paid_orders
FROM salestream.salestream_gold.kpi_margin_band_sales
ORDER BY margin_band;
```

```sql
SELECT
    category,
    paid_orders,
    loss_making_paid_orders,
    loss_making_rate_pct,
    total_loss_amount,
    net_revenue,
    estimated_profit
FROM salestream.salestream_gold.kpi_loss_making_by_category
ORDER BY loss_making_paid_orders DESC;
```

---

## 7. Page 6 — Data Quality & Pipeline

This page is the trust proof. Mentor rule on the page subtitle: synthetic
data is allowed, 100% clean data is not — dirty rows are quarantined with
reason codes, never deleted.

### 6.1 Reconciliation counters

- Table: `kpi_data_quality`
- Chart: Counter cards for `bronze_rows`, `silver_clean_rows`,
  `quarantine_rows`, `reconciliation_clean_plus_quarantine` using
  `metric_value`, with `metric_rate_pct` as the card subtitle.
  Bronze slate, clean green, quarantine amber, reconciliation teal.
- Why: clean + quarantine = Bronze is the one equation the mentor must see.

```sql
SELECT
    metric_name,
    metric_value,
    denominator,
    metric_rate_pct,
    metric_definition
FROM salestream.salestream_gold.kpi_data_quality
ORDER BY metric_name;
```

### 6.2 Quarantine reason Pareto

- Table: `kpi_quarantine_reason`
- Chart: Column descending `quarantined_rows` amber + cumulative share line
  computed in the query, slate.
- Why: Pareto shows the few reasons causing most rejections — fix priority.

```sql
SELECT
    quarantine_reason_code,
    quarantined_rows,
    pct_of_quarantine_rows,
    ROUND(
        SUM(quarantined_rows) OVER (ORDER BY quarantined_rows DESC)
        * 100.0 / NULLIF(SUM(quarantined_rows) OVER (), 0), 2
    ) AS cumulative_pct
FROM salestream.salestream_gold.kpi_quarantine_reason
ORDER BY quarantined_rows DESC;
```

### 6.3 Quarantine monthly trend by reason

- Table: `kpi_quarantine_monthly_trend`
- Chart: Stacked column, X `month_start`, Y `quarantined_rows`, series
  `quarantine_reason_code` amber shades.
- Why: shows whether data quality improves or worsens over time.

```sql
SELECT
    month_start,
    quarantine_reason_code,
    quarantined_rows
FROM salestream.salestream_gold.kpi_quarantine_monthly_trend
ORDER BY month_start, quarantine_reason_code;
```

### 6.4 Pipeline health and synthetic declaration

- Tables: `kpi_pipeline_health`, `kpi_synthetic_column_declaration`,
  `kpi_imputed_row_impact`
- Charts: (a) Table of layer row counts with `health_status`. (b) Table of
  column name, origin type, definition — the governance evidence, linked
  from every page footer. (c) Small bar of imputed-row revenue contribution.
- Why: transparency visuals; tables are correct because the reader must
  read exact values and definitions.

```sql
SELECT
    layer,
    table_name,
    row_count,
    health_status
FROM salestream.salestream_gold.kpi_pipeline_health
ORDER BY layer, table_name;
```

```sql
SELECT *
FROM salestream.salestream_gold.kpi_synthetic_column_declaration;
```

```sql
SELECT
    is_imputed_price,
    is_imputed_total,
    orders_total,
    orders_paid,
    net_revenue,
    estimated_profit
FROM salestream.salestream_gold.kpi_imputed_row_impact
ORDER BY is_imputed_price, is_imputed_total;
```

---

## 8. Page 7 — Streaming Replay

Source: `salestream.salestream_gold.stream_replay_kpi_minute`, one row per
micro-batch. Subtitle must say: micro-batch replay simulation of live orders;
production design is Kafka → Structured Streaming → Bronze/Silver/Gold with
the same Silver and Gold logic. Add a `replay_run_id` filter widget,
defaulting to the latest run, so old demo runs do not mix.

### 7.1 Cumulative revenue by batch

- Chart: Area + line, X `batch_id`, Y `cumulative_net_revenue` gold area,
  `cumulative_orders` sky line on secondary axis.
- Why: the growing cumulative curve is the live-demo moment.

```sql
SELECT
    replay_run_id,
    batch_id,
    window_start,
    window_end,
    orders_in_batch,
    cumulative_orders,
    batch_net_revenue,
    cumulative_net_revenue
FROM salestream.salestream_gold.stream_replay_kpi_minute
ORDER BY replay_run_id, batch_id;
```

### 7.2 Orders and revenue per minute

- Chart: Column `orders_per_minute` sky + line `revenue_per_minute` teal,
  X `batch_id`.
- Why: throughput and value rate together prove streaming behaviour.

```sql
SELECT
    replay_run_id,
    batch_id,
    orders_per_minute,
    revenue_per_minute,
    batch_estimated_profit,
    failed_rate_pct
FROM salestream.salestream_gold.stream_replay_kpi_minute
ORDER BY replay_run_id, batch_id;
```

### 7.3 Batch outcome table

- Chart: Table by `batch_id`: paid, failed, refunded, failed rate, late
  orders, cumulative revenue. Conditional color: failed rate rose above
  the executive failed rate, late orders amber when above zero.
- Why: per-batch audit detail behind the two charts.

```sql
SELECT
    replay_run_id,
    batch_id,
    orders_in_batch,
    orders_paid,
    orders_failed,
    orders_refunded,
    failed_rate_pct,
    late_orders,
    batch_net_revenue,
    cumulative_net_revenue
FROM salestream.salestream_gold.stream_replay_kpi_minute
ORDER BY replay_run_id, batch_id;
```

---

## 9. Extra visuals already included beyond the first plan

Quarterly YoY, rolling 7/30-day and cumulative trend, category monthly
trend, state × category heatmap, price-band and basket-size analysis,
200-product margin scatter, RFM donut, churn action table, acquisition
channel, gateway failure rate, failed/refunded monthly trend, discount-rate
bands, margin bands, loss-making categories, quarantine Pareto and monthly
trend, imputed-row impact, synthetic declaration table, and the full
streaming replay page. City revenue (`kpi_city_sales`) is ready as an
optional drill-down table under State ranking if the mentor asks:

```sql
SELECT
    state,
    city,
    net_revenue,
    orders_paid,
    profit_margin_pct
FROM salestream.salestream_gold.kpi_city_sales
ORDER BY net_revenue DESC;
```

Not included, honestly: weekday × hour heatmap. Gold has hourly and weekday
as separate tables, not a combined grain, so that heatmap would need a new
Gold table or a Silver query. Dashboard reads Gold only, so it is excluded
rather than faked.

---

## 10. Build steps in Databricks (page by page)

1. Databricks left menu → **Dashboards** → **Create dashboard**.
   Name: `SaleStream Executive Dashboard`.
2. Open dashboard settings/theme. Set dark background `#0B1220` and card
   background `#111A2E` if the theme editor offers them. If not, continue —
   series colors below still carry the design.
3. For each page in §2–§8: add a page, name it exactly as the section title.
4. For each visual: **Add dataset** → paste the SQL from this file → run →
   confirm rows return → name the dataset after the Gold table, e.g.
   `ds_kpi_monthly_sales`. One dataset per query; reuse the executive
   summary dataset for all six counters.
5. Add the visual, choose the chart type named in the section, set X, Y,
   series, sort, and colors exactly as listed. Set the title and the
   subtitle with the source table name.
6. Add filters: date range on Page 1–2 time visuals (`transaction_date` /
   `month_start`), category filter on visual 2.3, `replay_run_id` filter on
   Page 7. Keep filters page-scoped so one page cannot silently change
   another page's numbers.
7. Add the revenue-rule footer text box to every page (§1 intro text).
8. Check every counter against `kpi_executive_summary` in Catalog Explorer
   and every total against the Gold reconciliation. A dashboard number that
   does not match Gold is a build error, not a rounding difference.
9. **Publish** the dashboard. Keep the draft for edits; share the published
   link for the mentor demo. Schedule refresh only after the pipeline job
   is the regular runner — manual refresh is correct while layers are run
   by hand.
10. GitHub: save this file as `docs/SALESTREAM_DASHBOARD_QUERIES.md` and
    push after the dashboard is published:
    `docs(dashboard): executive dashboard design and Gold queries`.

## 11. Demo order for the mentor (5 minutes)

1. Page 1 counters and trend — business result first.
2. Page 2 category and state — where revenue comes from.
3. Page 3 scatter and loss-makers — product decisions.
4. Page 5 payment failure and discount — operational leaks.
5. Page 6 reconciliation and quarantine Pareto — why the numbers are trusted.
6. Page 7 streaming replay — live behaviour, honest micro-batch label,
   Kafka production design explained from the subtitle.
