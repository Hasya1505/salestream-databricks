# SaleStream — Databricks Sales Analytics Pipeline

A production-style data engineering project on **Databricks Free Edition** that
turns raw retail sales data into governed KPIs, an executive dashboard, and
natural-language Genie agents — using a Medallion (Bronze → Silver → Gold)
architecture with data-quality quarantine, idempotent loads, audit trails,
pipeline orchestration, and an honest micro-batch streaming replay.

**Author:** Hasya Patel
**Repository:** [github.com/Hasya1505/salestream-databricks](https://github.com/Hasya1505/salestream-databricks)

---

## Overview

The source data is a retail store sales CSV with **12,575 transactions**
(2022-01-01 to 2025-01-18, 25 customers, 200 items, 8 categories). The raw
file is deliberately **not 100% clean**: it contains missing items, prices,
quantities, and blank discount flags. SaleStream keeps that dirt visible,
quarantines bad rows with reason codes instead of silently dropping them, and
reconciles every layer:

```text
Bronze raw rows        12,575
Silver clean rows      11,362
Silver quarantine       1,213
Reconciliation   11,362 + 1,213 = 12,575   ✔
Gold KPI tables            36
```

Key design decisions:

- **Batch for history, replay for streaming.** Historical CSV data is loaded
  with a batch Medallion pipeline. The streaming layer is a **micro-batch
  replay simulation** — Silver orders are replayed in event-time order in
  small batches and per-minute KPIs update after every batch. It is **not
  Kafka**: Databricks Free Edition cannot connect to an external Kafka
  broker, so the production Kafka design is documented separately below
  instead of being claimed as implemented.
- **Revenue includes PAID orders only.** FAILED and REFUNDED orders are
  reported separately as counts, rates, and excluded value — never added
  into revenue.
- **Synthetic columns are declared, never hidden.** Columns the source CSV
  did not have (event time, payment status, discount rate, customer state,
  product cost, and others) were generated deterministically and are labelled
  `SYNTHETIC` in code comments, table comments, and this README.
- **Every layer is idempotent.** Auto Loader checkpoints, Delta `MERGE`
  upserts, and deterministic replay keys mean a re-run or a pipeline retry
  creates zero duplicates.

---

## Architecture

```text
                         BATCH PIPELINE (history)
                         ------------------------

  CSV files
  (Unity Catalog Volume: landing)
        |
        |  Auto Loader, checkpoint, schema contract, file SHA-256
        v
  +------------------+     raw as received, dirty rows kept,
  |  BRONZE          |     ingestion metadata + audit
  |  raw_sales       |     12,575 rows
  +--------+---------+
           |
           |  clean, cast, dedupe, dimension joins,
           |  synthetic enrichment (declared), DQ rules
           v
  +------------------+     +----------------------+
  |  SILVER          |     |  SILVER QUARANTINE   |
  |  sales_enriched  |     |  quarantine_sales    |
  |  11,362 rows     |     |  1,213 rows + reason |
  +--------+---------+     +----------------------+
           |
           |  PAID-only revenue, MERGE by grain,
           |  reconciliation checks
           v
  +------------------+
  |  GOLD            |     36 KPI tables: executive summary,
  |  kpi_* tables    |     trends, category, product, customer,
  +--------+---------+     RFM, region, payment, discount,
           |               margin, data quality, pipeline health
           |
           +----------->  AI/BI Dashboard (7 pages)
           +----------->  4 Genie agents (natural language)


                         STREAMING REPLAY (simulation)
                         -----------------------------

  Silver orders (event-time order)
        |
        |  micro-batches: 50 orders/batch, 2s interval, max 20 batches
        v
  stream_replay_events  ->  stream_replay_kpi_minute
                            orders/min, revenue/min, failed rate,
                            cumulative revenue (grows every batch)
```

Orchestration runs the whole flow as one Databricks Workflow:

```text
validate_inputs -> bronze -> silver -> gold -> streaming_replay -> dq_gate
```

---

## Tech Stack

| Area | Technology |
|---|---|
| Platform | Databricks Free Edition (serverless compute) |
| Storage | Delta Lake tables in Unity Catalog |
| Ingestion | Auto Loader (`cloudFiles`) with checkpointing |
| Processing | PySpark / Spark SQL, Delta `MERGE INTO` |
| Orchestration | Databricks Jobs / Workflows (DAG, retries, timeouts, alerts) |
| Dashboard | Databricks AI/BI Dashboard (importable `.lvdash.json`) |
| Natural language | Databricks Genie (4 use-based agents) |
| Version control | GitHub, one commit per layer after a successful live run |

---

## Repository Structure

```text
salestream-databricks/
├── README.md
├── .gitignore
├── resources/
│   └── salestream_pipeline.yml          # Workflow DAG as code
├── src/
│   └── salestream/
│       ├── bronze/
│       │   └── 01_bronze_csv_load.py    # Auto Loader CSV load + audit + DQ report
│       ├── silver/
│       │   └── 02_silver_enrichment.py  # Clean, dedupe, quarantine, dim joins
│       ├── gold/
│       │   └── 03_gold_kpis.py          # 36 KPI tables, MERGE, reconciliation
│       ├── streaming/
│       │   └── 04_streaming_replay.py   # Micro-batch replay, per-minute KPI
│       └── quality/
│           └── 05_dq_quarantine_test.py # DQ test batch proof (isolated tables)
├── dashboard/
│   ├── salestream_executive_dashboard_v5.lvdash.json
│   ├── SALESTREAM_DASHBOARD_QUERIES.md
│   └── SALESTREAM_DASHBOARD_THEME_STEPS.md
├── genie/
│   ├── SALESTREAM_GENIE_4_AGENTS_SETUP.md
│   └── instructions/
│       ├── 01_executive_genie_instructions.txt
│       ├── 02_sales_category_genie_instructions.txt
│       ├── 03_customer_genie_instructions.txt
│       └── 04_operations_payment_genie_instructions.txt
└── docs/
    ├── SALESTREAM_PROJECT_PLAN.md
    └── screenshots/                     # Dashboard, DAG, Genie screenshots
```

Data files (CSV) are **never committed to GitHub**. They live in the Unity
Catalog Volume described in the setup section.

---

## Data Flow and Layer Details

### Bronze — raw ingestion

- Source: `retail_store_sales.csv` in the landing Volume.
- Auto Loader with `trigger(availableNow=True)`, explicit schema contract,
  header check, and file SHA-256 recorded before load.
- Rows are stored **exactly as received** — nulls and dirt included — plus
  ingestion metadata (`_ingested_at`, source file, record hash) and
  `_rescued_data` for schema drift.
- A data-quality report counts nulls per column (Item 1,213, Price 609,
  Quantity 604, Total Spent 604, Discount blank 4,199) but cleans nothing.
- Re-running the load reads **0 new rows** — the checkpoint makes it
  idempotent. Every run writes an audit row to
  `salestream.salestream_ops.ingestion_audit`.

### Silver — clean, quarantine, enrich

- Type casting with `try_cast`, blank strings treated as NULL, deduplication
  on transaction id keeping the latest ingested row.
- Rows that fail DQ rules (for example missing item, non-positive quantity)
  go to `quarantine_sales` with reason codes and the raw record preserved.
  Nothing is deleted: **11,362 clean + 1,213 quarantine = 12,575 Bronze**.
- Reference dimensions `dim_customer` (25 rows) and `dim_product` (200 rows)
  are upserted with `MERGE` and joined for state, segment, and product cost.
- Blank discount is treated as **UNKNOWN** (rate 0, flagged) — not silently
  converted into a discount. Imputed values carry `is_imputed_*` flags.
- Aggregates that need full history (such as customer transaction count) are
  computed in Gold, not stamped onto Silver rows, to avoid future leakage.

### Gold — 36 KPI tables

Gold reads Silver only and writes 36 KPI tables in
`salestream.salestream_gold`, grouped by the question each one answers:

| Group | Examples |
|---|---|
| Executive | `kpi_executive_summary` (one-row headline KPIs) |
| Time | daily trend with rolling 7/30-day and cumulative revenue, monthly MoM, quarterly YoY, hourly, weekday |
| Product | category sales and share, product sales, top/bottom 10, price band, basket size, state × category |
| Customer | customer ranking, segment, acquisition channel, RFM with churn-risk labels |
| Region & operations | state, city, Online vs In-store, payment status, gateway, fulfilment, failed/refunded monthly trend |
| Discount & margin | discount impact (APPLIED / NOT_APPLIED / UNKNOWN), discount rate bands, margin bands, loss-making categories |
| Quality & governance | data quality, quarantine reason and trend, imputed-row impact, pipeline health, synthetic column declaration |

Rules enforced in Gold:

- Revenue, profit, COGS, discount amount, and average order value include
  **PAID orders only**.
- Percentages, rates, and averages are never summed across grains.
- Each table is created once, then updated with `MERGE` on its grain, so a
  re-run produces no duplicates.
- Reconciliation asserts Silver PAID net revenue equals Gold daily, monthly,
  category, and executive revenue.

### Streaming replay — micro-batch simulation

- Silver orders from the last 90 days are replayed in event-time order:
  50 orders per batch, 2-second interval, at most 20 batches by default.
- Each batch merges into `stream_replay_events` and
  `stream_replay_kpi_minute` (orders/min, revenue/min, failed rate,
  cumulative revenue) and writes one audit row per batch.
- Deterministic keys `(replay_run_id, txn_id)` and `(replay_run_id, batch_id)`
  make a re-run of the same replay idempotent; a watermark flags late orders.
- Historical Gold tables are never touched by the replay.
- **This is a simulation, not Kafka.** See the production design below.

### Data-quality test batch

`05_dq_quarantine_test.py` runs a separate 250-row test file
(80 NULL_PRICE, 80 negative quantity, 90 valid-but-existing transactions)
against isolated test tables in the ops schema. Expected proof:

```text
Quarantine                       160
Duplicate existing transactions   90
Inserted into production           0
Production counts unchanged   11,362 clean / 1,213 quarantine
Result: DQ TEST: PASS
```

---

## Synthetic Data Declaration

The source CSV was missing columns needed for a realistic sales pipeline.
With mentor approval, the following were generated **deterministically**
(seeded by transaction id hash, so re-runs produce identical values) and are
declared synthetic in code, table comments, the dashboard, and Genie
instructions:

| Synthetic column / table | Why it exists |
|---|---|
| `event_time`, `event_hour` | Source had dates only; streaming replay needs intraday order (08:00–22:00) |
| `payment_status`, `payment_gateway` | Needed for failed/refunded analysis (~90% PAID, 6% FAILED, 4% REFUNDED) |
| `discount_rate` | Source had only a True/False/blank flag; rate 5–20% applied only where status is APPLIED |
| `fulfillment_mode` | Online / pickup / delivery style operations analysis |
| `dim_customer`: state, city, segment, acquisition channel | Regional and customer analysis |
| `dim_product`: product name, list price, unit cost, target margin | Margin and profit calculation |

Dirty data was **not** removed to make the project look clean: nulls,
blank discounts, and quarantined rows remain visible and reconciled.

---

## Setup (Databricks Free Edition)

### 1. Create catalog, schemas, and Volume

In the Databricks UI (Catalog explorer), create:

```text
Catalog:  salestream
Schemas:  salestream.salestream_bronze
          salestream.salestream_silver
          salestream.salestream_gold
          salestream.salestream_ops
Volume:   salestream.salestream_bronze.landing
```

Inside the `landing` Volume, create four directories:

```text
/Volumes/salestream/salestream_bronze/landing/raw_sales/
/Volumes/salestream/salestream_bronze/landing/reference_dims/
/Volumes/salestream/salestream_bronze/landing/test_data/
/Volumes/salestream/salestream_bronze/landing/archive/
```

### 2. Upload CSV files

| File | Upload to |
|---|---|
| `retail_store_sales.csv` | `landing/raw_sales/` |
| `dim_customer.csv`, `dim_product.csv` | `landing/reference_dims/` |
| `salestream_dq_quarantine_test.csv` | `landing/test_data/` |

Verify each file name exactly (no ` (1)` suffix) and check the uploaded size
before running any notebook.

### 3. Connect the Git folder

Clone this repository as a Databricks Git Folder, link a GitHub personal
access token under Settings → Linked accounts, and attach **Serverless**
compute to each notebook.

### 4. Run in order

Run each notebook cell by cell (Shift+Enter) the first time, and check the
verification cell output before moving to the next layer:

```text
1. src/salestream/bronze/01_bronze_csv_load.py      -> 12,575 rows, re-run loads 0
2. src/salestream/silver/02_silver_enrichment.py    -> 11,362 clean + 1,213 quarantine
3. src/salestream/gold/03_gold_kpis.py              -> 36 KPI tables, reconciliation PASS
4. src/salestream/streaming/04_streaming_replay.py  -> per-batch lines, cumulative revenue grows
5. src/salestream/quality/05_dq_quarantine_test.py  -> DQ TEST: PASS
```

### 5. Create the pipeline Workflow

Create a Job named `salestream_pipeline` following
`resources/salestream_pipeline.yml`:

```text
validate_inputs (SQL)
  -> bronze (Notebook)
  -> silver (Notebook)
  -> gold (Notebook)
  -> streaming_replay (Notebook)
  -> dq_gate (SQL)
```

- Every task depends on the previous task; a failure skips downstream tasks
  so bad data never reaches Gold.
- Retries: Bronze/Silver/Gold 2 retries, Streaming 1 — safe because every
  layer is idempotent.
- Timeouts: validate/DQ gate 10 min, Bronze/Silver/Streaming 30 min,
  Gold 60 min.
- `max_concurrent_runs: 1` with queueing enabled; schedule defined daily
  06:00 Asia/Kolkata but **paused** — use Run now for demos.
- Failure email notifications; a failed run can be continued with
  **Repair run**, which re-runs only failed and skipped tasks.
- The DQ gate fails the whole run if clean + quarantine ≠ Bronze.

### 6. Import the dashboard

Databricks → Dashboards → **Import dashboard from file** →
`dashboard/salestream_executive_dashboard_v5.lvdash.json`, warehouse
**Serverless Starter Warehouse**, dark appearance with orange accent
(`#F97316`). Theme steps are in `dashboard/SALESTREAM_DASHBOARD_THEME_STEPS.md`.

### 7. Create the Genie agents

Follow `genie/SALESTREAM_GENIE_4_AGENTS_SETUP.md`: create each Space, add
only that agent's tables, paste its instruction file from
`genie/instructions/`, add the sample questions, and run the benchmark
questions before sharing.

---

## Dashboard — 7 Pages

The AI/BI dashboard reads **Gold tables only** (never Bronze or Silver
directly), with a dark theme, orange primary colour, and a fixed colour per
category on every page.

| Page | What it shows |
|---|---|
| Executive Overview | 6 headline KPI cards, daily revenue trend with rolling average, monthly MoM |
| Sales Analysis | Quarterly YoY, category share, state ranking, Online vs In-store, hourly orders |
| Product Deep Dive | Top/bottom 10 products, margin-vs-revenue scatter, category × location heatmap, price bands |
| Customer | Customer revenue ranking, RFM donut, churn-risk action table, segment and channel |
| Operations & Payment | Payment outcomes, gateway failure rate, failed/refunded trend, discount and margin bands, loss-making categories |
| Data Quality & Pipeline | Clean + quarantine = Bronze reconciliation, quarantine Pareto, pipeline health, synthetic declaration |
| Streaming Replay | Cumulative revenue area chart, orders/min and revenue/min per batch |

Every page carries the footer rule: *Revenue includes PAID orders only.*

---

## Genie Agents — 4 Use-Based Spaces

Instead of one Genie Space over all 36 tables (which invites wrong-grain
SQL and double counting), SaleStream uses four curated agents. Each has a
small table list, dedicated guardrail instructions, sample questions, and
benchmark checks.

| Agent | Tables | Answers questions about |
|---|---:|---|
| SaleStream Executive Genie | 4 | Headline KPIs, monthly/quarterly growth, MoM/YoY, daily trend |
| SaleStream Sales and Category Genie | 5 | Category, product, and state revenue ranking and share |
| SaleStream Customer Genie | 4 | Customer ranking, RFM segments, churn risk, segment revenue |
| SaleStream Operations and Payment Genie | 6 | Failed/refunded rates, gateway performance, discount impact |

Common guardrails in every agent: revenue is PAID-only, UNKNOWN discount is
never merged with APPLIED, synthetic columns are declared, percentages are
never summed, and one question uses one table at the correct grain.

Example questions:

- "What is total net revenue and profit margin?"
- "Which category has the highest revenue share?"
- "List customers at high churn risk with high value."
- "Which payment gateway has the highest failure rate?"

---

## Production Kafka Design (Documented, Not Implemented)

Databricks Free Edition cannot connect to an external Kafka broker, so live
Kafka ingestion is designed here rather than claimed:

```text
POS / Web / Mobile App
        |
        |  order events (JSON/Avro, Schema Registry)
        v
Kafka topic: sales_orders   (partitioned by store/region, SASL/TLS,
        |                    credentials in a secret scope, never in code)
        v
Spark Structured Streaming -> Bronze (raw events, checkpoint)
        |
        v
Silver (same clean / dedupe / quarantine logic as this project)
        |
        v
Gold KPI tables (same MERGE logic) -> Dashboard + Genie
```

Production concerns covered by the design: exactly-once delivery via
checkpoint + Delta MERGE, watermarking for late events, a dead-letter queue
for poison messages, consumer-lag monitoring and alerts, and CDC
(Debezium) as an alternative source from an operational database. In this
project, the micro-batch replay stands in for the Kafka consumer so the
Silver and Gold logic is identical to what production would run.

---

## Screenshots

Add screenshots under `docs/screenshots/` and link them here:

| Screenshot | File |
|---|---|
| Dashboard — Executive Overview | `docs/screenshots/dashboard-executive.png` |
| Dashboard — Streaming Replay | `docs/screenshots/dashboard-streaming.png` |
| Pipeline DAG (all tasks green) | `docs/screenshots/pipeline-dag.png` |
| Genie agent answering a question | `docs/screenshots/genie-agent.png` |
| Gold KPI tables in Catalog | `docs/screenshots/gold-tables.png` |

<!-- Example once screenshots are added:
![Executive Dashboard](docs/screenshots/dashboard-executive.png)
-->

---

## Project Status

- [x] Bronze ingestion with audit and idempotent re-run
- [x] Silver clean + quarantine with reconciliation
- [x] Gold 36 KPI tables
- [x] Micro-batch streaming replay
- [x] Workflow pipeline with retries, timeouts, and DQ gate
- [x] DQ test batch proof
- [x] 7-page executive dashboard
- [x] 4 use-based Genie agents
- [ ] Final screenshots and documentation polish

---

## Author

**Hasya Patel** — AI Developer & Data Engineer
GitHub: [github.com/Hasya1505](https://github.com/Hasya1505)
