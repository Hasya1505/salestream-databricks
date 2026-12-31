# Databricks notebook source
# MAGIC %md
# MAGIC # SaleStream — Gold Layer: Expanded KPI Aggregation Tables
# MAGIC
# MAGIC **Layer:** Gold only. This notebook reads the Silver tables and builds
# MAGIC business-ready KPI tables for dashboards, reporting, and Genie.
# MAGIC It does not clean raw data and it does not run the streaming replay.
# MAGIC
# MAGIC | Item | Value |
# MAGIC |---|---|
# MAGIC | Input clean | `salestream.salestream_silver.sales_enriched` (11,362 rows expected) |
# MAGIC | Input quarantine | `salestream.salestream_silver.quarantine_sales` (1,213 rows expected) |
# MAGIC | Input Bronze (health check) | `salestream.salestream_bronze.raw_sales` (12,575 rows expected) |
# MAGIC | Output | KPI tables in `salestream.salestream_gold` |
# MAGIC | Audit | `salestream.salestream_ops.gold_run_audit` |
# MAGIC | Revenue rule | Revenue, profit, COGS, and discount include **PAID orders only** |
# MAGIC | Failed / refunded | Counted separately with rates; never included in revenue |
# MAGIC | Discount rule | `APPLIED`, `NOT_APPLIED`, and `UNKNOWN` remain separate |
# MAGIC | Write rule | `MERGE INTO` on each KPI grain; re-running creates no duplicates |
# MAGIC
# MAGIC ## How to run
# MAGIC 1. In the Databricks Git folder, open `src/salestream/` and create a folder named `gold` if it does not exist.
# MAGIC 2. Import this file into `src/salestream/gold/03_gold_kpis.py`.
# MAGIC 3. Open the notebook and select **Connect → Serverless**.
# MAGIC 4. Run cells one by one from top to bottom with **Shift + Enter**. Do not use Run All for the first run.
# MAGIC 5. Check the reconciliation cell. Silver PAID net revenue must equal Gold daily net revenue.
# MAGIC 6. Push to GitHub only after a successful run:
# MAGIC    `feat(gold): expanded KPI aggregation tables`
# MAGIC
# MAGIC ## KPI groups built by this notebook
# MAGIC - **Executive:** one-row executive summary for dashboard and Genie.
# MAGIC - **Time:** daily, daily trend with rolling 7/30-day and cumulative revenue,
# MAGIC   monthly with month-over-month growth, quarterly with quarter-over-quarter
# MAGIC   and year-over-year growth, hourly, weekday, category-monthly trend.
# MAGIC - **Product:** category rank and revenue share, product, top/bottom 10 products,
# MAGIC   category × location, state × category, price band, quantity/basket band.
# MAGIC - **Customer:** customer value and lifetime-value estimate, segment,
# MAGIC   acquisition channel, RFM with churn-risk label, repeat-customer rate.
# MAGIC - **Region and operations:** state, city, location type, payment method,
# MAGIC   payment gateway, fulfilment mode, monthly failed/refunded trend.
# MAGIC - **Discount and margin:** discount impact, discount-rate band, margin band,
# MAGIC   loss-making orders by category.
# MAGIC - **Quality and governance:** data-quality metrics, quarantine reason and trend,
# MAGIC   imputed-row impact, pipeline health, synthetic-column declaration.
# MAGIC
# MAGIC ## Important definitions
# MAGIC - `net_revenue` = sum of Silver `net_amount` for PAID orders only.
# MAGIC - `gross_revenue` = sum of Silver `gross_amount` for PAID orders only.
# MAGIC - `estimated_profit` and `estimated_cogs` use synthetic product cost from Silver.
# MAGIC - `average_order_value` = PAID net revenue / PAID orders.
# MAGIC - `profit_margin_pct` = estimated profit / PAID net revenue × 100.
# MAGIC - Synthetic Silver columns remain declared in the declaration KPI table.
# MAGIC   Gold does not present synthetic values as source-system facts.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 1 — Configuration
# MAGIC
# MAGIC One environment and one set of names. These values match the actual
# MAGIC Databricks structure created in Step 0 and used by Bronze and Silver.

# COMMAND ----------

import re
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F

RUN_ID = str(uuid.uuid4())
PIPELINE_NAME = "salestream_gold_kpis"
STARTED_AT = datetime.now(timezone.utc)

CATALOG = "salestream"
BRONZE_SCHEMA = "salestream_bronze"
SILVER_SCHEMA = "salestream_silver"
GOLD_SCHEMA = "salestream_gold"
OPS_SCHEMA = "salestream_ops"

BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.raw_sales"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.sales_enriched"
QUARANTINE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.quarantine_sales"
DIM_CUSTOMER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.dim_customer"
DIM_PRODUCT_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.dim_product"
AUDIT_TABLE = f"{CATALOG}.{OPS_SCHEMA}.gold_run_audit"

EXPECTED = {
    "bronze_rows": 12_575,
    "silver_rows": 11_362,
    "quarantine_rows": 1_213,
    "dim_customer_rows": 25,
    "dim_product_rows": 200,
}

# Reconciliation tolerance in currency units. KPI sums are rounded to two
# decimals, so a small tolerance prevents false failures from rounding.
RECONCILIATION_TOLERANCE = 1.00

print(f"Pipeline       : {PIPELINE_NAME}")
print(f"Run ID         : {RUN_ID}")
print(f"Started at UTC : {STARTED_AT.isoformat()}")
print(f"Silver input   : {SILVER_TABLE}")
print(f"Gold schema    : {CATALOG}.{GOLD_SCHEMA}")
print(f"Audit table    : {AUDIT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2 — Input validation
# MAGIC
# MAGIC Gold fails fast if Silver is missing or empty. Building KPI tables from
# MAGIC the wrong input would produce confident but incorrect business numbers.

# COMMAND ----------

required_tables = [
    BRONZE_TABLE,
    SILVER_TABLE,
    QUARANTINE_TABLE,
    DIM_CUSTOMER_TABLE,
    DIM_PRODUCT_TABLE,
]

missing_tables = [t for t in required_tables if not spark.catalog.tableExists(t)]
if missing_tables:
    raise RuntimeError(
        "Required input table(s) not found: " + ", ".join(missing_tables)
        + ". Run Bronze and Silver successfully before Gold."
    )

input_counts = {t: spark.table(t).count() for t in required_tables}
for table_name, row_count in input_counts.items():
    print(f"{table_name}: {row_count:,} rows")

if input_counts[SILVER_TABLE] == 0:
    raise RuntimeError("Silver sales_enriched is empty. Gold cannot be built.")

silver_columns = set(spark.table(SILVER_TABLE).columns)
required_columns = {
    "txn_id", "customer_id", "category", "product_id", "product_name",
    "price_per_unit", "quantity", "gross_amount", "discount_status",
    "discount_rate", "discount_amount", "net_amount", "estimated_cogs",
    "estimated_profit", "profit_margin_pct", "payment_method",
    "payment_status", "payment_gateway", "location", "fulfillment_mode",
    "transaction_date", "event_time", "event_hour", "is_weekend", "state",
    "city", "customer_segment", "acquisition_channel", "is_imputed_price",
    "is_imputed_total",
}
missing_columns = sorted(required_columns - silver_columns)
if missing_columns:
    raise RuntimeError(
        "Silver schema contract failed. Missing column(s): "
        + ", ".join(missing_columns)
    )

print("Input validation: PASS")
print(
    "Expected check: "
    f"Bronze {EXPECTED['bronze_rows']:,}, "
    f"Silver {EXPECTED['silver_rows']:,}, "
    f"Quarantine {EXPECTED['quarantine_rows']:,}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3 — Gold base view and shared metric definitions
# MAGIC
# MAGIC Every KPI table uses the same base view and the same metric definitions.
# MAGIC This prevents one table from counting revenue differently from another.
# MAGIC
# MAGIC PAID-only money columns are created once here:
# MAGIC `paid_net_amount`, `paid_gross_amount`, `paid_discount_amount`,
# MAGIC `paid_cogs`, and `paid_profit`. FAILED and REFUNDED orders contribute
# MAGIC to order counts and rates, but contribute zero to revenue and profit.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW gold_base AS
SELECT
    *,
    CASE WHEN payment_status = 'PAID' THEN 1 ELSE 0 END AS is_paid,
    CASE WHEN payment_status = 'FAILED' THEN 1 ELSE 0 END AS is_failed,
    CASE WHEN payment_status = 'REFUNDED' THEN 1 ELSE 0 END AS is_refunded,
    CASE WHEN payment_status = 'PAID' THEN net_amount ELSE 0 END AS paid_net_amount,
    CASE WHEN payment_status = 'PAID' THEN gross_amount ELSE 0 END AS paid_gross_amount,
    CASE WHEN payment_status = 'PAID' THEN discount_amount ELSE 0 END AS paid_discount_amount,
    CASE WHEN payment_status = 'PAID' THEN estimated_cogs ELSE 0 END AS paid_cogs,
    CASE WHEN payment_status = 'PAID' THEN estimated_profit ELSE 0 END AS paid_profit,
    CASE WHEN payment_status = 'PAID' THEN quantity ELSE 0 END AS paid_quantity,
    YEAR(transaction_date) AS order_year,
    QUARTER(transaction_date) AS order_quarter,
    MONTH(transaction_date) AS order_month,
    DATE_TRUNC('month', transaction_date) AS month_start,
    DATE_TRUNC('quarter', transaction_date) AS quarter_start,
    DATE_FORMAT(transaction_date, 'yyyy-MM') AS year_month,
    DATE_FORMAT(transaction_date, 'EEEE') AS weekday_name,
    DAYOFWEEK(transaction_date) AS weekday_number,
    CASE
        WHEN price_per_unit < 10 THEN '01. Under 10'
        WHEN price_per_unit < 25 THEN '02. 10 to under 25'
        WHEN price_per_unit < 50 THEN '03. 25 to under 50'
        WHEN price_per_unit < 100 THEN '04. 50 to under 100'
        ELSE '05. 100 and above'
    END AS price_band,
    CASE
        WHEN quantity = 1 THEN '01. Single item'
        WHEN quantity BETWEEN 2 AND 3 THEN '02. Small basket (2-3)'
        WHEN quantity BETWEEN 4 AND 5 THEN '03. Medium basket (4-5)'
        ELSE '04. Large basket (6+)'
    END AS quantity_band,
    CASE
        WHEN discount_status <> 'APPLIED' THEN 'No applied discount'
        WHEN discount_rate < 0.10 THEN '01. Under 10%'
        WHEN discount_rate < 0.15 THEN '02. 10% to under 15%'
        ELSE '03. 15% and above'
    END AS discount_rate_band,
    CASE
        WHEN profit_margin_pct IS NULL THEN 'Unknown'
        WHEN profit_margin_pct < 0 THEN '01. Loss (<0%)'
        WHEN profit_margin_pct < 10 THEN '02. Low (0% to under 10%)'
        WHEN profit_margin_pct < 25 THEN '03. Medium (10% to under 25%)'
        WHEN profit_margin_pct < 40 THEN '04. High (25% to under 40%)'
        ELSE '05. Very high (40%+)'
    END AS margin_band
FROM {SILVER_TABLE}
""")

# Shared aggregate block used by grouped KPI queries. Keeping the definition
# in one place is a production control: every KPI table calculates revenue,
# profit, rates, and average order value in exactly the same way.
METRICS = """
    COUNT(*) AS orders_total,
    SUM(is_paid) AS orders_paid,
    SUM(is_failed) AS orders_failed,
    SUM(is_refunded) AS orders_refunded,
    ROUND(SUM(is_failed) * 100.0 / NULLIF(COUNT(*), 0), 2) AS failed_rate_pct,
    ROUND(SUM(is_refunded) * 100.0 / NULLIF(COUNT(*), 0), 2) AS refunded_rate_pct,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT(DISTINCT product_id) AS unique_products,
    SUM(paid_quantity) AS quantity_sold_paid,
    ROUND(AVG(CASE WHEN is_paid = 1 THEN quantity END), 2) AS avg_quantity_per_paid_order,
    ROUND(SUM(paid_gross_amount), 2) AS gross_revenue,
    ROUND(SUM(paid_discount_amount), 2) AS discount_amount,
    ROUND(SUM(paid_net_amount), 2) AS net_revenue,
    ROUND(SUM(paid_cogs), 2) AS estimated_cogs,
    ROUND(SUM(paid_profit), 2) AS estimated_profit,
    ROUND(SUM(paid_profit) * 100.0 / NULLIF(SUM(paid_net_amount), 0), 2) AS profit_margin_pct,
    ROUND(SUM(paid_net_amount) / NULLIF(SUM(is_paid), 0), 2) AS average_order_value,
    ROUND(SUM(paid_discount_amount) * 100.0 / NULLIF(SUM(paid_gross_amount), 0), 2) AS effective_discount_pct,
    SUM(CASE WHEN is_paid = 1 AND estimated_profit < 0 THEN 1 ELSE 0 END) AS loss_making_paid_orders,
    ROUND(SUM(CASE WHEN is_paid = 1 AND estimated_profit < 0 THEN estimated_profit ELSE 0 END), 2) AS loss_amount
"""

base_summary = spark.sql("""
    SELECT
        COUNT(*) AS silver_rows,
        SUM(is_paid) AS paid_orders,
        SUM(is_failed) AS failed_orders,
        SUM(is_refunded) AS refunded_orders,
        ROUND(SUM(paid_net_amount), 2) AS paid_net_revenue,
        MIN(transaction_date) AS min_transaction_date,
        MAX(transaction_date) AS max_transaction_date
    FROM gold_base
""").collect()[0]

print("Gold base view ready: gold_base")
print(f"Silver rows        : {base_summary['silver_rows']:,}")
print(f"PAID orders        : {base_summary['paid_orders']:,}")
print(f"FAILED orders      : {base_summary['failed_orders']:,}")
print(f"REFUNDED orders    : {base_summary['refunded_orders']:,}")
print(f"PAID net revenue   : {base_summary['paid_net_revenue']:,.2f}")
print(f"Date range         : {base_summary['min_transaction_date']} to {base_summary['max_transaction_date']}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 4 — Audit table
# MAGIC
# MAGIC Every Gold run writes one audit record with input counts, output table
# MAGIC count, reconciliation values, status, and error detail when applicable.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
    run_id STRING COMMENT 'Unique Gold run identifier.',
    pipeline_name STRING COMMENT 'Notebook or pipeline that ran.',
    layer STRING COMMENT 'Medallion layer written.',
    status STRING COMMENT 'SUCCESS or FAILED.',
    started_at TIMESTAMP COMMENT 'Run start time in UTC.',
    finished_at TIMESTAMP COMMENT 'Run finish time in UTC.',
    bronze_rows BIGINT COMMENT 'Bronze row count at run time.',
    silver_rows BIGINT COMMENT 'Silver clean row count at run time.',
    quarantine_rows BIGINT COMMENT 'Silver quarantine row count at run time.',
    kpi_tables_written INT COMMENT 'Number of Gold KPI tables written.',
    silver_paid_net_revenue DOUBLE COMMENT 'Silver PAID net revenue used for reconciliation.',
    gold_daily_net_revenue DOUBLE COMMENT 'Gold daily PAID net revenue used for reconciliation.',
    reconciliation_difference DOUBLE COMMENT 'Absolute difference between Silver and Gold revenue.',
    error_message STRING COMMENT 'Error detail for FAILED runs; null for SUCCESS.'
)
USING DELTA
COMMENT 'SaleStream Gold run audit: one row per Gold KPI build run.'
TBLPROPERTIES ('salestream.layer' = 'ops', 'salestream.table_type' = 'audit')
""")
print(f"Audit table ready: {AUDIT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 5 — KPI write helper: create once, then MERGE by grain
# MAGIC
# MAGIC The first run creates each Delta KPI table. Later runs merge on the
# MAGIC declared grain keys, so the same day, month, category, customer, or
# MAGIC other grain is updated instead of duplicated. This is the same
# MAGIC idempotency pattern used in Silver and keeps Gold safe for replay batches.

# COMMAND ----------

def gold_table(table_name):
    return f"{CATALOG}.{GOLD_SCHEMA}.{table_name}"


def write_kpi(table_name, merge_keys, query, description):
    """Create a Gold KPI table once, then MERGE by its declared grain."""
    target = gold_table(table_name)
    source_view = "gold_src_" + re.sub(r"[^a-z0-9_]", "_", table_name.lower())

    result_df = (
        spark.sql(query)
        .withColumn("_gold_run_id", F.lit(RUN_ID))
        .withColumn("_gold_processed_at", F.current_timestamp())
    )

    # A KPI grain must be unique before MERGE. Duplicate grain rows would
    # make the merge ambiguous and indicate a defect in the KPI query.
    grain_count = result_df.count()
    distinct_grain_count = result_df.select(*merge_keys).distinct().count()
    if grain_count != distinct_grain_count:
        raise RuntimeError(
            f"KPI grain check failed for {table_name}: {grain_count} rows but "
            f"{distinct_grain_count} distinct grain keys {merge_keys}."
        )

    if not spark.catalog.tableExists(target):
        (
            result_df.write.format("delta")
            .mode("overwrite")
            .saveAsTable(target)
        )
        action = "created"
    else:
        result_df.createOrReplaceTempView(source_view)
        join_condition = " AND ".join(
            [f"t.{key} <=> s.{key}" for key in merge_keys]
        )
        spark.sql(f"""
            MERGE INTO {target} AS t
            USING {source_view} AS s
            ON {join_condition}
            WHEN MATCHED THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)
        action = "merged"

    spark.sql(f"COMMENT ON TABLE {target} IS '{description}'")
    spark.sql(f"""
        ALTER TABLE {target}
        SET TBLPROPERTIES (
            'salestream.layer' = 'gold',
            'salestream.table_type' = 'kpi',
            'salestream.revenue_rule' = 'paid_orders_only'
        )
    """)

    final_count = spark.table(target).count()
    print(f"{table_name:<38} {action:<8} source={grain_count:>6,} final={final_count:>6,}")
    return {
        "table_name": table_name,
        "action": action,
        "source_rows": grain_count,
        "final_rows": final_count,
    }

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 6 — KPI definitions
# MAGIC
# MAGIC Each definition declares three things: table name, merge grain, and SQL.
# MAGIC The grain declaration is part of the production contract. A KPI table
# MAGIC without a clear grain cannot be merged or reconciled safely.

# COMMAND ----------

KPI_DEFINITIONS = [
    # ------------------------------------------------------------------
    # Executive summary: one row for dashboard cards and Genie answers.
    # ------------------------------------------------------------------
    (
        "kpi_executive_summary",
        ["summary_id"],
        f"""
        WITH totals AS (
            SELECT {METRICS},
                MIN(transaction_date) AS period_start,
                MAX(transaction_date) AS period_end,
                COUNT(DISTINCT transaction_date) AS active_sales_days
            FROM gold_base
        ),
        repeat_customers AS (
            SELECT
                COUNT(*) AS total_customers,
                SUM(CASE WHEN paid_orders >= 2 THEN 1 ELSE 0 END) AS repeat_customers
            FROM (
                SELECT customer_id, SUM(is_paid) AS paid_orders
                FROM gold_base
                GROUP BY customer_id
            )
        ),
        top_category AS (
            SELECT category AS top_category, SUM(paid_net_amount) AS top_category_revenue
            FROM gold_base GROUP BY category
            ORDER BY top_category_revenue DESC LIMIT 1
        ),
        top_state AS (
            SELECT state AS top_state, SUM(paid_net_amount) AS top_state_revenue
            FROM gold_base GROUP BY state
            ORDER BY top_state_revenue DESC LIMIT 1
        ),
        quality AS (
            SELECT
                (SELECT COUNT(*) FROM {SILVER_TABLE}) AS silver_rows,
                (SELECT COUNT(*) FROM {QUARANTINE_TABLE}) AS quarantine_rows,
                (SELECT COUNT(*) FROM {BRONZE_TABLE}) AS bronze_rows
        )
        SELECT
            1 AS summary_id,
            t.period_start, t.period_end, t.active_sales_days,
            t.orders_total, t.orders_paid, t.orders_failed, t.orders_refunded,
            t.failed_rate_pct, t.refunded_rate_pct,
            t.unique_customers, t.unique_products, t.quantity_sold_paid,
            t.gross_revenue, t.discount_amount, t.net_revenue,
            t.estimated_cogs, t.estimated_profit, t.profit_margin_pct,
            t.average_order_value, t.effective_discount_pct,
            t.loss_making_paid_orders, t.loss_amount,
            r.repeat_customers,
            ROUND(r.repeat_customers * 100.0 / NULLIF(r.total_customers, 0), 2) AS repeat_customer_rate_pct,
            c.top_category, ROUND(c.top_category_revenue, 2) AS top_category_revenue,
            s.top_state, ROUND(s.top_state_revenue, 2) AS top_state_revenue,
            q.bronze_rows, q.silver_rows, q.quarantine_rows,
            ROUND(q.quarantine_rows * 100.0 / NULLIF(q.bronze_rows, 0), 2) AS quarantine_rate_pct
        FROM totals t
        CROSS JOIN repeat_customers r
        CROSS JOIN top_category c
        CROSS JOIN top_state s
        CROSS JOIN quality q
        """,
        "SaleStream Gold executive summary: one-row KPI table for dashboard cards and Genie. Revenue includes PAID orders only.",
    ),

    # ------------------------------------------------------------------
    # Time KPIs.
    # ------------------------------------------------------------------
    (
        "kpi_daily_sales",
        ["transaction_date"],
        f"""
        SELECT transaction_date, is_weekend, {METRICS}
        FROM gold_base
        GROUP BY transaction_date, is_weekend
        """,
        "SaleStream Gold daily sales KPI by transaction date. Revenue includes PAID orders only.",
    ),
    (
        "kpi_daily_trend",
        ["transaction_date"],
        f"""
        WITH daily AS (
            SELECT transaction_date, {METRICS}
            FROM gold_base
            GROUP BY transaction_date
        )
        SELECT
            *,
            ROUND(SUM(net_revenue) OVER (
                ORDER BY transaction_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ), 2) AS rolling_7d_net_revenue,
            ROUND(AVG(net_revenue) OVER (
                ORDER BY transaction_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
            ), 2) AS rolling_7d_avg_daily_revenue,
            ROUND(SUM(net_revenue) OVER (
                ORDER BY transaction_date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
            ), 2) AS rolling_30d_net_revenue,
            ROUND(AVG(net_revenue) OVER (
                ORDER BY transaction_date ROWS BETWEEN 29 PRECEDING AND CURRENT ROW
            ), 2) AS rolling_30d_avg_daily_revenue,
            ROUND(SUM(net_revenue) OVER (
                ORDER BY transaction_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ), 2) AS cumulative_net_revenue,
            ROUND(SUM(estimated_profit) OVER (
                ORDER BY transaction_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
            ), 2) AS cumulative_estimated_profit
        FROM daily
        """,
        "SaleStream Gold daily trend with rolling 7-day, rolling 30-day, and cumulative revenue and profit.",
    ),
    (
        "kpi_monthly_sales",
        ["month_start"],
        f"""
        WITH monthly AS (
            SELECT month_start, year_month, order_year, order_month, {METRICS}
            FROM gold_base
            GROUP BY month_start, year_month, order_year, order_month
        )
        SELECT
            *,
            ROUND(LAG(net_revenue) OVER (ORDER BY month_start), 2) AS previous_month_net_revenue,
            ROUND(net_revenue - LAG(net_revenue) OVER (ORDER BY month_start), 2) AS mom_revenue_change,
            ROUND(
                (net_revenue - LAG(net_revenue) OVER (ORDER BY month_start)) * 100.0
                / NULLIF(LAG(net_revenue) OVER (ORDER BY month_start), 0), 2
            ) AS mom_revenue_growth_pct,
            ROUND(
                (orders_paid - LAG(orders_paid) OVER (ORDER BY month_start)) * 100.0
                / NULLIF(LAG(orders_paid) OVER (ORDER BY month_start), 0), 2
            ) AS mom_paid_orders_growth_pct,
            ROUND(SUM(net_revenue) OVER (
                ORDER BY month_start ROWS BETWEEN 2 PRECEDING AND CURRENT ROW
            ) / 3.0, 2) AS rolling_3m_avg_net_revenue
        FROM monthly
        """,
        "SaleStream Gold monthly sales KPI with month-over-month growth and rolling three-month average revenue.",
    ),
    (
        "kpi_quarterly_sales",
        ["quarter_start"],
        f"""
        WITH quarterly AS (
            SELECT quarter_start, order_year, order_quarter, {METRICS}
            FROM gold_base
            GROUP BY quarter_start, order_year, order_quarter
        )
        SELECT
            *,
            ROUND(
                (net_revenue - LAG(net_revenue, 1) OVER (ORDER BY quarter_start)) * 100.0
                / NULLIF(LAG(net_revenue, 1) OVER (ORDER BY quarter_start), 0), 2
            ) AS qoq_revenue_growth_pct,
            ROUND(LAG(net_revenue, 4) OVER (ORDER BY quarter_start), 2) AS same_quarter_previous_year_revenue,
            ROUND(
                (net_revenue - LAG(net_revenue, 4) OVER (ORDER BY quarter_start)) * 100.0
                / NULLIF(LAG(net_revenue, 4) OVER (ORDER BY quarter_start), 0), 2
            ) AS yoy_revenue_growth_pct,
            ROUND(
                (estimated_profit - LAG(estimated_profit, 4) OVER (ORDER BY quarter_start)) * 100.0
                / NULLIF(ABS(LAG(estimated_profit, 4) OVER (ORDER BY quarter_start)), 0), 2
            ) AS yoy_profit_growth_pct
        FROM quarterly
        """,
        "SaleStream Gold quarterly sales KPI with quarter-over-quarter and year-over-year growth.",
    ),
    (
        "kpi_hourly_sales",
        ["event_hour"],
        f"""
        SELECT event_hour, {METRICS}
        FROM gold_base
        GROUP BY event_hour
        """,
        "SaleStream Gold hourly sales KPI. Event hour is synthetic and declared in Silver.",
    ),
    (
        "kpi_weekday_sales",
        ["weekday_number"],
        f"""
        SELECT weekday_number, weekday_name, is_weekend, {METRICS}
        FROM gold_base
        GROUP BY weekday_number, weekday_name, is_weekend
        """,
        "SaleStream Gold weekday and weekend sales KPI.",
    ),
    (
        "kpi_category_monthly_trend",
        ["month_start", "category"],
        f"""
        WITH monthly_category AS (
            SELECT month_start, year_month, category, {METRICS}
            FROM gold_base
            GROUP BY month_start, year_month, category
        )
        SELECT
            *,
            ROUND(
                (net_revenue - LAG(net_revenue) OVER (
                    PARTITION BY category ORDER BY month_start
                )) * 100.0 / NULLIF(LAG(net_revenue) OVER (
                    PARTITION BY category ORDER BY month_start
                ), 0), 2
            ) AS category_mom_revenue_growth_pct,
            ROUND(net_revenue * 100.0 / NULLIF(SUM(net_revenue) OVER (
                PARTITION BY month_start
            ), 0), 2) AS category_revenue_share_pct_in_month
        FROM monthly_category
        """,
        "SaleStream Gold category monthly trend with category growth and monthly revenue share.",
    ),

    # ------------------------------------------------------------------
    # Product and category KPIs.
    # ------------------------------------------------------------------
    (
        "kpi_category_sales",
        ["category"],
        f"""
        WITH category_agg AS (
            SELECT category, {METRICS}
            FROM gold_base
            GROUP BY category
        )
        SELECT
            *,
            RANK() OVER (ORDER BY net_revenue DESC) AS category_revenue_rank,
            RANK() OVER (ORDER BY estimated_profit DESC) AS category_profit_rank,
            ROUND(net_revenue * 100.0 / NULLIF(SUM(net_revenue) OVER (), 0), 2) AS revenue_share_pct,
            ROUND(estimated_profit * 100.0 / NULLIF(SUM(estimated_profit) OVER (), 0), 2) AS profit_share_pct
        FROM category_agg
        """,
        "SaleStream Gold category KPI with revenue rank, profit rank, and revenue and profit share.",
    ),
    (
        "kpi_product_sales",
        ["product_id"],
        f"""
        WITH product_agg AS (
            SELECT
                product_id,
                MAX(product_name) AS product_name,
                MAX(category) AS category,
                ROUND(AVG(price_per_unit), 2) AS avg_price_per_unit,
                ROUND(MIN(price_per_unit), 2) AS min_price_per_unit,
                ROUND(MAX(price_per_unit), 2) AS max_price_per_unit,
                {METRICS}
            FROM gold_base
            GROUP BY product_id
        )
        SELECT
            *,
            RANK() OVER (ORDER BY net_revenue DESC) AS product_revenue_rank,
            RANK() OVER (ORDER BY quantity_sold_paid DESC) AS product_quantity_rank,
            RANK() OVER (ORDER BY estimated_profit DESC) AS product_profit_rank,
            ROUND(net_revenue * 100.0 / NULLIF(SUM(net_revenue) OVER (), 0), 4) AS revenue_share_pct,
            ROUND(estimated_profit / NULLIF(quantity_sold_paid, 0), 2) AS profit_per_unit_sold
        FROM product_agg
        """,
        "SaleStream Gold product KPI with revenue, quantity, profit ranks, share, and profit per unit.",
    ),
    (
        "kpi_product_top_bottom_10",
        ["rank_type", "product_id"],
        f"""
        WITH product_agg AS (
            SELECT
                product_id,
                MAX(product_name) AS product_name,
                MAX(category) AS category,
                {METRICS}
            FROM gold_base
            GROUP BY product_id
        ),
        ranked AS (
            SELECT
                *,
                ROW_NUMBER() OVER (ORDER BY net_revenue DESC, product_id) AS top_rank,
                ROW_NUMBER() OVER (ORDER BY net_revenue ASC, product_id) AS bottom_rank
            FROM product_agg
        )
        SELECT 'TOP_10_BY_REVENUE' AS rank_type, top_rank AS rank_position, *
        FROM ranked WHERE top_rank <= 10
        UNION ALL
        SELECT 'BOTTOM_10_BY_REVENUE' AS rank_type, bottom_rank AS rank_position, *
        FROM ranked WHERE bottom_rank <= 10
        """,
        "SaleStream Gold top 10 and bottom 10 products by PAID net revenue.",
    ),
    (
        "kpi_category_location",
        ["category", "location"],
        f"""
        SELECT category, location, {METRICS}
        FROM gold_base
        GROUP BY category, location
        """,
        "SaleStream Gold category by location KPI for heatmap reporting.",
    ),
    (
        "kpi_state_category_sales",
        ["state", "category"],
        f"""
        SELECT state, category, {METRICS}
        FROM gold_base
        GROUP BY state, category
        """,
        "SaleStream Gold state by category sales KPI. State is synthetic and declared in Silver.",
    ),
    (
        "kpi_price_band_sales",
        ["price_band"],
        f"""
        SELECT price_band, {METRICS}
        FROM gold_base
        GROUP BY price_band
        """,
        "SaleStream Gold price-band KPI showing order, revenue, and profit concentration by unit price.",
    ),
    (
        "kpi_quantity_band_sales",
        ["quantity_band"],
        f"""
        SELECT quantity_band, {METRICS}
        FROM gold_base
        GROUP BY quantity_band
        """,
        "SaleStream Gold quantity and basket-size KPI.",
    ),

    # ------------------------------------------------------------------
    # Customer KPIs.
    # ------------------------------------------------------------------
    (
        "kpi_customer_sales",
        ["customer_id"],
        f"""
        WITH customer_agg AS (
            SELECT
                customer_id,
                MAX(state) AS state,
                MAX(city) AS city,
                MAX(customer_segment) AS customer_segment,
                MAX(acquisition_channel) AS acquisition_channel,
                MIN(transaction_date) AS first_order_date,
                MAX(transaction_date) AS last_order_date,
                (SELECT MAX(transaction_date) FROM gold_base) AS dataset_max_date,
                {METRICS}
            FROM gold_base
            GROUP BY customer_id
        )
        SELECT
            *,
            CASE WHEN orders_paid >= 2 THEN TRUE ELSE FALSE END AS is_repeat_customer,
            DATEDIFF(dataset_max_date, last_order_date) AS days_since_last_order,
            GREATEST(DATEDIFF(last_order_date, first_order_date), 1) AS customer_tenure_days,
            ROUND(net_revenue / NULLIF(GREATEST(DATEDIFF(last_order_date, first_order_date), 1) / 30.44, 0), 2)
                AS avg_monthly_revenue,
            ROUND(
                net_revenue / NULLIF(GREATEST(DATEDIFF(last_order_date, first_order_date), 1) / 30.44, 0) * 12,
                2
            ) AS estimated_12m_customer_value,
            CASE
                WHEN DATEDIFF(dataset_max_date, last_order_date) > 365 THEN 'HIGH_CHURN_RISK'
                WHEN DATEDIFF(dataset_max_date, last_order_date) > 180 THEN 'MEDIUM_CHURN_RISK'
                WHEN DATEDIFF(dataset_max_date, last_order_date) > 90 THEN 'WATCH'
                ELSE 'ACTIVE'
            END AS churn_risk_label,
            RANK() OVER (ORDER BY net_revenue DESC) AS customer_revenue_rank
        FROM customer_agg
        """,
        "SaleStream Gold customer KPI with repeat flag, tenure, estimated 12-month value, churn risk, and revenue rank.",
    ),
    (
        "kpi_customer_segment_sales",
        ["customer_segment"],
        f"""
        WITH segment_base AS (
            SELECT customer_segment, customer_id, SUM(is_paid) AS customer_paid_orders
            FROM gold_base
            GROUP BY customer_segment, customer_id
        ),
        segment_repeat AS (
            SELECT
                customer_segment,
                COUNT(*) AS segment_customers,
                SUM(CASE WHEN customer_paid_orders >= 2 THEN 1 ELSE 0 END) AS repeat_customers
            FROM segment_base
            GROUP BY customer_segment
        ),
        segment_agg AS (
            SELECT customer_segment, {METRICS}
            FROM gold_base
            GROUP BY customer_segment
        )
        SELECT
            a.*,
            r.repeat_customers,
            ROUND(r.repeat_customers * 100.0 / NULLIF(r.segment_customers, 0), 2) AS repeat_customer_rate_pct,
            ROUND(a.net_revenue * 100.0 / NULLIF(SUM(a.net_revenue) OVER (), 0), 2) AS revenue_share_pct
        FROM segment_agg a
        JOIN segment_repeat r ON a.customer_segment <=> r.customer_segment
        """,
        "SaleStream Gold customer segment KPI with repeat-customer rate and revenue share. Segment is synthetic and declared in Silver.",
    ),
    (
        "kpi_acquisition_channel_sales",
        ["acquisition_channel"],
        f"""
        SELECT acquisition_channel, {METRICS}
        FROM gold_base
        GROUP BY acquisition_channel
        """,
        "SaleStream Gold acquisition-channel KPI. Channel is synthetic and declared in Silver.",
    ),
    (
        "kpi_customer_rfm",
        ["customer_id"],
        f"""
        WITH customer_agg AS (
            SELECT
                customer_id,
                MAX(customer_segment) AS customer_segment,
                MAX(state) AS state,
                MAX(transaction_date) AS last_order_date,
                (SELECT MAX(transaction_date) FROM gold_base) AS dataset_max_date,
                SUM(is_paid) AS frequency_paid_orders,
                ROUND(SUM(paid_net_amount), 2) AS monetary_net_revenue,
                ROUND(SUM(paid_profit), 2) AS monetary_estimated_profit
            FROM gold_base
            GROUP BY customer_id
        ),
        scored AS (
            SELECT
                *,
                DATEDIFF(dataset_max_date, last_order_date) AS recency_days,
                NTILE(5) OVER (ORDER BY DATEDIFF(dataset_max_date, last_order_date) DESC) AS recency_score,
                NTILE(5) OVER (ORDER BY frequency_paid_orders ASC) AS frequency_score,
                NTILE(5) OVER (ORDER BY monetary_net_revenue ASC) AS monetary_score
            FROM customer_agg
        )
        SELECT
            customer_id, customer_segment, state, last_order_date,
            recency_days, frequency_paid_orders, monetary_net_revenue,
            monetary_estimated_profit, recency_score, frequency_score,
            monetary_score,
            recency_score + frequency_score + monetary_score AS rfm_total_score,
            CASE
                WHEN recency_score >= 4 AND frequency_score >= 4 AND monetary_score >= 4 THEN 'CHAMPIONS'
                WHEN recency_score >= 4 AND frequency_score >= 3 THEN 'LOYAL_CUSTOMERS'
                WHEN recency_score <= 2 AND monetary_score >= 4 THEN 'AT_RISK_HIGH_VALUE'
                WHEN recency_score <= 2 THEN 'HIBERNATING'
                ELSE 'REGULAR'
            END AS rfm_segment
        FROM scored
        """,
        "SaleStream Gold customer RFM KPI with recency, frequency, monetary scores, and RFM segment.",
    ),

    # ------------------------------------------------------------------
    # Region and operations KPIs.
    # ------------------------------------------------------------------
    (
        "kpi_region_sales",
        ["state"],
        f"""
        WITH region_agg AS (
            SELECT state, {METRICS}
            FROM gold_base
            GROUP BY state
        )
        SELECT
            *,
            RANK() OVER (ORDER BY net_revenue DESC) AS state_revenue_rank,
            ROUND(net_revenue * 100.0 / NULLIF(SUM(net_revenue) OVER (), 0), 2) AS revenue_share_pct
        FROM region_agg
        """,
        "SaleStream Gold state/region KPI with revenue rank and share. State is synthetic and declared in Silver.",
    ),
    (
        "kpi_city_sales",
        ["state", "city"],
        f"""
        SELECT state, city, {METRICS}
        FROM gold_base
        GROUP BY state, city
        """,
        "SaleStream Gold city sales KPI. City and state are synthetic and declared in Silver.",
    ),
    (
        "kpi_location_type_sales",
        ["location"],
        f"""
        WITH location_agg AS (
            SELECT location, {METRICS}
            FROM gold_base
            GROUP BY location
        )
        SELECT
            *,
            ROUND(net_revenue * 100.0 / NULLIF(SUM(net_revenue) OVER (), 0), 2) AS revenue_share_pct,
            ROUND(orders_paid * 100.0 / NULLIF(SUM(orders_paid) OVER (), 0), 2) AS paid_orders_share_pct
        FROM location_agg
        """,
        "SaleStream Gold Online versus In-store location KPI with revenue and paid-order share.",
    ),
    (
        "kpi_payment_sales",
        ["payment_method"],
        f"""
        SELECT payment_method, {METRICS}
        FROM gold_base
        GROUP BY payment_method
        """,
        "SaleStream Gold payment-method KPI with PAID, FAILED, and REFUNDED rates. Payment status is synthetic and declared in Silver.",
    ),
    (
        "kpi_payment_gateway_sales",
        ["payment_gateway"],
        f"""
        SELECT payment_gateway, {METRICS}
        FROM gold_base
        GROUP BY payment_gateway
        """,
        "SaleStream Gold payment-gateway KPI. Gateway is synthetic and declared in Silver.",
    ),
    (
        "kpi_fulfillment_sales",
        ["fulfillment_mode"],
        f"""
        SELECT fulfillment_mode, {METRICS}
        FROM gold_base
        GROUP BY fulfillment_mode
        """,
        "SaleStream Gold fulfilment-mode KPI. Fulfilment mode is synthetic and declared in Silver.",
    ),
    (
        "kpi_failed_refunded_monthly",
        ["month_start"],
        """
        SELECT
            month_start,
            year_month,
            COUNT(*) AS orders_total,
            SUM(is_paid) AS orders_paid,
            SUM(is_failed) AS orders_failed,
            SUM(is_refunded) AS orders_refunded,
            ROUND(SUM(is_failed) * 100.0 / NULLIF(COUNT(*), 0), 2) AS failed_rate_pct,
            ROUND(SUM(is_refunded) * 100.0 / NULLIF(COUNT(*), 0), 2) AS refunded_rate_pct,
            ROUND(SUM(CASE WHEN is_failed = 1 THEN net_amount ELSE 0 END), 2) AS failed_order_value,
            ROUND(SUM(CASE WHEN is_refunded = 1 THEN net_amount ELSE 0 END), 2) AS refunded_order_value,
            ROUND(SUM(paid_net_amount), 2) AS paid_net_revenue
        FROM gold_base
        GROUP BY month_start, year_month
        """,
        "SaleStream Gold monthly failed and refunded order trend. Failed and refunded values are excluded from revenue.",
    ),

    # ------------------------------------------------------------------
    # Discount and margin KPIs.
    # ------------------------------------------------------------------
    (
        "kpi_discount_impact",
        ["discount_status"],
        f"""
        SELECT
            discount_status,
            ROUND(AVG(discount_rate) * 100, 2) AS avg_discount_rate_pct,
            {METRICS}
        FROM gold_base
        GROUP BY discount_status
        """,
        "SaleStream Gold discount-impact KPI. APPLIED, NOT_APPLIED, and UNKNOWN remain separate; UNKNOWN is never guessed.",
    ),
    (
        "kpi_discount_rate_band_sales",
        ["discount_rate_band"],
        f"""
        SELECT discount_rate_band, {METRICS}
        FROM gold_base
        GROUP BY discount_rate_band
        """,
        "SaleStream Gold discount-rate-band KPI. Discount rate is synthetic for APPLIED orders and declared in Silver.",
    ),
    (
        "kpi_margin_band_sales",
        ["margin_band"],
        f"""
        SELECT margin_band, {METRICS}
        FROM gold_base
        GROUP BY margin_band
        """,
        "SaleStream Gold profit-margin-band KPI based on synthetic product cost.",
    ),
    (
        "kpi_loss_making_by_category",
        ["category"],
        """
        SELECT
            category,
            COUNT(*) AS paid_orders,
            SUM(CASE WHEN estimated_profit < 0 THEN 1 ELSE 0 END) AS loss_making_paid_orders,
            ROUND(SUM(CASE WHEN estimated_profit < 0 THEN 1 ELSE 0 END) * 100.0
                / NULLIF(COUNT(*), 0), 2) AS loss_making_rate_pct,
            ROUND(SUM(CASE WHEN estimated_profit < 0 THEN estimated_profit ELSE 0 END), 2) AS total_loss_amount,
            ROUND(SUM(paid_net_amount), 2) AS net_revenue,
            ROUND(SUM(paid_profit), 2) AS estimated_profit
        FROM gold_base
        WHERE is_paid = 1
        GROUP BY category
        """,
        "SaleStream Gold loss-making paid orders by category, based on synthetic product cost.",
    ),

    # ------------------------------------------------------------------
    # Data quality, quarantine, imputation, and governance KPIs.
    # ------------------------------------------------------------------
    (
        "kpi_data_quality",
        ["metric_name"],
        f"""
        WITH counts AS (
            SELECT
                (SELECT COUNT(*) FROM {BRONZE_TABLE}) AS bronze_rows,
                (SELECT COUNT(*) FROM {SILVER_TABLE}) AS silver_rows,
                (SELECT COUNT(*) FROM {QUARANTINE_TABLE}) AS quarantine_rows
        )
        SELECT 'bronze_rows' AS metric_name, CAST(bronze_rows AS DOUBLE) AS metric_value,
               CAST(bronze_rows AS DOUBLE) AS denominator, 100.0 AS metric_rate_pct,
               'Rows loaded into Bronze.' AS metric_definition FROM counts
        UNION ALL
        SELECT 'silver_clean_rows', CAST(silver_rows AS DOUBLE), CAST(bronze_rows AS DOUBLE),
               ROUND(silver_rows * 100.0 / NULLIF(bronze_rows, 0), 2),
               'Clean enriched rows accepted into Silver.' FROM counts
        UNION ALL
        SELECT 'quarantine_rows', CAST(quarantine_rows AS DOUBLE), CAST(bronze_rows AS DOUBLE),
               ROUND(quarantine_rows * 100.0 / NULLIF(bronze_rows, 0), 2),
               'Rows rejected into quarantine with reason codes.' FROM counts
        UNION ALL
        SELECT 'reconciliation_clean_plus_quarantine',
               CAST(silver_rows + quarantine_rows AS DOUBLE), CAST(bronze_rows AS DOUBLE),
               ROUND((silver_rows + quarantine_rows) * 100.0 / NULLIF(bronze_rows, 0), 2),
               'Clean plus quarantine must equal Bronze.' FROM counts
        UNION ALL
        SELECT 'unknown_discount_rows',
               CAST(SUM(CASE WHEN discount_status = 'UNKNOWN' THEN 1 ELSE 0 END) AS DOUBLE),
               CAST(COUNT(*) AS DOUBLE),
               ROUND(SUM(CASE WHEN discount_status = 'UNKNOWN' THEN 1 ELSE 0 END) * 100.0
                   / NULLIF(COUNT(*), 0), 2),
               'Silver rows where raw discount was blank and remained UNKNOWN.'
        FROM gold_base
        UNION ALL
        SELECT 'imputed_price_rows',
               CAST(SUM(CASE WHEN is_imputed_price THEN 1 ELSE 0 END) AS DOUBLE),
               CAST(COUNT(*) AS DOUBLE),
               ROUND(SUM(CASE WHEN is_imputed_price THEN 1 ELSE 0 END) * 100.0
                   / NULLIF(COUNT(*), 0), 2),
               'Silver rows where price was repaired from dimension data and flagged.'
        FROM gold_base
        UNION ALL
        SELECT 'imputed_total_rows',
               CAST(SUM(CASE WHEN is_imputed_total THEN 1 ELSE 0 END) AS DOUBLE),
               CAST(COUNT(*) AS DOUBLE),
               ROUND(SUM(CASE WHEN is_imputed_total THEN 1 ELSE 0 END) * 100.0
                   / NULLIF(COUNT(*), 0), 2),
               'Silver rows where total was repaired and flagged.'
        FROM gold_base
        """,
        "SaleStream Gold data-quality KPI with Bronze, Silver, quarantine, unknown-discount, and imputation metrics.",
    ),
    (
        "kpi_quarantine_reason",
        ["quarantine_reason_code"],
        f"""
        WITH exploded AS (
            SELECT EXPLODE(SPLIT(quarantine_reason, ';')) AS quarantine_reason_code
            FROM {QUARANTINE_TABLE}
        )
        SELECT
            TRIM(quarantine_reason_code) AS quarantine_reason_code,
            COUNT(*) AS quarantined_rows,
            ROUND(COUNT(*) * 100.0 / NULLIF((SELECT COUNT(*) FROM {QUARANTINE_TABLE}), 0), 2)
                AS pct_of_quarantine_rows
        FROM exploded
        GROUP BY TRIM(quarantine_reason_code)
        """,
        "SaleStream Gold quarantine reason KPI. One row can contribute to more than one reason code.",
    ),
    (
        "kpi_quarantine_monthly_trend",
        ["month_start", "quarantine_reason_code"],
        f"""
        WITH exploded AS (
            SELECT
                DATE_TRUNC('month', transaction_date) AS month_start,
                TRIM(EXPLODE(SPLIT(quarantine_reason, ';'))) AS quarantine_reason_code
            FROM {QUARANTINE_TABLE}
            WHERE transaction_date IS NOT NULL
        )
        SELECT month_start, quarantine_reason_code, COUNT(*) AS quarantined_rows
        FROM exploded
        GROUP BY month_start, quarantine_reason_code
        """,
        "SaleStream Gold monthly quarantine trend by reason code where transaction date is available.",
    ),
    (
        "kpi_imputed_row_impact",
        ["is_imputed_price", "is_imputed_total"],
        f"""
        SELECT is_imputed_price, is_imputed_total, {METRICS}
        FROM gold_base
        GROUP BY is_imputed_price, is_imputed_total
        """,
        "SaleStream Gold imputed-row impact KPI showing revenue and profit contribution from flagged repaired rows.",
    ),
    (
        "kpi_pipeline_health",
        ["layer", "table_name"],
        f"""
        SELECT 'bronze' AS layer, 'raw_sales' AS table_name,
               COUNT(*) AS row_count, 'INPUT' AS health_status FROM {BRONZE_TABLE}
        UNION ALL
        SELECT 'silver', 'sales_enriched', COUNT(*), 'CLEAN_INPUT' FROM {SILVER_TABLE}
        UNION ALL
        SELECT 'silver', 'quarantine_sales', COUNT(*), 'QUARANTINE_INPUT' FROM {QUARANTINE_TABLE}
        UNION ALL
        SELECT 'silver', 'dim_customer', COUNT(*), 'REFERENCE_INPUT' FROM {DIM_CUSTOMER_TABLE}
        UNION ALL
        SELECT 'silver', 'dim_product', COUNT(*), 'REFERENCE_INPUT' FROM {DIM_PRODUCT_TABLE}
        """,
        "SaleStream Gold pipeline-health KPI with input layer row counts at Gold build time.",
    ),
]

print(f"KPI definitions ready: {len(KPI_DEFINITIONS)} tables")
for table_name, merge_keys, _query, _description in KPI_DEFINITIONS:
    print(f"- {table_name} | grain: {', '.join(merge_keys)}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 7 — Synthetic-column declaration table
# MAGIC
# MAGIC This table is governance evidence for the mentor, dashboard users, and
# MAGIC Genie. It separates source columns from synthetic and derived columns.
# MAGIC Synthetic data is allowed for this project, but it must never be hidden.

# COMMAND ----------

declaration_rows = [
    ("txn_id", "SOURCE", "Raw transaction identifier."),
    ("customer_id", "SOURCE", "Raw customer identifier."),
    ("category", "SOURCE", "Raw product category."),
    ("product_id", "SOURCE", "Raw item value used as product key."),
    ("price_per_unit", "SOURCE_WITH_FLAGGED_REPAIR", "Raw price; repaired rows are flagged by is_imputed_price."),
    ("quantity", "SOURCE", "Raw quantity after typing."),
    ("total_spent", "SOURCE_WITH_FLAGGED_REPAIR", "Raw total; repaired rows are flagged by is_imputed_total."),
    ("payment_method", "SOURCE", "Raw payment method."),
    ("location", "SOURCE", "Raw Online or In-store location."),
    ("transaction_date", "SOURCE", "Raw transaction date after typing."),
    ("discount_status", "DERIVED_FROM_SOURCE", "APPLIED, NOT_APPLIED, or UNKNOWN from raw discount value."),
    ("product_name", "SYNTHETIC", "Readable product name from dim_product."),
    ("discount_rate", "SYNTHETIC", "Deterministic 5-20% rate for APPLIED orders only; zero otherwise."),
    ("payment_status", "SYNTHETIC", "Deterministic PAID, FAILED, or REFUNDED outcome."),
    ("payment_gateway", "SYNTHETIC", "Gateway mapped from payment method."),
    ("fulfillment_mode", "SYNTHETIC", "Deterministic fulfilment mode from location and transaction hash."),
    ("event_time", "SYNTHETIC", "Transaction date plus deterministic time of day."),
    ("state", "SYNTHETIC", "Customer state from dim_customer."),
    ("city", "SYNTHETIC", "Customer city from dim_customer."),
    ("customer_segment", "SYNTHETIC", "Customer segment from dim_customer."),
    ("acquisition_channel", "SYNTHETIC", "Acquisition channel from dim_customer."),
    ("unit_cost", "SYNTHETIC", "Per-unit product cost from dim_product."),
    ("target_margin_pct", "SYNTHETIC", "Target margin from dim_product."),
    ("gross_amount", "DERIVED", "Price per unit multiplied by quantity."),
    ("discount_amount", "DERIVED_WITH_SYNTHETIC_RATE", "Gross amount multiplied by synthetic discount rate."),
    ("net_amount", "DERIVED_WITH_SYNTHETIC_RATE", "Gross amount minus discount amount."),
    ("estimated_cogs", "DERIVED_WITH_SYNTHETIC_COST", "Synthetic unit cost multiplied by quantity."),
    ("estimated_profit", "DERIVED_WITH_SYNTHETIC_INPUTS", "Net amount minus estimated COGS."),
    ("profit_margin_pct", "DERIVED_WITH_SYNTHETIC_INPUTS", "Estimated profit divided by net amount."),
]

declaration_df = spark.createDataFrame(
    declaration_rows,
    ["column_name", "column_origin", "definition"],
).withColumn("_gold_run_id", F.lit(RUN_ID)).withColumn(
    "_gold_processed_at", F.current_timestamp()
)

declaration_target = gold_table("kpi_synthetic_column_declaration")
if not spark.catalog.tableExists(declaration_target):
    declaration_df.write.format("delta").mode("overwrite").saveAsTable(declaration_target)
    declaration_action = "created"
else:
    declaration_df.createOrReplaceTempView("gold_src_declaration")
    spark.sql(f"""
        MERGE INTO {declaration_target} AS t
        USING gold_src_declaration AS s
        ON t.column_name = s.column_name
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    declaration_action = "merged"

spark.sql(f"""
    COMMENT ON TABLE {declaration_target} IS
    'SaleStream Gold synthetic-column declaration: source, synthetic, and derived column origins for mentor, dashboard, and Genie transparency.'
""")
print(
    f"kpi_synthetic_column_declaration {declaration_action}: "
    f"{spark.table(declaration_target).count():,} rows"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 8 — Build all Gold KPI tables
# MAGIC
# MAGIC Tables are written one by one. If a KPI query fails, the notebook stops
# MAGIC before the success audit record is written. Do not push partial Gold
# MAGIC code to GitHub as a successful layer.

# COMMAND ----------

# Fix nested generator: TRIM(EXPLODE(...)) is not supported by Spark.
# Patch the affected KPI query in memory before building.
KPI_DEFINITIONS = [
    (
        table_name,
        merge_keys,
        query.replace(
            "TRIM(EXPLODE(SPLIT(quarantine_reason, ';'))) AS quarantine_reason_code",
            "EXPLODE(SPLIT(quarantine_reason, ';')) AS quarantine_reason_code",
        ).replace(
            "SELECT month_start, quarantine_reason_code, COUNT(*) AS quarantined_rows",
            "SELECT month_start, TRIM(quarantine_reason_code) AS quarantine_reason_code, COUNT(*) AS quarantined_rows",
        ).replace(
            "GROUP BY month_start, quarantine_reason_code",
            "GROUP BY month_start, TRIM(quarantine_reason_code)",
        ),
        description,
    )
    for table_name, merge_keys, query, description in KPI_DEFINITIONS
]

write_results = []
gold_error = None

try:
    for table_name, merge_keys, query, description in KPI_DEFINITIONS:
        write_results.append(write_kpi(table_name, merge_keys, query, description))
    print(f"Gold KPI build complete: {len(write_results)} KPI tables plus declaration table.")
except Exception as exc:
    gold_error = exc
    print(f"Gold KPI build FAILED: {type(exc).__name__}: {exc}")
    raise

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 9 — Reconciliation and data-quality checks
# MAGIC
# MAGIC Gold is accepted only when independent KPI grains reconcile to Silver.
# MAGIC Daily, monthly, category, and executive-summary revenue must all match
# MAGIC Silver PAID net revenue within the declared rounding tolerance.

# COMMAND ----------

silver_paid_revenue = float(base_summary["paid_net_revenue"] or 0)

reconciliation_checks = {}
for table_name in [
    "kpi_daily_sales",
    "kpi_monthly_sales",
    "kpi_category_sales",
    "kpi_executive_summary",
]:
    value = spark.sql(
        f"SELECT ROUND(SUM(net_revenue), 2) AS revenue FROM {gold_table(table_name)}"
    ).collect()[0]["revenue"]
    reconciliation_checks[table_name] = float(value or 0)

print(f"Silver PAID net revenue : {silver_paid_revenue:,.2f}")
for table_name, revenue in reconciliation_checks.items():
    difference = abs(silver_paid_revenue - revenue)
    status = "PASS" if difference <= RECONCILIATION_TOLERANCE else "FAIL"
    print(f"{table_name:<28} revenue={revenue:>14,.2f} difference={difference:>8,.2f} {status}")

failed_checks = {
    name: revenue
    for name, revenue in reconciliation_checks.items()
    if abs(silver_paid_revenue - revenue) > RECONCILIATION_TOLERANCE
}
if failed_checks:
    raise RuntimeError(
        "Gold reconciliation failed for: " + ", ".join(failed_checks.keys())
    )

clean_plus_quarantine = input_counts[SILVER_TABLE] + input_counts[QUARANTINE_TABLE]
print(
    f"Clean + quarantine      : {clean_plus_quarantine:,} "
    f"(Bronze: {input_counts[BRONZE_TABLE]:,})"
)
if clean_plus_quarantine != input_counts[BRONZE_TABLE]:
    raise RuntimeError("Silver clean plus quarantine does not equal Bronze rows.")

print("Reconciliation: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 10 — Audit record
# MAGIC
# MAGIC One audit row is written for this Gold run. Keep the run ID with the
# MAGIC screenshot or demo notes so the output can be traced later.

# COMMAND ----------

from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    LongType, DoubleType,
)

finished_at = datetime.now(timezone.utc)
gold_daily_revenue = reconciliation_checks.get("kpi_daily_sales", 0.0)
reconciliation_difference = abs(silver_paid_revenue - gold_daily_revenue)

audit_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("layer", StringType(), False),
    StructField("status", StringType(), False),
    StructField("started_at", TimestampType(), False),
    StructField("finished_at", TimestampType(), False),
    StructField("bronze_rows", LongType(), False),
    StructField("silver_rows", LongType(), False),
    StructField("quarantine_rows", LongType(), False),
    StructField("kpi_tables_written", LongType(), False),
    StructField("silver_paid_net_revenue", DoubleType(), False),
    StructField("gold_daily_net_revenue", DoubleType(), False),
    StructField("reconciliation_difference", DoubleType(), False),
    StructField("error_message", StringType(), True),
])

audit_df = spark.createDataFrame(
    [(
        RUN_ID,
        PIPELINE_NAME,
        "gold",
        "SUCCESS",
        STARTED_AT.replace(tzinfo=None),
        finished_at.replace(tzinfo=None),
        int(input_counts[BRONZE_TABLE]),
        int(input_counts[SILVER_TABLE]),
        int(input_counts[QUARANTINE_TABLE]),
        int(len(write_results) + 1),
        float(silver_paid_revenue),
        float(gold_daily_revenue),
        float(reconciliation_difference),
        None,
    )],
    audit_schema,
)
audit_df.write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)

print(f"Audit record written: {AUDIT_TABLE}")
print(f"Run ID              : {RUN_ID}")
print("Status              : SUCCESS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 11 — Verification output for review and demo
# MAGIC
# MAGIC Review these outputs before GitHub push:
# MAGIC - Executive summary has exactly one row.
# MAGIC - Daily and monthly revenue reconcile to Silver.
# MAGIC - Category rank and share look reasonable.
# MAGIC - RFM and customer tables contain the expected customer count.
# MAGIC - Data-quality table shows clean plus quarantine equal to Bronze.
# MAGIC - Declaration table clearly separates source and synthetic columns.

# COMMAND ----------

print("Gold tables written:")
for result in write_results:
    print(
        f"- {result['table_name']:<38} "
        f"action={result['action']:<8} final_rows={result['final_rows']:,}"
    )
print(f"- {'kpi_synthetic_column_declaration':<38} final_rows={len(declaration_rows):,}")

print("\nExecutive summary:")
display(spark.table(gold_table("kpi_executive_summary")))

print("\nMonthly sales with growth:")
display(spark.sql(f"""
    SELECT month_start, orders_paid, net_revenue, estimated_profit,
           mom_revenue_growth_pct, failed_rate_pct, refunded_rate_pct
    FROM {gold_table('kpi_monthly_sales')}
    ORDER BY month_start
"""))

print("\nCategory rank and share:")
display(spark.sql(f"""
    SELECT category, category_revenue_rank, orders_paid, net_revenue,
           revenue_share_pct, estimated_profit, profit_margin_pct
    FROM {gold_table('kpi_category_sales')}
    ORDER BY category_revenue_rank
"""))

print("\nData-quality metrics:")
display(spark.table(gold_table("kpi_data_quality")))

print("\nLatest Gold audit record:")
display(spark.sql(f"""
    SELECT *
    FROM {AUDIT_TABLE}
    WHERE run_id = '{RUN_ID}'
"""))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 12 — Completion checklist and common errors
# MAGIC
# MAGIC ### Completion checklist
# MAGIC - [ ] Notebook is stored at `src/salestream/gold/03_gold_kpis.py`.
# MAGIC - [ ] All cells completed on Serverless compute.
# MAGIC - [ ] Reconciliation cell printed `Reconciliation: PASS`.
# MAGIC - [ ] Executive summary contains one row.
# MAGIC - [ ] Gold tables are visible in Catalog Explorer under
# MAGIC       `salestream → salestream_gold`.
# MAGIC - [ ] Audit status is `SUCCESS`.
# MAGIC - [ ] Re-running the notebook creates no duplicate KPI grain rows.
# MAGIC - [ ] GitHub commit uses:
# MAGIC       `feat(gold): expanded KPI aggregation tables`
# MAGIC
# MAGIC ### Common errors
# MAGIC | Error | Likely cause | Correct action |
# MAGIC |---|---|---|
# MAGIC | Required input table not found | Bronze or Silver has not completed | Run Bronze, then Silver, then Gold |
# MAGIC | Silver schema contract failed | Silver column name changed | Compare Silver DDL with Cell 2 required columns |
# MAGIC | KPI grain check failed | KPI query returns duplicate grain rows | Fix the grouping or window logic for that KPI |
# MAGIC | Reconciliation failed | Revenue rule differs between Silver and Gold | Check PAID-only filters and rounding tolerance |
# MAGIC | Table already exists with different schema | KPI definition changed after first creation | Review the schema change deliberately; do not delete production tables without approval |
# MAGIC | Permission denied on Gold schema | User lacks create or modify access | Request access to `salestream.salestream_gold` |
# MAGIC | Serverless quota exhausted | Free Edition daily compute limit reached | Wait for quota reset; existing tables remain safe |
# MAGIC
# MAGIC ### Next layer after Gold
# MAGIC The next step is the streaming replay design. Gold is already merge-safe,
# MAGIC so replay batches can refresh KPI grains without duplicating results.
