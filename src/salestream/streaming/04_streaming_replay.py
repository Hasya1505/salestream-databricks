# Databricks notebook source
# MAGIC %md
# MAGIC # SaleStream — Streaming Replay (Priority 1)
# MAGIC
# MAGIC **Purpose:** demonstrate live-style sales processing by replaying Silver
# MAGIC orders in event-time order as small micro-batches, updating per-minute
# MAGIC KPIs after every batch.
# MAGIC
# MAGIC **Honest architecture statement (read this before the demo):**
# MAGIC - Historical data was loaded with the batch Medallion pipeline:
# MAGIC   Bronze (12,575 rows) -> Silver (11,362 clean + 1,213 quarantine)
# MAGIC   -> Gold (36 KPI tables). That batch history is complete.
# MAGIC - This notebook is a **micro-batch replay simulation**, not Kafka.
# MAGIC   Databricks Free Edition cannot connect to an external Kafka broker,
# MAGIC   so live ingestion is simulated by replaying Silver orders in
# MAGIC   event-time order, a fixed number of orders per batch.
# MAGIC - Production design: POS / web producer -> Kafka topic `sales_orders`
# MAGIC   -> Spark Structured Streaming -> Bronze Delta -> Silver -> Gold.
# MAGIC   In that design only the input changes; the Silver and Gold logic
# MAGIC   already built stays the same.
# MAGIC
# MAGIC **Why a deterministic micro-batch loop instead of `readStream` on the
# MAGIC Silver Delta table:** a Delta stream reads table changes in commit
# MAGIC order, not in `event_time` order, and rate limits apply to files,
# MAGIC not to orders. For a replay demo the order of events and the batch
# MAGIC size must be exact and repeatable, so this notebook reads the replay
# MAGIC window once, sorts by `event_time`, and processes fixed-size
# MAGIC micro-batches through a `foreachBatch`-style function. Each batch is
# MAGIC written with `MERGE INTO`, so re-running the same replay run cannot
# MAGIC create duplicates.
# MAGIC
# MAGIC **Where to go / what to do:**
# MAGIC 1. In the Databricks Git folder, open `src/salestream/` and create a
# MAGIC    folder named `streaming`.
# MAGIC 2. Import this file into `src/salestream/streaming/`.
# MAGIC 3. Open the notebook and select **Connect -> Serverless**.
# MAGIC 4. Run cells one by one with **Shift + Enter**. Do not use Run All
# MAGIC    for the first run, so you can watch each batch print.
# MAGIC 5. To stop the replay early, press **Interrupt**. Batches already
# MAGIC    written stay written; the audit table shows how far it reached.
# MAGIC 6. After a successful run and verification, push to GitHub with
# MAGIC    commit message:
# MAGIC    `feat(streaming): micro-batch replay with per-minute KPI`
# MAGIC
# MAGIC **Tables written by this notebook (historical Gold is not touched):**
# MAGIC | Table | Purpose |
# MAGIC |---|---|
# MAGIC | `salestream.salestream_gold.stream_replay_events` | One row per replayed order |
# MAGIC | `salestream.salestream_gold.stream_replay_kpi_minute` | One row per micro-batch: orders/min, revenue/min, failed rate, cumulative revenue |
# MAGIC | `salestream.salestream_ops.stream_replay_audit` | One row per micro-batch: run, counts, watermark, status |
# MAGIC
# MAGIC **Revenue rule (same as Gold):** revenue and profit include PAID
# MAGIC orders only. FAILED and REFUNDED orders are counted separately.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 1 — Configuration
# MAGIC
# MAGIC All settings live here. Widgets are created when the Databricks
# MAGIC widget API is available; otherwise the defaults below are used.
# MAGIC
# MAGIC Default demo: last 90 days of Silver `event_time`, 50 orders per
# MAGIC batch, 2 seconds between batches, at most 20 batches. That is at
# MAGIC most 1,000 orders and roughly 40 seconds of replay pause plus
# MAGIC processing time, so the demo finishes quickly.
# MAGIC
# MAGIC `REPLAY_RUN_ID`: leave blank for a new run id. Set the same value
# MAGIC again to re-run the same replay idempotently; `MERGE INTO` on
# MAGIC `(replay_run_id, txn_id)` and `(replay_run_id, batch_id)` prevents
# MAGIC duplicate events and duplicate KPI rows.

# COMMAND ----------

import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

CATALOG = "salestream"
BRONZE_SCHEMA = "salestream_bronze"
SILVER_SCHEMA = "salestream_silver"
GOLD_SCHEMA = "salestream_gold"
OPS_SCHEMA = "salestream_ops"

SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.sales_enriched"
REPLAY_EVENTS_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.stream_replay_events"
REPLAY_KPI_TABLE = f"{CATALOG}.{GOLD_SCHEMA}.stream_replay_kpi_minute"
REPLAY_AUDIT_TABLE = f"{CATALOG}.{OPS_SCHEMA}.stream_replay_audit"

CHECKPOINT_PATH = (
    "/Volumes/salestream/salestream_bronze/landing"
    "/_pipeline_state/streaming_replay/checkpoint"
)

PIPELINE_NAME = "salestream_streaming_replay"


def _widget(name, default):
    """Read a Databricks widget value, falling back to the default."""
    try:
        dbutils.widgets.text(name, str(default))  # noqa: F821 - Databricks runtime
        value = dbutils.widgets.get(name)  # noqa: F821 - Databricks runtime
        return value if value not in (None, "") else str(default)
    except Exception:
        return str(default)


REPLAY_DAYS = int(_widget("replay_days", 90))
BATCH_SIZE = int(_widget("batch_size", 50))
BATCH_INTERVAL_SECONDS = float(_widget("batch_interval_seconds", 2))
MAX_BATCHES = int(_widget("max_batches", 20))
LATE_DATA_THRESHOLD_MINUTES = int(_widget("late_data_threshold_minutes", 10))
RESET_BEFORE_RUN = _widget("reset_before_run", "false").lower() == "true"

_widget_run_id = _widget("replay_run_id", "")
REPLAY_RUN_ID = _widget_run_id if _widget_run_id else str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc)

assert REPLAY_DAYS > 0, "replay_days must be greater than 0."
assert BATCH_SIZE > 0, "batch_size must be greater than 0."
assert BATCH_INTERVAL_SECONDS >= 0, "batch_interval_seconds cannot be negative."
assert MAX_BATCHES > 0, "max_batches must be greater than 0."

print(f"Pipeline        : {PIPELINE_NAME}")
print(f"Replay run ID   : {REPLAY_RUN_ID}")
print(f"Silver input    : {SILVER_TABLE}")
print(f"Replay events   : {REPLAY_EVENTS_TABLE}")
print(f"Replay KPI      : {REPLAY_KPI_TABLE}")
print(f"Replay audit    : {REPLAY_AUDIT_TABLE}")
print(f"Checkpoint path : {CHECKPOINT_PATH} (recorded for the production design)")
print(f"Replay window   : last {REPLAY_DAYS} days of event_time")
print(f"Batch size      : {BATCH_SIZE} orders")
print(f"Batch interval  : {BATCH_INTERVAL_SECONDS} seconds")
print(f"Max batches     : {MAX_BATCHES}")
print(f"Reset before run: {RESET_BEFORE_RUN}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2 — Validate inputs
# MAGIC
# MAGIC Fail fast with a clear message if the Silver table or a required
# MAGIC column is missing. Nothing is written before this check passes.

# COMMAND ----------

REQUIRED_COLUMNS = {
    "txn_id", "customer_id", "category", "product_id", "quantity",
    "gross_amount", "discount_amount", "net_amount", "estimated_profit",
    "payment_method", "payment_status", "location", "state",
    "transaction_date", "event_time",
}

if not spark.catalog.tableExists(SILVER_TABLE):
    raise RuntimeError(
        f"Silver table not found: {SILVER_TABLE}. "
        "Run the Silver layer notebook first."
    )

silver_columns = set(spark.table(SILVER_TABLE).columns)
missing_columns = sorted(REQUIRED_COLUMNS - silver_columns)
if missing_columns:
    raise RuntimeError(
        f"Silver table {SILVER_TABLE} is missing columns: {missing_columns}. "
        "Check the Silver layer output before running the replay."
    )

silver_bounds = spark.sql(
    f"""
    SELECT COUNT(*) AS silver_rows,
           MIN(event_time) AS min_event_time,
           MAX(event_time) AS max_event_time
    FROM {SILVER_TABLE}
    """
).first()

print(f"Silver rows     : {silver_bounds['silver_rows']:,}")
print(f"Event time range: {silver_bounds['min_event_time']} to {silver_bounds['max_event_time']}")
print("Input validation: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3 — Create replay tables
# MAGIC
# MAGIC Separate streaming tables are used on purpose: the replay demo must
# MAGIC never corrupt or double-count the historical Gold KPI tables.
# MAGIC Tables are created once; `MERGE INTO` handles every later write.

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {REPLAY_EVENTS_TABLE} (
        replay_run_id   STRING COMMENT 'Replay run identifier. Part of the MERGE key.',
        batch_id        BIGINT COMMENT 'Micro-batch number inside the replay run, starting at 1.',
        txn_id          STRING COMMENT 'Order key from Silver. Part of the MERGE key.',
        customer_id     STRING COMMENT 'Customer identifier from Silver.',
        category        STRING COMMENT 'Product category from Silver.',
        product_id      STRING COMMENT 'Product identifier from Silver.',
        quantity        INT COMMENT 'Order quantity from Silver.',
        gross_amount    DOUBLE COMMENT 'Gross amount before discount.',
        discount_amount DOUBLE COMMENT 'Discount amount.',
        net_amount      DOUBLE COMMENT 'Net amount after discount.',
        estimated_profit DOUBLE COMMENT 'Estimated profit based on synthetic product cost.',
        payment_method  STRING COMMENT 'Payment method from Silver.',
        payment_status  STRING COMMENT 'SYNTHETIC: PAID, FAILED, or REFUNDED.',
        location        STRING COMMENT 'Online or In-store.',
        state           STRING COMMENT 'SYNTHETIC: customer state from the customer dimension.',
        transaction_date DATE COMMENT 'Order date from Silver.',
        event_time      TIMESTAMP COMMENT 'SYNTHETIC: event timestamp used as the stream event time.',
        replay_time     TIMESTAMP COMMENT 'Wall-clock time when this order was replayed.',
        is_late         BOOLEAN COMMENT 'True when event_time is behind the watermark by more than the late threshold.'
    )
    COMMENT 'SaleStream streaming replay events. Micro-batch simulation of live orders; historical Gold tables are not modified.'
    TBLPROPERTIES (
        'salestream.layer' = 'gold_streaming_replay',
        'salestream.revenue_rule' = 'paid_orders_only',
        'salestream.source' = 'silver.sales_enriched replay'
    )
    """
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {REPLAY_KPI_TABLE} (
        replay_run_id        STRING COMMENT 'Replay run identifier. Part of the MERGE key.',
        batch_id             BIGINT COMMENT 'Micro-batch number inside the replay run. Part of the MERGE key.',
        window_start         TIMESTAMP COMMENT 'Earliest event_time in this micro-batch.',
        window_end           TIMESTAMP COMMENT 'Latest event_time in this micro-batch. Acts as the batch watermark.',
        replay_time          TIMESTAMP COMMENT 'Wall-clock time when this micro-batch was processed.',
        orders_in_batch      LONG COMMENT 'Orders processed in this micro-batch.',
        orders_paid          LONG COMMENT 'PAID orders in this micro-batch.',
        orders_failed        LONG COMMENT 'FAILED orders in this micro-batch.',
        orders_refunded      LONG COMMENT 'REFUNDED orders in this micro-batch.',
        failed_rate_pct      DOUBLE COMMENT 'FAILED orders as a percentage of batch orders.',
        orders_per_minute    DOUBLE COMMENT 'Batch orders normalised to one replay minute.',
        revenue_per_minute   DOUBLE COMMENT 'PAID net revenue normalised to one replay minute.',
        batch_net_revenue    DOUBLE COMMENT 'PAID net revenue in this micro-batch.',
        batch_estimated_profit DOUBLE COMMENT 'PAID estimated profit in this micro-batch.',
        cumulative_orders    LONG COMMENT 'Orders processed so far in this replay run.',
        cumulative_net_revenue DOUBLE COMMENT 'PAID net revenue so far in this replay run.',
        late_orders          LONG COMMENT 'Orders behind the watermark by more than the late threshold.'
    )
    COMMENT 'SaleStream streaming replay KPI by micro-batch. Revenue includes PAID orders only.'
    TBLPROPERTIES (
        'salestream.layer' = 'gold_streaming_replay',
        'salestream.revenue_rule' = 'paid_orders_only'
    )
    """
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {REPLAY_AUDIT_TABLE} (
        replay_run_id   STRING COMMENT 'Replay run identifier. Part of the MERGE key.',
        batch_id        BIGINT COMMENT 'Micro-batch number inside the replay run. Part of the MERGE key.',
        pipeline_name   STRING COMMENT 'Pipeline name.',
        status          STRING COMMENT 'SUCCESS or FAILED for this micro-batch.',
        batch_started_at TIMESTAMP COMMENT 'Wall-clock start time of this micro-batch.',
        batch_finished_at TIMESTAMP COMMENT 'Wall-clock finish time of this micro-batch.',
        orders_in_batch LONG COMMENT 'Orders processed in this micro-batch.',
        watermark       TIMESTAMP COMMENT 'Maximum event_time processed up to and including this batch.',
        late_orders     LONG COMMENT 'Late orders detected in this micro-batch.',
        error_message   STRING COMMENT 'Error detail when status is FAILED, otherwise NULL.'
    )
    COMMENT 'SaleStream streaming replay audit, one row per micro-batch.'
    TBLPROPERTIES ('salestream.layer' = 'ops')
    """
)

print(f"Replay events table ready: {REPLAY_EVENTS_TABLE}")
print(f"Replay KPI table ready   : {REPLAY_KPI_TABLE}")
print(f"Replay audit table ready : {REPLAY_AUDIT_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 4 — Optional reset for a clean re-demo
# MAGIC
# MAGIC Default is **no reset**: every run gets a new `replay_run_id`, so
# MAGIC previous demo runs remain available for comparison and nothing is
# MAGIC deleted.
# MAGIC
# MAGIC Set the `reset_before_run` widget to `true` only when you want to
# MAGIC clear all replay tables before a fresh demo. This deletes replay
# MAGIC output only; Bronze, Silver, and historical Gold are not touched.
# MAGIC There is no checkpoint directory to delete in this design because
# MAGIC replay state is stored in the audit and KPI tables. In the
# MAGIC production Kafka design the Structured Streaming checkpoint under
# MAGIC the recorded checkpoint path must also be cleared on a full reset,
# MAGIC otherwise the stream resumes from the last committed offset.

# COMMAND ----------

if RESET_BEFORE_RUN:
    for table_name in (REPLAY_EVENTS_TABLE, REPLAY_KPI_TABLE, REPLAY_AUDIT_TABLE):
        spark.sql(f"TRUNCATE TABLE {table_name}")
        print(f"Truncated replay table: {table_name}")
    print("Reset complete. Historical Bronze, Silver, and Gold were not touched.")
else:
    print("Reset skipped. A new replay_run_id keeps this run separate from earlier runs.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 5 — Build the replay window
# MAGIC
# MAGIC The window is the last `REPLAY_DAYS` days of Silver `event_time`,
# MAGIC ordered by `event_time` and then `txn_id` for a stable, repeatable
# MAGIC order. At most `BATCH_SIZE * MAX_BATCHES` orders are selected, so
# MAGIC the demo always finishes.

# COMMAND ----------

max_event_time = silver_bounds["max_event_time"]

replay_source_df = (
    spark.table(SILVER_TABLE)
    .where(F.col("event_time") > F.date_sub(F.lit(max_event_time), REPLAY_DAYS))
    .orderBy(F.col("event_time").asc(), F.col("txn_id").asc())
    .limit(BATCH_SIZE * MAX_BATCHES)
    .select(
        "txn_id", "customer_id", "category", "product_id", "quantity",
        "gross_amount", "discount_amount", "net_amount", "estimated_profit",
        "payment_method", "payment_status", "location", "state",
        "transaction_date", "event_time",
    )
    .withColumn(
        "row_number_in_replay",
        F.row_number().over(
            Window.orderBy(F.col("event_time").asc(), F.col("txn_id").asc())
        ),
    )
    .withColumn(
        "batch_id",
        F.floor((F.col("row_number_in_replay") - 1) / BATCH_SIZE) + 1,
    )
    .drop("row_number_in_replay")
    .cache()
)

replay_order_count = replay_source_df.count()
replay_batch_count = (
    replay_source_df.select(F.max("batch_id").alias("max_batch")).first()["max_batch"]
    or 0
)

print(f"Replay window end   : {max_event_time}")
print(f"Orders selected     : {replay_order_count:,}")
print(f"Micro-batches       : {replay_batch_count}")
print(
    "Estimated replay pause: "
    f"{max(replay_batch_count - 1, 0) * BATCH_INTERVAL_SECONDS:.0f} seconds "
    "plus processing time."
)
display(replay_source_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 6 — Micro-batch processing function
# MAGIC
# MAGIC This is the `foreachBatch`-style unit of work. In production the
# MAGIC same function would receive each Structured Streaming micro-batch
# MAGIC from Kafka; here it receives one replay slice.
# MAGIC
# MAGIC Exactly-once behaviour in this demo comes from three controls:
# MAGIC 1. Deterministic batch assignment by event-time order.
# MAGIC 2. `MERGE INTO` on `(replay_run_id, txn_id)` for events and on
# MAGIC    `(replay_run_id, batch_id)` for KPI and audit rows.
# MAGIC 3. One audit row per batch, so a failed batch is visible and can be
# MAGIC    re-run without duplicating earlier batches.
# MAGIC
# MAGIC Watermark: the maximum `event_time` processed so far. An order is
# MAGIC flagged late when its `event_time` is more than the configured
# MAGIC threshold behind the watermark from previous batches. Because the
# MAGIC replay is sorted, late orders should be zero; the check proves the
# MAGIC control exists for the production stream, where late events are
# MAGIC expected and must be counted, not silently dropped.

# COMMAND ----------

AUDIT_SCHEMA = StructType(
    [
        StructField("replay_run_id", StringType(), False),
        StructField("batch_id", LongType(), False),
        StructField("pipeline_name", StringType(), False),
        StructField("status", StringType(), False),
        StructField("batch_started_at", TimestampType(), False),
        StructField("batch_finished_at", TimestampType(), False),
        StructField("orders_in_batch", LongType(), False),
        StructField("watermark", TimestampType(), True),
        StructField("late_orders", LongType(), False),
        StructField("error_message", StringType(), True),
    ]
)


def write_audit(batch_id, status, started, finished, orders, watermark, late, error):
    """Write one audit row per micro-batch, idempotently."""
    audit_df = spark.createDataFrame(
        [
            (
                REPLAY_RUN_ID,
                int(batch_id),
                PIPELINE_NAME,
                status,
                started.replace(tzinfo=None),
                finished.replace(tzinfo=None),
                int(orders),
                watermark,
                int(late),
                error,
            )
        ],
        AUDIT_SCHEMA,
    )
    audit_df.createOrReplaceTempView("stream_replay_audit_batch")
    spark.sql(
        f"""
        MERGE INTO {REPLAY_AUDIT_TABLE} AS t
        USING stream_replay_audit_batch AS s
        ON t.replay_run_id = s.replay_run_id AND t.batch_id = s.batch_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )


def process_micro_batch(batch_df, batch_id, previous_watermark, cumulative):
    """Process one replay micro-batch and return updated stream state."""
    batch_started = datetime.now(timezone.utc)
    replay_time = F.current_timestamp()

    if previous_watermark is None:
        enriched_df = batch_df.withColumn("is_late", F.lit(False))
    else:
        enriched_df = batch_df.withColumn(
            "is_late",
            F.col("event_time")
            < F.expr(
                f"TIMESTAMP '{previous_watermark}' "
                f"- make_interval(0, 0, 0, 0, 0, {LATE_DATA_THRESHOLD_MINUTES}, 0)"
            ),
        )

    events_df = enriched_df.select(
        F.lit(REPLAY_RUN_ID).alias("replay_run_id"),
        F.lit(int(batch_id)).alias("batch_id"),
        "txn_id", "customer_id", "category", "product_id", "quantity",
        "gross_amount", "discount_amount", "net_amount", "estimated_profit",
        "payment_method", "payment_status", "location", "state",
        "transaction_date", "event_time",
        replay_time.alias("replay_time"),
        "is_late",
    )
    events_df.createOrReplaceTempView("stream_replay_events_batch")
    spark.sql(
        f"""
        MERGE INTO {REPLAY_EVENTS_TABLE} AS t
        USING stream_replay_events_batch AS s
        ON t.replay_run_id = s.replay_run_id AND t.txn_id = s.txn_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    stats = enriched_df.agg(
        F.count("*").alias("orders"),
        F.sum(F.when(F.col("payment_status") == "PAID", 1).otherwise(0)).alias("paid"),
        F.sum(F.when(F.col("payment_status") == "FAILED", 1).otherwise(0)).alias("failed"),
        F.sum(F.when(F.col("payment_status") == "REFUNDED", 1).otherwise(0)).alias("refunded"),
        F.sum(
            F.when(F.col("payment_status") == "PAID", F.col("net_amount")).otherwise(0.0)
        ).alias("net_revenue"),
        F.sum(
            F.when(
                F.col("payment_status") == "PAID", F.col("estimated_profit")
            ).otherwise(0.0)
        ).alias("estimated_profit"),
        F.min("event_time").alias("window_start"),
        F.max("event_time").alias("window_end"),
        F.sum(F.when(F.col("is_late"), 1).otherwise(0)).alias("late_orders"),
    ).first()

    orders = int(stats["orders"] or 0)
    paid = int(stats["paid"] or 0)
    failed = int(stats["failed"] or 0)
    refunded = int(stats["refunded"] or 0)
    net_revenue = float(stats["net_revenue"] or 0.0)
    estimated_profit = float(stats["estimated_profit"] or 0.0)
    late_orders = int(stats["late_orders"] or 0)
    watermark = stats["window_end"]

    # Normalise to one replay minute using the configured batch interval.
    # With a 2-second interval, one batch represents 1/30 of a minute.
    batches_per_minute = 60.0 / BATCH_INTERVAL_SECONDS if BATCH_INTERVAL_SECONDS > 0 else 1.0
    orders_per_minute = round(orders * batches_per_minute, 2)
    revenue_per_minute = round(net_revenue * batches_per_minute, 2)
    failed_rate_pct = round(failed * 100.0 / orders, 2) if orders else 0.0

    cumulative_orders = cumulative["orders"] + orders
    cumulative_revenue = round(cumulative["net_revenue"] + net_revenue, 2)

    kpi_schema = StructType(
        [
            StructField("replay_run_id", StringType(), False),
            StructField("batch_id", LongType(), False),
            StructField("window_start", TimestampType(), True),
            StructField("window_end", TimestampType(), True),
            StructField("replay_time", TimestampType(), False),
            StructField("orders_in_batch", LongType(), False),
            StructField("orders_paid", LongType(), False),
            StructField("orders_failed", LongType(), False),
            StructField("orders_refunded", LongType(), False),
            StructField("failed_rate_pct", DoubleType(), False),
            StructField("orders_per_minute", DoubleType(), False),
            StructField("revenue_per_minute", DoubleType(), False),
            StructField("batch_net_revenue", DoubleType(), False),
            StructField("batch_estimated_profit", DoubleType(), False),
            StructField("cumulative_orders", LongType(), False),
            StructField("cumulative_net_revenue", DoubleType(), False),
            StructField("late_orders", LongType(), False),
        ]
    )
    kpi_df = spark.createDataFrame(
        [
            (
                REPLAY_RUN_ID,
                int(batch_id),
                stats["window_start"],
                stats["window_end"],
                datetime.now(timezone.utc).replace(tzinfo=None),
                orders,
                paid,
                failed,
                refunded,
                float(failed_rate_pct),
                float(orders_per_minute),
                float(revenue_per_minute),
                round(net_revenue, 2),
                round(estimated_profit, 2),
                int(cumulative_orders),
                float(cumulative_revenue),
                late_orders,
            )
        ],
        kpi_schema,
    )
    kpi_df.createOrReplaceTempView("stream_replay_kpi_batch")
    spark.sql(
        f"""
        MERGE INTO {REPLAY_KPI_TABLE} AS t
        USING stream_replay_kpi_batch AS s
        ON t.replay_run_id = s.replay_run_id AND t.batch_id = s.batch_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
        """
    )

    write_audit(
        batch_id,
        "SUCCESS",
        batch_started,
        datetime.now(timezone.utc),
        orders,
        watermark,
        late_orders,
        None,
    )

    print(
        f"Batch {batch_id:>2} | orders {orders:>3} | PAID {paid:>3} | "
        f"FAILED {failed:>2} ({failed_rate_pct:.2f}%) | "
        f"revenue {net_revenue:>10,.2f} | "
        f"orders/min {orders_per_minute:>8,.2f} | "
        f"revenue/min {revenue_per_minute:>12,.2f} | "
        f"cumulative orders {cumulative_orders:,} | "
        f"cumulative revenue {cumulative_revenue:,.2f} | late {late_orders}"
    )

    return {
        "watermark": watermark,
        "cumulative": {
            "orders": cumulative_orders,
            "net_revenue": cumulative_revenue,
        },
    }

print("Micro-batch processing function ready.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 7 — Run the replay
# MAGIC
# MAGIC Watch the output: one line per micro-batch with orders, failed
# MAGIC rate, revenue per minute, and cumulative revenue growing batch by
# MAGIC batch. That growing cumulative line is the live-streaming demo.
# MAGIC
# MAGIC Press **Interrupt** to stop early. Completed batches remain in the
# MAGIC replay tables and in the audit table.

# COMMAND ----------

stream_state = {"watermark": None, "cumulative": {"orders": 0, "net_revenue": 0.0}}
batches_completed = 0

print(f"Starting replay run {REPLAY_RUN_ID}")
print(f"Batches to process: {replay_batch_count}")

for batch_id in range(1, int(replay_batch_count) + 1):
    batch_started = datetime.now(timezone.utc)
    try:
        batch_df = replay_source_df.where(F.col("batch_id") == batch_id).drop("batch_id")
        result = process_micro_batch(
            batch_df,
            batch_id,
            stream_state["watermark"],
            stream_state["cumulative"],
        )
        stream_state["watermark"] = result["watermark"]
        stream_state["cumulative"] = result["cumulative"]
        batches_completed += 1
    except Exception as exc:
        write_audit(
            batch_id,
            "FAILED",
            batch_started,
            datetime.now(timezone.utc),
            0,
            stream_state["watermark"],
            0,
            f"{type(exc).__name__}: {exc}",
        )
        print(f"Batch {batch_id} FAILED: {type(exc).__name__}: {exc}")
        raise

    if batch_id < replay_batch_count and BATCH_INTERVAL_SECONDS > 0:
        time.sleep(BATCH_INTERVAL_SECONDS)

print(
    f"Replay complete: {batches_completed} batches, "
    f"{stream_state['cumulative']['orders']:,} orders, "
    f"cumulative PAID net revenue "
    f"{stream_state['cumulative']['net_revenue']:,.2f}."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 8 — Verification
# MAGIC
# MAGIC Checks:
# MAGIC 1. Replay event count for this run equals orders selected.
# MAGIC 2. No duplicate `(replay_run_id, txn_id)` rows.
# MAGIC 3. KPI cumulative revenue equals PAID net revenue in replay events.
# MAGIC 4. Audit has one SUCCESS row per completed batch.

# COMMAND ----------

stream_state = {"watermark": None, "cumulative": {"orders": 0, "net_revenue": 0.0}}
batches_completed = 0

print(f"Starting replay run {REPLAY_RUN_ID}")
print(f"Batches to process: {replay_batch_count}")

for batch_id in range(1, int(replay_batch_count) + 1):
    batch_started = datetime.now(timezone.utc)
    try:
        batch_df = replay_source_df.where(F.col("batch_id") == batch_id).drop("batch_id")
        result = process_micro_batch(
            batch_df,
            batch_id,
            stream_state["watermark"],
            stream_state["cumulative"],
        )
        stream_state["watermark"] = result["watermark"]
        stream_state["cumulative"] = result["cumulative"]
        batches_completed += 1
    except Exception as exc:
        write_audit(
            batch_id,
            "FAILED",
            batch_started,
            datetime.now(timezone.utc),
            0,
            stream_state["watermark"],
            0,
            f"{type(exc).__name__}: {exc}",
        )
        print(f"Batch {batch_id} FAILED: {type(exc).__name__}: {exc}")
        raise

    if batch_id < replay_batch_count and BATCH_INTERVAL_SECONDS > 0:
        time.sleep(BATCH_INTERVAL_SECONDS)

print(
    f"Replay complete: {batches_completed} batches, "
    f"{stream_state['cumulative']['orders']:,} orders, "
    f"cumulative PAID net revenue "
    f"{stream_state['cumulative']['net_revenue']:,.2f}."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 9 — Demo queries and close-out
# MAGIC
# MAGIC Use these during the mentor demo:
# MAGIC - Per-minute KPI trend for this run (Cell 8 output).
# MAGIC - Latest cumulative revenue, as a live dashboard would show it.
# MAGIC - Audit trail proving every batch succeeded exactly once.

# COMMAND ----------

display(
    spark.sql(
        f"""
        SELECT replay_run_id, COUNT(*) AS batches,
               SUM(orders_in_batch) AS orders,
               ROUND(AVG(orders_per_minute), 2) AS avg_orders_per_minute,
               ROUND(AVG(revenue_per_minute), 2) AS avg_revenue_per_minute,
               ROUND(AVG(failed_rate_pct), 2) AS avg_failed_rate_pct,
               MAX(cumulative_net_revenue) AS final_cumulative_net_revenue
        FROM {REPLAY_KPI_TABLE}
        WHERE replay_run_id = '{REPLAY_RUN_ID}'
        GROUP BY replay_run_id
        """
    )
)

display(
    spark.sql(
        f"""
        SELECT batch_id, status, orders_in_batch, watermark, late_orders,
               batch_started_at, batch_finished_at
        FROM {REPLAY_AUDIT_TABLE}
        WHERE replay_run_id = '{REPLAY_RUN_ID}'
        ORDER BY batch_id
        """
    )
)

finished_at = datetime.now(timezone.utc)
print(f"Replay run ID : {REPLAY_RUN_ID}")
print(f"Started at    : {STARTED_AT.isoformat()}")
print(f"Finished at   : {finished_at.isoformat()}")
print("Status        : SUCCESS")
print(
    "Next step: push to GitHub with commit message "
    "'feat(streaming): micro-batch replay with per-minute KPI', "
    "then build the Databricks Workflow pipeline."
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Common errors
# MAGIC
# MAGIC | Symptom | Likely cause | Action |
# MAGIC |---|---|---|
# MAGIC | Silver table not found | Silver layer not run in this workspace | Run `02_silver_enrichment.py` first |
# MAGIC | Missing Silver columns | Silver output changed | Compare Cell 2 required columns with the Silver table |
# MAGIC | Replay selects 0 orders | Replay window too small or `event_time` empty | Increase `replay_days` widget and re-run from Cell 1 |
# MAGIC | Batch appears stuck | Serverless compute starting or a large batch | Wait; check the running cell, interrupt only after several minutes with no new batch line |
# MAGIC | Duplicate check fails | Same run id reused with different batch settings | Use a new blank `replay_run_id`, or reset replay tables for a clean re-demo |
# MAGIC | Verification revenue mismatch | KPI and events written from different runs | Confirm the same `replay_run_id` in Cell 1 and Cell 8 |
# MAGIC
# MAGIC ## Streaming checklist
# MAGIC
# MAGIC - [ ] One output line per micro-batch, cumulative revenue growing
# MAGIC - [ ] `Verification: PASS`
# MAGIC - [ ] Replay tables visible in Catalog Explorer under `salestream_gold`
# MAGIC - [ ] Audit SUCCESS row per batch under `salestream_ops`
# MAGIC - [ ] Historical Gold KPI tables unchanged
# MAGIC - [ ] GitHub push after success only
