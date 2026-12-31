# Databricks notebook source
# MAGIC %md
# MAGIC # SaleStream  DQ Quarantine Test Batch
# MAGIC
# MAGIC
# MAGIC ## Where to go / what to do
# MAGIC
# MAGIC 1. In the Git folder, create `src/salestream/quality/` if it does
# MAGIC    not exist.
# MAGIC 2. Import this file there as `05_dq_quarantine_test.py`.
# MAGIC 3. Connect to **Serverless** compute.
# MAGIC 4. Run cells top to bottom with **Shift + Enter**. Do not use Run All
# MAGIC    on the first run, so each proof step is visible.
# MAGIC 5. Confirm the final cell prints `DQ TEST: PASS`.
# MAGIC 6. Push to GitHub only after success:
# MAGIC    `test(dq): quarantine test batch proof`

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 1 — Configuration
# MAGIC
# MAGIC One environment, one path. All names match the live workspace
# MAGIC structure created in Step 0.

# COMMAND ----------

from datetime import datetime, timezone
import uuid

from pyspark.sql import functions as F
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
OPS_SCHEMA = "salestream_ops"

DQ_TEST_CSV_PATH = (
    "/Volumes/salestream/salestream_bronze/landing/test_data/"
    "salestream_dq_quarantine_test.csv"
)

SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.sales_enriched"
QUARANTINE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.quarantine_sales"

# Isolated test tables. Production tables are read-only in this notebook.
TEST_RESULTS_TABLE = f"{CATALOG}.{OPS_SCHEMA}.dq_test_results"
TEST_QUARANTINE_TABLE = f"{CATALOG}.{OPS_SCHEMA}.dq_test_quarantine"
TEST_AUDIT_TABLE = f"{CATALOG}.{OPS_SCHEMA}.dq_test_audit"

PIPELINE_NAME = "salestream_dq_quarantine_test"
RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc)

EXPECTED = {
    "test_rows": 250,
    "quarantine_rows": 160,
    "null_price_rows": 80,
    "negative_qty_rows": 80,
    "duplicate_rows": 90,
    "production_silver_rows": 11_362,
    "production_quarantine_rows": 1_213,
}

print(f"Pipeline        : {PIPELINE_NAME}")
print(f"Run ID          : {RUN_ID}")
print(f"Started (UTC)   : {STARTED_AT.isoformat()}")
print(f"DQ test CSV     : {DQ_TEST_CSV_PATH}")
print(f"Test results    : {TEST_RESULTS_TABLE}")
print(f"Test quarantine : {TEST_QUARANTINE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2 — Validate inputs and capture production counts BEFORE
# MAGIC
# MAGIC Fail fast if the test file or production tables are missing.
# MAGIC Production counts are the baseline for the no-pollution proof.

# COMMAND ----------

try:
    test_files = dbutils.fs.ls("/Volumes/salestream/salestream_bronze/landing/test_data")
    test_file_names = [item.name for item in test_files]
except Exception as exc:
    raise RuntimeError(
        "Cannot list the test_data directory. Check the Volume path and "
        f"permissions. Original error: {exc}"
    ) from exc

assert "salestream_dq_quarantine_test.csv" in test_file_names, (
    "DQ test CSV not found in test_data. Upload it to: " + DQ_TEST_CSV_PATH
)
print(f"Test file found : {test_file_names}")

production_before = {
    "silver_rows": spark.table(SILVER_TABLE).count(),
    "quarantine_rows": spark.table(QUARANTINE_TABLE).count(),
}
print(f"Production Silver rows BEFORE     : {production_before['silver_rows']:,}")
print(f"Production quarantine rows BEFORE : {production_before['quarantine_rows']:,}")

assert production_before["silver_rows"] == EXPECTED["production_silver_rows"], (
    "Production Silver count is not 11,362. Finish the pipeline first, "
    "then run this test."
)
assert production_before["quarantine_rows"] == EXPECTED["production_quarantine_rows"], (
    "Production quarantine count is not 1,213. Finish the pipeline first, "
    "then run this test."
)
print("Input validation: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3 — Read and profile the DQ test CSV
# MAGIC
# MAGIC The test file is in enriched format and carries a `dq_issue_type`
# MAGIC label for every row. The label is the expected answer; the DQ rules
# MAGIC in Cell 4 must detect the same issues from the data values alone,
# MAGIC without reading the label.

# COMMAND ----------

raw_test_df = (
    spark.read.option("header", True)
    .option("inferSchema", False)
    .csv(DQ_TEST_CSV_PATH)
)

required_columns = {
    "txn_id",
    "customer_id",
    "category",
    "price_per_unit",
    "quantity",
    "total_spent",
    "transaction_date",
    "dq_issue_type",
}
missing_columns = required_columns - set(raw_test_df.columns)
assert not missing_columns, f"DQ test CSV is missing columns: {sorted(missing_columns)}"

test_row_count = raw_test_df.count()
print(f"Test rows read: {test_row_count:,}")
assert test_row_count == EXPECTED["test_rows"], (
    f"Expected 250 test rows, found {test_row_count}."
)

print("Injected issue labels in the file:")
display(
    raw_test_df.groupBy("dq_issue_type")
    .count()
    .orderBy(F.col("dq_issue_type"))
)

print("Null / invalid value profile (detected from values, not labels):")
display(
    raw_test_df.select(
        F.sum(F.when(F.col("price_per_unit").isNull(), 1).otherwise(0)).alias("null_price_rows"),
        F.sum(
            F.when(F.col("quantity").cast("double") <= 0, 1).otherwise(0)
        ).alias("non_positive_quantity_rows"),
        F.countDistinct("txn_id").alias("distinct_txn_ids"),
    )
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 4 — Apply the same Silver DQ rules
# MAGIC
# MAGIC The reason codes below match the Silver layer exactly:
# MAGIC `NULL_TXN_ID`, `NULL_PRICE`, `NULL_QUANTITY`, `NULL_TOTAL`,
# MAGIC `INVALID_DATE`, `NON_POSITIVE_PRICE`, `NON_POSITIVE_QUANTITY`,
# MAGIC and `TOTAL_MISMATCH`.
# MAGIC
# MAGIC Judgement is applied to the raw test values before any repair.
# MAGIC In production Silver, a missing price can be repaired from the
# MAGIC product dimension with an `is_imputed_price` flag; in this test the
# MAGIC injected `NULL_PRICE` rows must be detected as data-quality
# MAGIC failures first, which is the proof the mentor asked for.
# MAGIC
# MAGIC Classification order:
# MAGIC
# MAGIC 1. DQ rule failure → `QUARANTINE`
# MAGIC 2. Valid row whose `txn_id` already exists in Silver or production
# MAGIC    quarantine → `DUPLICATE_EXISTING_TXN`
# MAGIC 3. Anything else → `WOULD_INSERT` (expected: 0 in this test)

# COMMAND ----------

typed_test_df = raw_test_df.select(
    F.trim(F.col("txn_id")).alias("txn_id"),
    F.trim(F.col("customer_id")).alias("customer_id"),
    F.trim(F.col("category")).alias("category"),
    F.col("price_per_unit").cast("double").alias("price_per_unit"),
    F.col("quantity").cast("double").alias("quantity"),
    F.col("total_spent").cast("double").alias("total_spent"),
    F.to_date(F.col("transaction_date")).alias("transaction_date"),
    F.trim(F.col("dq_issue_type")).alias("injected_issue_type"),
    F.to_json(
        F.struct(*[F.col(column) for column in raw_test_df.columns])
    ).alias("raw_json"),
)

reason_expr = F.concat_ws(
    ";",
    F.when(F.col("txn_id").isNull() | (F.col("txn_id") == ""), F.lit("NULL_TXN_ID")),
    F.when(F.col("price_per_unit").isNull(), F.lit("NULL_PRICE")),
    F.when(F.col("quantity").isNull(), F.lit("NULL_QUANTITY")),
    F.when(F.col("total_spent").isNull(), F.lit("NULL_TOTAL")),
    F.when(F.col("transaction_date").isNull(), F.lit("INVALID_DATE")),
    F.when(F.col("price_per_unit") <= 0, F.lit("NON_POSITIVE_PRICE")),
    F.when(F.col("quantity") <= 0, F.lit("NON_POSITIVE_QUANTITY")),
    F.when(
        F.col("price_per_unit").isNotNull()
        & F.col("quantity").isNotNull()
        & F.col("total_spent").isNotNull()
        & (F.abs(F.col("total_spent") - F.col("price_per_unit") * F.col("quantity")) > 0.01),
        F.lit("TOTAL_MISMATCH"),
    ),
)

judged_df = typed_test_df.withColumn("dq_reason", reason_expr)

# Existing production transaction IDs: clean Silver plus quarantine.
# A test row matching either one is a duplicate and must not be inserted.
existing_txn_df = (
    spark.table(SILVER_TABLE)
    .select(F.col("txn_id").alias("existing_txn_id"))
    .union(spark.table(QUARANTINE_TABLE).select(F.col("txn_id").alias("existing_txn_id")))
    .distinct()
)

classified_df = (
    judged_df.join(
        existing_txn_df,
        judged_df["txn_id"] == existing_txn_df["existing_txn_id"],
        "left",
    )
    .withColumn(
        "test_outcome",
        F.when(F.col("dq_reason") != "", F.lit("QUARANTINE"))
        .when(F.col("existing_txn_id").isNotNull(), F.lit("DUPLICATE_EXISTING_TXN"))
        .otherwise(F.lit("WOULD_INSERT")),
    )
    .drop("existing_txn_id")
    .withColumn("test_run_id", F.lit(RUN_ID))
    .withColumn("tested_at", F.current_timestamp())
)

outcome_counts = {
    row["test_outcome"]: row["count"]
    for row in classified_df.groupBy("test_outcome").count().collect()
}
print(f"Outcome counts: {outcome_counts}")

print("Detected reason codes:")
display(
    classified_df.filter(F.col("test_outcome") == "QUARANTINE")
    .groupBy("dq_reason")
    .count()
    .orderBy(F.col("count").desc())
)

print("Injected label vs detected outcome (must line up):")
display(
    classified_df.groupBy("injected_issue_type", "test_outcome", "dq_reason")
    .count()
    .orderBy("injected_issue_type", "test_outcome")
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 5 — Write isolated test tables
# MAGIC
# MAGIC Results go to Ops test tables only. Each run is stored under its
# MAGIC own `test_run_id`, so re-running the test never overwrites the
# MAGIC previous proof and never touches production.

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {TEST_RESULTS_TABLE} (
        test_run_id STRING,
        txn_id STRING,
        customer_id STRING,
        category STRING,
        price_per_unit DOUBLE,
        quantity DOUBLE,
        total_spent DOUBLE,
        transaction_date DATE,
        injected_issue_type STRING,
        dq_reason STRING,
        test_outcome STRING,
        raw_json STRING,
        tested_at TIMESTAMP
    )
    USING DELTA
    COMMENT 'SaleStream DQ test results. Isolated test output, never production data.'
    """
)

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {TEST_QUARANTINE_TABLE} (
        test_run_id STRING,
        txn_id STRING,
        customer_id STRING,
        category STRING,
        price_per_unit DOUBLE,
        quantity DOUBLE,
        total_spent DOUBLE,
        transaction_date DATE,
        injected_issue_type STRING,
        dq_reason STRING,
        test_outcome STRING,
        raw_json STRING,
        tested_at TIMESTAMP
    )
    USING DELTA
    COMMENT 'SaleStream DQ test quarantine rows with reason codes. Isolated test output.'
    """
)

results_df = classified_df.select(
    "test_run_id",
    "txn_id",
    "customer_id",
    "category",
    "price_per_unit",
    "quantity",
    "total_spent",
    "transaction_date",
    "injected_issue_type",
    "dq_reason",
    "test_outcome",
    "raw_json",
    "tested_at",
)

results_df.write.format("delta").mode("append").saveAsTable(TEST_RESULTS_TABLE)
print(f"Test results written   : {results_df.count():,} rows -> {TEST_RESULTS_TABLE}")

test_quarantine_df = results_df.filter(F.col("test_outcome") == "QUARANTINE")
test_quarantine_df.write.format("delta").mode("append").saveAsTable(TEST_QUARANTINE_TABLE)
print(
    f"Test quarantine written: {test_quarantine_df.count():,} rows "
    f"-> {TEST_QUARANTINE_TABLE}"
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 6 — Verification: the mentor proof
# MAGIC
# MAGIC Every assert below must pass:
# MAGIC
# MAGIC 1. 160 rows quarantined — 80 `NULL_PRICE`, 80
# MAGIC    `NON_POSITIVE_QUANTITY` (injected as `NEGATIVE_QTY`).
# MAGIC 2. 90 valid rows caught as duplicates of existing transactions.
# MAGIC 3. 0 rows would be inserted into production.
# MAGIC 4. Production Silver and quarantine counts are unchanged.

# COMMAND ----------

quarantine_rows = outcome_counts.get("QUARANTINE", 0)
duplicate_rows = outcome_counts.get("DUPLICATE_EXISTING_TXN", 0)
would_insert_rows = outcome_counts.get("WOULD_INSERT", 0)

null_price_detected = classified_df.filter(
    F.col("dq_reason").contains("NULL_PRICE")
).count()
negative_qty_detected = classified_df.filter(
    F.col("dq_reason").contains("NON_POSITIVE_QUANTITY")
).count()

production_after = {
    "silver_rows": spark.table(SILVER_TABLE).count(),
    "quarantine_rows": spark.table(QUARANTINE_TABLE).count(),
}

print(f"Test rows total              : {test_row_count:,}")
print(f"Quarantined                  : {quarantine_rows:,} (expected 160)")
print(f"  NULL_PRICE detected        : {null_price_detected:,} (expected 80)")
print(f"  NON_POSITIVE_QUANTITY      : {negative_qty_detected:,} (expected 80)")
print(f"Duplicate existing txn       : {duplicate_rows:,} (expected 90)")
print(f"Would insert into production : {would_insert_rows:,} (expected 0)")
print(
    f"Production Silver BEFORE/AFTER    : "
    f"{production_before['silver_rows']:,} / {production_after['silver_rows']:,}"
)
print(
    f"Production quarantine BEFORE/AFTER: "
    f"{production_before['quarantine_rows']:,} / {production_after['quarantine_rows']:,}"
)

assert quarantine_rows == EXPECTED["quarantine_rows"], "Quarantine count is not 160."
assert null_price_detected == EXPECTED["null_price_rows"], "NULL_PRICE count is not 80."
assert negative_qty_detected == EXPECTED["negative_qty_rows"], (
    "NON_POSITIVE_QUANTITY count is not 80."
)
assert duplicate_rows == EXPECTED["duplicate_rows"], "Duplicate count is not 90."
assert would_insert_rows == 0, "Test rows would be inserted into production."
assert production_after == production_before, (
    "Production counts changed during the test. Investigate before continuing."
)

print("Verification: PASS — bad rows quarantined, duplicates caught, production untouched.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 7 — Audit record
# MAGIC
# MAGIC One audit row per test run, with an explicit schema so a `None`
# MAGIC error message cannot break type inference.

# COMMAND ----------

spark.sql(
    f"""
    CREATE TABLE IF NOT EXISTS {TEST_AUDIT_TABLE} (
        run_id STRING,
        pipeline_name STRING,
        status STRING,
        started_at TIMESTAMP,
        finished_at TIMESTAMP,
        test_rows BIGINT,
        quarantine_rows BIGINT,
        duplicate_rows BIGINT,
        would_insert_rows BIGINT,
        production_silver_rows BIGINT,
        production_quarantine_rows BIGINT,
        error_message STRING
    )
    USING DELTA
    COMMENT 'SaleStream DQ quarantine test audit. One row per test run.'
    """
)

finished_at = datetime.now(timezone.utc)
audit_schema = StructType(
    [
        StructField("run_id", StringType(), False),
        StructField("pipeline_name", StringType(), False),
        StructField("status", StringType(), False),
        StructField("started_at", TimestampType(), False),
        StructField("finished_at", TimestampType(), False),
        StructField("test_rows", LongType(), False),
        StructField("quarantine_rows", LongType(), False),
        StructField("duplicate_rows", LongType(), False),
        StructField("would_insert_rows", LongType(), False),
        StructField("production_silver_rows", LongType(), False),
        StructField("production_quarantine_rows", LongType(), False),
        StructField("error_message", StringType(), True),
    ]
)

audit_df = spark.createDataFrame(
    [
        (
            RUN_ID,
            PIPELINE_NAME,
            "SUCCESS",
            STARTED_AT.replace(tzinfo=None),
            finished_at.replace(tzinfo=None),
            int(test_row_count),
            int(quarantine_rows),
            int(duplicate_rows),
            int(would_insert_rows),
            int(production_after["silver_rows"]),
            int(production_after["quarantine_rows"]),
            None,
        )
    ],
    audit_schema,
)
audit_df.write.format("delta").mode("append").saveAsTable(TEST_AUDIT_TABLE)

print(f"Audit record written: {TEST_AUDIT_TABLE}")
print(f"Run ID              : {RUN_ID}")
print("Status              : SUCCESS")
print()
print("DQ TEST: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 8 — Sample evidence and cleanup note
# MAGIC
# MAGIC Sample quarantined rows for the mentor demo. Test tables keep one
# MAGIC copy per run under `test_run_id`; to reset the demo completely,
# MAGIC drop only the three test tables — never production tables:
# MAGIC
# MAGIC ```sql
# MAGIC DROP TABLE IF EXISTS salestream.salestream_ops.dq_test_results;
# MAGIC DROP TABLE IF EXISTS salestream.salestream_ops.dq_test_quarantine;
# MAGIC DROP TABLE IF EXISTS salestream.salestream_ops.dq_test_audit;
# MAGIC ```

# COMMAND ----------

display(
    spark.table(TEST_QUARANTINE_TABLE)
    .filter(F.col("test_run_id") == RUN_ID)
    .select(
        "txn_id",
        "injected_issue_type",
        "dq_reason",
        "price_per_unit",
        "quantity",
        "total_spent",
    )
    .orderBy("injected_issue_type", "txn_id")
    .limit(20)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Common errors
# MAGIC
# MAGIC | Error | Meaning | Fix |
# MAGIC | --- | --- | --- |
# MAGIC | Production Silver count is not 11,362 | Pipeline still running or Silver not finished | Wait for the pipeline Job to finish, then re-run from Cell 1 |
# MAGIC | DQ test CSV not found | File missing from `test_data` | Upload `salestream_dq_quarantine_test.csv` to the exact Volume path in Cell 1 |
# MAGIC | Quarantine count is not 160 | Test file changed or rules edited | Check the injected label counts in Cell 3 against 80 / 80 / 90 |
# MAGIC | Duplicate count is not 90 | Silver tables were rebuilt with different transactions | Re-run Bronze and Silver, then repeat this test |
# MAGIC | Table already exists with different schema | Old test table from an earlier draft | Drop only the three `dq_test_*` tables using Cell 8 SQL, then re-run |
# MAGIC
# MAGIC ## Next step after success
# MAGIC
# MAGIC Push to GitHub as `src/salestream/quality/05_dq_quarantine_test.py`
# MAGIC with commit message `test(dq): quarantine test batch proof`.
# MAGIC Next priority is the dashboard on Gold tables.
