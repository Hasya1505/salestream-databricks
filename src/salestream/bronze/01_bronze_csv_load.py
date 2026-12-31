# Databricks notebook source
# MAGIC %md
# MAGIC # SaleStream — Step 1: Bronze CSV Load (Databricks)
# MAGIC
# MAGIC **Layer: BRONZE only.** This notebook does one job properly:
# MAGIC load `retail_store_sales.csv` from a Unity Catalog Volume into a governed
# MAGIC Bronze Delta table — raw, dirty, exactly as received, with ingestion
# MAGIC metadata, schema enforcement, rescued-data capture, audit and a
# MAGIC Bronze data-quality report.
# MAGIC
# MAGIC It does **NOT** clean, enrich, join dimensions, generate synthetic
# MAGIC columns, or build Silver/Gold. That is later steps, one layer at a time.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Correct data-engineering project structure (what we are building)
# MAGIC
# MAGIC ```
# MAGIC Unity Catalog (ACTUAL structure, already created by you in Step 0 UI)
# MAGIC └── catalog: salestream
# MAGIC     ├── schema: salestream_bronze
# MAGIC     │   ├── volume: landing
# MAGIC     │   │   ├── raw_sales/retail_store_sales.csv   <- already uploaded (1.14 MB)
# MAGIC     │   │   ├── reference_dims/  (dim_customer.csv, dim_product.csv - Silver step)
# MAGIC     │   │   ├── test_data/       (DQ test CSV - later test batch)
# MAGIC     │   │   ├── archive/         (old file backup, empty now)
# MAGIC     │   │   └── _pipeline_state/bronze_raw_sales/  <- checkpoint + schema (code banata hai)
# MAGIC     │   └── table:  raw_sales    <- THIS notebook loads this table
# MAGIC     ├── schema: salestream_silver  (empty now, Step 2)
# MAGIC     ├── schema: salestream_gold    (empty now, later step)
# MAGIC     └── schema: salestream_ops
# MAGIC         └── table:  ingestion_audit  <- every run logged here
# MAGIC ```
# MAGIC
# MAGIC **One environment, one path.** Catalog, schemas, Volume, folders aur
# MAGIC CSV upload Step 0 me UI se already done hai. Ye notebook kuch create
# MAGIC nahi karta structure me — sirf **validate** karta hai ki sab sahi jagah
# MAGIC hai. Kuch missing hua to clear error dega, chup-chaap dusra path
# MAGIC nahi banayega. Yehi production standard hai.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Where to go and what to do (Databricks UI, in order)
# MAGIC
# MAGIC 1. **Import this notebook:** Databricks left sidebar → **Workspace** →
# MAGIC    your user folder (or a Git Folder) → **⋮ / Import** → upload
# MAGIC    `01_bronze_csv_load.py`. It opens as a notebook automatically.
# MAGIC 2. **Attach compute:** top-right of the notebook → **Connect** →
# MAGIC    **Serverless** compute. (Free Edition has serverless only. Do not
# MAGIC    look for a cluster to create — there is none to create.)
# MAGIC 3. **Step 0 already done by you:** catalog `salestream`, schemas
# MAGIC    `salestream_bronze / salestream_silver / salestream_gold /
# MAGIC    salestream_ops`, Volume `landing`, 4 folders, aur CSVs upload —
# MAGIC    `raw_sales/retail_store_sales.csv` (1.14 MB verified),
# MAGIC    `reference_dims/dim_customer.csv` + `dim_product.csv`,
# MAGIC    `test_data/salestream_dq_quarantine_test.csv`. Dobara upload mat karo.
# MAGIC 4. **Run all cells top to bottom, order me.** Cell 3 pehle validate
# MAGIC    karega ki structure exact wahi hai jo Step 0 me banaya tha.
# MAGIC 5. **Har cell ka output padho.** Each cell explains what it does and
# MAGIC    what correct output looks like.
# MAGIC 6. **Verify:** last cells show row count, sample rows, DQ report and
# MAGIC    audit row. Expected first load: **12,575 rows**.
# MAGIC 7. **Idempotency test (important):** run the Auto Loader load cell
# MAGIC    **again**. Expected: **0 new rows**, table still 12,575. This
# MAGIC    proves re-running never duplicates data — a production requirement,
# MAGIC    and a mentor/interview point.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Bronze rules followed in this notebook (why it is built this way)
# MAGIC
# MAGIC | Rule | How this notebook follows it |
# MAGIC |---|---|
# MAGIC | Bronze = raw as received | All 11 source columns stored as **STRING**, values untouched. Nulls, blanks, `True/False/blank` discount — kept exactly. Mentor rule: synthetic allowed later, 100% clean data **not** allowed, so dirty stays visible. |
# MAGIC | No cleaning in Bronze | No type casting, no dedupe, no null filling, no joins. DQ cell **reports** problems; Silver will decide fix/quarantine. |
# MAGIC | Schema enforcement | Explicit schema in code (schema contract). Header is checked against the contract **before** load; drift fails the run loudly instead of silently loading wrong data. |
# MAGIC | Nothing silently dropped | `_rescued_data` column captures values that do not fit the schema (Auto Loader rescued-data column). |
# MAGIC | Lineage on every row | `_ingested_at`, `_source_file`, `_source_file_name`, `_source_file_size`, `_source_file_modification_time`, `_batch_id`, `_record_hash`. |
# MAGIC | Idempotent re-runs | Auto Loader checkpoint remembers processed files. Same file re-run = 0 new rows. |
# MAGIC | Audit every run | `salestream.salestream_ops.ingestion_audit`: run id, file, file hash, rows before/after/loaded, rescued rows, status SUCCESS/FAILED, duration, error message. |
# MAGIC | Governed storage only | Unity Catalog Volume + managed Delta table. No DBFS root, no local paths, no tokens in code. |
# MAGIC
# MAGIC ## Ingestion choice: Auto Loader (not COPY INTO) — decision record
# MAGIC
# MAGIC - **Auto Loader (`cloudFiles`) chosen** because SaleStream is a
# MAGIC   streaming/replay project: later steps drop micro-batch files into the
# MAGIC   same landing folder and Auto Loader picks up only new files, with
# MAGIC   checkpoint-based exactly-once file tracking, schema evolution
# MAGIC   handling and rescued data. On Free Edition serverless, Structured
# MAGIC   Streaming supports the **`availableNow`** trigger (process everything
# MAGIC   available, then stop) — that is what this notebook uses. Never use a
# MAGIC   processing-time/continuous trigger on serverless; it will error.
# MAGIC - **COPY INTO** is the valid alternative for simple batch file loads
# MAGIC   (thousands of files, SQL-only, also idempotent by file tracking).
# MAGIC   It is not used here because it gives no streaming checkpoint/schema
# MAGIC   location story for the replay steps ahead. If a mentor asks, this
# MAGIC   paragraph is the answer.
# MAGIC - **Kafka is not used**: Free Edition cannot reach an external broker;
# MAGIC   files on a Volume + Auto Loader give the same incremental semantics
# MAGIC   for this project. Declared honestly, not hidden.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 1 — Configuration
# MAGIC
# MAGIC All settings in **one place**. In production this is the difference
# MAGIC between a pipeline and a script: change environment by changing
# MAGIC config, never by hunting through code. Only edit values in this cell.

# COMMAND ----------

import hashlib
import json
import time
import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ---------------------------------------------------------------------------
# CONFIG — edit here only
# ---------------------------------------------------------------------------
# ACTUAL structure confirmed from your Databricks screenshots (Step 0 done).
# One environment, one path — no fallback, no guessing.
CATALOG = "salestream"
BRONZE_SCHEMA = "salestream_bronze"
SILVER_SCHEMA = "salestream_silver"   # not used in Bronze, listed for clarity
GOLD_SCHEMA = "salestream_gold"       # not used in Bronze, listed for clarity
OPS_SCHEMA = "salestream_ops"

SOURCE_FILE_NAME = "retail_store_sales.csv"
LANDING_FOLDER = "raw_sales"          # directory inside the landing volume
REFERENCE_FOLDER = "reference_dims"   # dim CSVs already uploaded, Silver step
TEST_FOLDER = "test_data"             # DQ test CSV already uploaded, later batch
ARCHIVE_FOLDER = "archive"            # old file backup, empty now

# Exact paths (copy from screenshot, do not change):
LANDING_VOLUME = "/Volumes/salestream/salestream_bronze/landing"
SOURCE_DIR = f"{LANDING_VOLUME}/{LANDING_FOLDER}"
SOURCE_PATH = f"{SOURCE_DIR}/{SOURCE_FILE_NAME}"
# Checkpoint + schema location: aapke paas sirf `landing` Volume hai, isliye
# pipeline state usi ke andar `_pipeline_state/` me rakha hai. Dhyan do:
# ye raw_sales/ ke BAHAR hai — Auto Loader sirf raw_sales/ scan karta hai,
# isliye checkpoint kabhi data file samajh kar load nahi hoga. Alag ops
# Volume banana abhi zaroori nahi; baad me chaho to wahan move kar sakte ho.
STATE_DIR = f"{LANDING_VOLUME}/_pipeline_state/bronze_raw_sales"
CHECKPOINT_PATH = f"{STATE_DIR}/checkpoint"
SCHEMA_LOCATION = f"{STATE_DIR}/schema"

BRONZE_TABLE_NAME = "raw_sales"
AUDIT_TABLE_NAME = "ingestion_audit"
PIPELINE_NAME = "salestream_bronze_csv_load"
LAYER = "bronze"

# Expected profile of the current source file (from offline profiling).
# Used for WARN-level checks only — a different future file must not
# hard-fail Bronze, but a human must see the difference in the report.
EXPECTED_ROWS = 12_575
EXPECTED_CUSTOMERS = 25
EXPECTED_ITEMS = 200
EXPECTED_CATEGORIES = 8

# One run = one batch id. Every row loaded by this run carries it, and the
# audit table records it, so any row can be traced to exactly one run.
RUN_ID = str(uuid.uuid4())
BATCH_ID = RUN_ID
RUN_STARTED_AT = datetime.now(timezone.utc)

print(f"Pipeline : {PIPELINE_NAME}")
print(f"Run ID   : {RUN_ID}")
print(f"Started  : {RUN_STARTED_AT.isoformat()}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2 — Environment check
# MAGIC
# MAGIC Production habit: prove where you are running before you write
# MAGIC anything. Wrong catalog/workspace is a classic cause of "pipeline
# MAGIC loaded data into the wrong place" incidents.

# COMMAND ----------

print(f"Spark version : {spark.version}")
print(f"Current catalog (before setup): {spark.catalog.currentCatalog()}")
print(f"Current database/schema       : {spark.catalog.currentDatabase()}")

try:
    current_user = spark.sql("SELECT current_user() AS u").collect()[0]["u"]
    print(f"Running as    : {current_user}")
except Exception as exc:  # never let an info check kill the pipeline
    current_user = "unknown"
    print(f"Running as    : unknown (check failed: {exc})")

display(spark.sql("SHOW CATALOGS"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3 — Validate structure (create NAHI, sirf check)
# MAGIC
# MAGIC Catalog, schemas, Volume aur folders aapne Step 0 me UI se bana liye
# MAGIC hain. Production code structure dobara create nahi karta aur galat
# MAGIC jagah chup-chaap naya path bhi nahi banata — sirf **validate** karta
# MAGIC hai. Kuch missing/galat hua to yahin clear error milega, load se pehle.

# COMMAND ----------

# --- Validate catalog + schemas exist (exact names from Step 0) ---
_catalogs = [r[0].lower() for r in spark.sql("SHOW CATALOGS").collect()]
assert CATALOG in _catalogs, (
    f"Catalog '{CATALOG}' nahi mila. Databricks -> Catalog me check karo. "
    f"Code naya catalog nahi banayega."
)
_schemas = [
    r[0].lower() for r in spark.sql(f"SHOW SCHEMAS IN {CATALOG}").collect()
]
for _schema in [BRONZE_SCHEMA, SILVER_SCHEMA, GOLD_SCHEMA, OPS_SCHEMA]:
    assert _schema in _schemas, (
        f"Schema '{CATALOG}.{_schema}' nahi mila. Step 0 wala structure "
        f"check karo. Code naya schema nahi banayega."
    )
    print(f"Schema OK: {CATALOG}.{_schema}")

# --- Validate landing Volume + 4 directories exist ---
try:
    _landing_entries = {f.name.rstrip("/") for f in dbutils.fs.ls(LANDING_VOLUME)}
except Exception as exc:
    raise FileNotFoundError(
        f"Landing Volume nahi mila: {LANDING_VOLUME}\n"
        f"Catalog Explorer -> salestream -> salestream_bronze -> Volumes "
        f"-> landing check karo.\nOriginal error: {exc}"
    ) from exc

for _folder in [LANDING_FOLDER, REFERENCE_FOLDER, TEST_FOLDER, ARCHIVE_FOLDER]:
    assert _folder in _landing_entries, (
        f"Directory '{_folder}' landing Volume me nahi mila. "
        f"Catalog Explorer -> landing -> Create directory -> {_folder}"
    )
    print(f"Directory OK: {LANDING_VOLUME}/{_folder}")

BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.{BRONZE_TABLE_NAME}"
AUDIT_TABLE = f"{CATALOG}.{OPS_SCHEMA}.{AUDIT_TABLE_NAME}"

print()
print(f"Catalog            : {CATALOG}")
print(f"Bronze table       : {BRONZE_TABLE}")
print(f"Audit table        : {AUDIT_TABLE}")
print(f"Source CSV path    : {SOURCE_PATH}")
print(f"Checkpoint path    : {CHECKPOINT_PATH}")
print(f"Schema location    : {SCHEMA_LOCATION}")
print("Structure validation: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 4 — Pipeline-state folders + uploaded files check
# MAGIC
# MAGIC CSV upload Step 0 me already done hai, dobara upload nahi karna.
# MAGIC Ye cell sirf Auto Loader ke checkpoint/schema folders banata hai
# MAGIC (`landing/_pipeline_state/` ke andar, `raw_sales/` ke bahar), aur
# MAGIC dikhata hai ki teeno jagah files sahi uploaded hain ya nahi.

# COMMAND ----------

for folder in [CHECKPOINT_PATH, SCHEMA_LOCATION]:
    dbutils.fs.mkdirs(folder)
    print(f"Pipeline-state folder ready: {folder}")

print()
print("Uploaded files check (Step 0):")
for _dir, _expected in [
    (SOURCE_DIR, ["retail_store_sales.csv"]),
    (f"{LANDING_VOLUME}/{REFERENCE_FOLDER}",
     ["dim_customer.csv", "dim_product.csv"]),
    (f"{LANDING_VOLUME}/{TEST_FOLDER}",
     ["salestream_dq_quarantine_test.csv"]),
]:
    _names = sorted(f.name for f in dbutils.fs.ls(_dir))
    print(f"  {_dir}")
    print(f"    files: {_names}")
    for _name in _expected:
        assert _name in _names, (
            f"'{_name}' {_dir} me nahi mila. Catalog Explorer se usi "
            f"directory me upload karo, naam exact rakho."
        )
print("Upload check: PASS — sab CSV sahi directory me hain.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 5 — Source file validation (fail fast, before any load)
# MAGIC
# MAGIC Production rule: **validate the input before touching the target.**
# MAGIC Checks: file exists, size > 0, header matches the schema contract
# MAGIC exactly (schema-drift gate), file hash recorded for audit.
# MAGIC If the header changed, this cell fails loudly and nothing is loaded —
# MAGIC that is correct behaviour, not a bug.

# COMMAND ----------

# The schema contract: source column names exactly as in the CSV header,
# in order, mapped to Bronze snake_case names. Bronze stores every value
# as STRING (raw fidelity); typing happens in Silver.
SOURCE_COLUMNS = [
    ("Transaction ID", "txn_id"),
    ("Customer ID", "customer_id"),
    ("Category", "category"),
    ("Item", "item"),
    ("Price Per Unit", "price_per_unit"),
    ("Quantity", "quantity"),
    ("Total Spent", "total_spent"),
    ("Payment Method", "payment_method"),
    ("Location", "location"),
    ("Transaction Date", "transaction_date"),
    ("Discount Applied", "discount_applied"),
]
EXPECTED_HEADER = [src for src, _ in SOURCE_COLUMNS]
BRONZE_COLUMNS = [dst for _, dst in SOURCE_COLUMNS]

try:
    file_info = dbutils.fs.ls(SOURCE_PATH)
except Exception as exc:
    raise FileNotFoundError(
        f"Source file not found: {SOURCE_PATH}\n"
        f"Upload {SOURCE_FILE_NAME} to that exact Volume path "
        f"(Catalog Explorer -> {CATALOG} -> {BRONZE_SCHEMA} -> Volumes "
        f"-> landing -> {LANDING_FOLDER} -> Upload), then re-run this cell.\n"
        f"Original error: {exc}"
    ) from exc

source_file_size = file_info[0].size
print(f"Source file : {SOURCE_PATH}")
print(f"Size bytes  : {source_file_size:,}")
assert source_file_size > 0, "Source file is empty (0 bytes). Re-upload the CSV."

# Header / schema-drift gate: read only the first line.
header_line = spark.read.text(SOURCE_PATH).first()[0]
actual_header = [c.strip() for c in header_line.split(",")]
print(f"Expected header: {EXPECTED_HEADER}")
print(f"Actual header  : {actual_header}")

if actual_header != EXPECTED_HEADER:
    missing = [c for c in EXPECTED_HEADER if c not in actual_header]
    extra = [c for c in actual_header if c not in EXPECTED_HEADER]
    raise ValueError(
        "SCHEMA DRIFT DETECTED — load stopped before touching Bronze.\n"
        f"Missing columns: {missing}\n"
        f"Extra columns  : {extra}\n"
        "Fix the source file or update SOURCE_COLUMNS in this notebook "
        "through a reviewed change. Never silently load a drifted schema."
    )
print("Header check: PASS (no schema drift)")

# File hash for audit + duplicate-file detection. The file is ~1.2 MB, so
# hashing it directly is cheap. For very large files in real production,
# hash is usually taken from the source system's manifest instead.
try:
    sha256 = hashlib.sha256()
    with open(SOURCE_PATH, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            sha256.update(chunk)
    SOURCE_FILE_HASH = sha256.hexdigest()
except Exception as exc:
    SOURCE_FILE_HASH = None
    print(f"WARNING: could not hash source file ({exc}). Audit will record NULL hash.")

print(f"Source file SHA-256: {SOURCE_FILE_HASH}")

# Show everything currently in the landing folder (mentor evidence).
display(spark.createDataFrame(
    [(f.path, f.name, f.size) for f in dbutils.fs.ls(SOURCE_DIR)],
    ["path", "name", "size_bytes"],
))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 6 — Create Bronze + Audit tables (DDL, comments, properties)
# MAGIC
# MAGIC Table and column **comments** are part of production work: they show
# MAGIC in Catalog Explorer and are what Genie/BI users read later. Synthetic
# MAGIC vs real is declared here honestly — Bronze contains **no synthetic
# MAGIC columns**; every value is from the source file. Only the `_`-prefixed
# MAGIC ingestion metadata columns are added by the pipeline.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
    txn_id                          STRING COMMENT 'Source: Transaction ID. Raw value, not cleaned.',
    customer_id                     STRING COMMENT 'Source: Customer ID. Raw value.',
    category                        STRING COMMENT 'Source: Category. Raw value.',
    item                            STRING COMMENT 'Source: Item. Raw value. NULLs kept as received (1,213 in current file).',
    price_per_unit                  STRING COMMENT 'Source: Price Per Unit. STRING in Bronze on purpose; cast in Silver.',
    quantity                        STRING COMMENT 'Source: Quantity. STRING in Bronze; cast in Silver.',
    total_spent                     STRING COMMENT 'Source: Total Spent. STRING in Bronze; cast in Silver.',
    payment_method                  STRING COMMENT 'Source: Payment Method. Raw value.',
    location                        STRING COMMENT 'Source: Location (Online / In-store). Raw value.',
    transaction_date                STRING COMMENT 'Source: Transaction Date (yyyy-MM-dd text). Parsed to DATE in Silver.',
    discount_applied                STRING COMMENT 'Source: Discount Applied. True/False/blank kept exactly; blank means UNKNOWN, decided in Silver.',
    _rescued_data                   STRING COMMENT 'Auto Loader rescued data: values that did not fit the schema, kept as JSON evidence. NULL when row parsed cleanly.',
    _ingested_at                    TIMESTAMP COMMENT 'Pipeline metadata: when this row was loaded into Bronze (UTC).',
    _source_file                    STRING COMMENT 'Pipeline metadata: full Volume path of the source file.',
    _source_file_name               STRING COMMENT 'Pipeline metadata: source file name only.',
    _source_file_size               LONG COMMENT 'Pipeline metadata: source file size in bytes at load time.',
    _source_file_modification_time  TIMESTAMP COMMENT 'Pipeline metadata: source file modification time.',
    _batch_id                       STRING COMMENT 'Pipeline metadata: run/batch id that loaded this row. Trace row -> audit table.',
    _record_hash                    STRING COMMENT 'Pipeline metadata: SHA-256 of the 11 raw values. Duplicate detection in Silver/DQ.'
)
USING DELTA
COMMENT 'SaleStream Bronze raw_sales: retail_store_sales.csv exactly as received. Append-only, all STRING, dirty data kept (mentor rule: not 100% clean). No synthetic columns. Cleaning/enrichment happens in Silver.'
TBLPROPERTIES (
    'salestream.layer' = 'bronze',
    'salestream.source' = 'retail_store_sales.csv',
    'salestream.synthetic_columns' = 'none',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
)
""")
print(f"Bronze table ready: {BRONZE_TABLE}")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
    run_id              STRING COMMENT 'Unique id of this pipeline run.',
    batch_id            STRING COMMENT 'Batch id stamped on every Bronze row loaded by this run.',
    pipeline_name       STRING COMMENT 'Notebook/pipeline that ran.',
    layer               STRING COMMENT 'Medallion layer written (bronze).',
    source_file         STRING COMMENT 'Full Volume path of the source file.',
    source_file_hash    STRING COMMENT 'SHA-256 of the source file, for duplicate-file detection.',
    target_table        STRING COMMENT 'Table written by this run.',
    status              STRING COMMENT 'SUCCESS or FAILED.',
    rows_before         LONG COMMENT 'Target row count before this run.',
    rows_after          LONG COMMENT 'Target row count after this run.',
    rows_loaded         LONG COMMENT 'Rows added by this run (0 on idempotent re-run).',
    rescued_rows        LONG COMMENT 'Rows in this batch with non-NULL _rescued_data.',
    duplicate_txn_groups LONG COMMENT 'Duplicate txn_id groups found in Bronze after load (report only).',
    started_at          TIMESTAMP COMMENT 'Run start (UTC).',
    finished_at         TIMESTAMP COMMENT 'Run finish (UTC).',
    duration_seconds    DOUBLE COMMENT 'Run duration in seconds.',
    run_by              STRING COMMENT 'User/service that ran the pipeline.',
    error_message       STRING COMMENT 'Error detail when status = FAILED, else NULL.'
)
USING DELTA
COMMENT 'SaleStream Ops ingestion audit: one row per pipeline run, success or failure. Never delete audit rows.'
TBLPROPERTIES (
    'salestream.layer' = 'ops',
    'delta.autoOptimize.optimizeWrite' = 'true',
    'delta.autoOptimize.autoCompact' = 'true'
)
""")
print(f"Audit table ready: {AUDIT_TABLE}")

# Tags help governance/search in Catalog Explorer. Tagging must never
# break ingestion, so failures here are warnings, not errors.
for statement in [
    f"ALTER TABLE {BRONZE_TABLE} SET TAGS ('layer' = 'bronze', 'project' = 'salestream', 'pii' = 'none')",
    f"ALTER TABLE {AUDIT_TABLE} SET TAGS ('layer' = 'ops', 'project' = 'salestream')",
]:
    try:
        spark.sql(statement)
    except Exception as exc:
        print(f"WARNING: tag statement skipped ({exc})")

display(spark.sql(f"DESCRIBE TABLE EXTENDED {BRONZE_TABLE}"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 7 — Pre-load state (rows before, duplicate-file warning)
# MAGIC
# MAGIC Before loading, record the starting state. If this exact file hash
# MAGIC was already loaded successfully, say so clearly — Auto Loader's
# MAGIC checkpoint will then add 0 rows, which is the correct, provable
# MAGIC idempotent behaviour (not an error).

# COMMAND ----------

rows_before = spark.table(BRONZE_TABLE).count()
print(f"Bronze rows before this run: {rows_before:,}")

if SOURCE_FILE_HASH:
    prior = (
        spark.table(AUDIT_TABLE)
        .filter(
            (F.col("source_file_hash") == SOURCE_FILE_HASH)
            & (F.col("status") == "SUCCESS")
            & (F.col("target_table") == BRONZE_TABLE)
        )
        .count()
    )
    if prior > 0:
        print(
            f"NOTE: this exact file (same SHA-256) was already loaded "
            f"successfully {prior} time(s). Auto Loader checkpoint will "
            f"skip it and load 0 new rows. That is idempotency working."
        )
    else:
        print("This file hash has not been loaded before. Proceeding with load.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 8 — Auto Loader Bronze load (the actual ingestion)
# MAGIC
# MAGIC What happens here, line by line:
# MAGIC
# MAGIC - `format("cloudFiles")` = Auto Loader, Databricks' incremental file
# MAGIC   ingestion. It tracks processed files in the **checkpoint**.
# MAGIC - Explicit schema, all STRING: schema is a contract, not a guess.
# MAGIC   `inferSchema` is never used in production Bronze.
# MAGIC - `cloudFiles.schemaEvolutionMode = "rescue"`: unexpected new
# MAGIC   columns/values land in `_rescued_data` instead of crashing the
# MAGIC   load or being silently dropped.
# MAGIC - Metadata columns added: ingestion time, source file lineage,
# MAGIC   batch id, record hash.
# MAGIC - `trigger(availableNow=True)`: process all available files, then
# MAGIC   stop. This is the **only** streaming trigger style to use on
# MAGIC   Free Edition serverless compute.
# MAGIC - On failure, a `FAILED` audit row is written **before** the error is
# MAGIC   re-raised, so failures are visible in Ops, not only in notebook logs.
# MAGIC
# MAGIC **Re-run test:** run this cell again after success. Expected:
# MAGIC `Rows loaded this run: 0`. Checkpoint did its job.

# COMMAND ----------

# Explicit schema using SOURCE header names (Auto Loader maps CSV header
# names to schema fields), then renamed to snake_case in the select.
source_schema = StructType(
    [StructField(src, StringType(), True) for src, _ in SOURCE_COLUMNS]
)

# Record hash: NULL-safe (coalesce to a marker) so two rows that differ
# only by NULL-vs-empty do not collide, and field order is fixed.
hash_expr = F.sha2(
    F.concat_ws(
        "|",
        *[F.coalesce(F.col(f"`{src}`"), F.lit("<NULL>")) for src, _ in SOURCE_COLUMNS],
    ),
    256,
)

bronze_stream_df = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "csv")
    .option("cloudFiles.schemaLocation", SCHEMA_LOCATION)
    .option("cloudFiles.schemaEvolutionMode", "rescue")
    .option("cloudFiles.maxFilesPerTrigger", "10")
    .option("header", "true")
    .option("inferSchema", "false")
    .option("rescuedDataColumn", "_rescued_data")
    .option("multiLine", "false")
    .option("escape", '"')
    .schema(source_schema)
    .load(SOURCE_DIR)
    .select(
        *[F.col(f"`{src}`").alias(dst) for src, dst in SOURCE_COLUMNS],
        F.col("_rescued_data"),
        F.current_timestamp().alias("_ingested_at"),
        F.col("_metadata.file_path").alias("_source_file"),
        F.col("_metadata.file_name").alias("_source_file_name"),
        F.col("_metadata.file_size").alias("_source_file_size"),
        F.col("_metadata.file_modification_time").alias(
            "_source_file_modification_time"
        ),
        F.lit(BATCH_ID).alias("_batch_id"),
        hash_expr.alias("_record_hash"),
    )
)

load_started = time.time()
try:
    query = (
        bronze_stream_df.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(availableNow=True)
        .toTable(BRONZE_TABLE)
    )
    query.awaitTermination()

    progress = query.lastProgress
    if progress:
        print(f"Auto Loader last progress: {json.dumps(progress, default=str)[:1000]}")

except Exception as exc:
    # Audit the failure first, then fail loudly. A pipeline that hides
    # failures is worse than a pipeline that stops.
    finished = datetime.now(timezone.utc)
    failure_row = [(
        RUN_ID, BATCH_ID, PIPELINE_NAME, LAYER, SOURCE_PATH, SOURCE_FILE_HASH,
        BRONZE_TABLE, "FAILED", rows_before, rows_before, 0, None, None,
        RUN_STARTED_AT.replace(tzinfo=None), finished.replace(tzinfo=None),
        round(time.time() - load_started, 3), current_user, str(exc)[:4000],
    )]
    audit_schema = StructType([
        StructField("run_id", StringType()), StructField("batch_id", StringType()),
        StructField("pipeline_name", StringType()), StructField("layer", StringType()),
        StructField("source_file", StringType()), StructField("source_file_hash", StringType()),
        StructField("target_table", StringType()), StructField("status", StringType()),
        StructField("rows_before", LongType()), StructField("rows_after", LongType()),
        StructField("rows_loaded", LongType()), StructField("rescued_rows", LongType()),
        StructField("duplicate_txn_groups", LongType()),
        StructField("started_at", TimestampType()), StructField("finished_at", TimestampType()),
        StructField("duration_seconds", DoubleType()), StructField("run_by", StringType()),
        StructField("error_message", StringType()),
    ])
    try:
        spark.createDataFrame(failure_row, audit_schema).write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)
        print("FAILED audit row written to Ops.")
    except Exception as audit_exc:
        print(f"WARNING: could not write FAILED audit row: {audit_exc}")
    raise

rows_after = spark.table(BRONZE_TABLE).count()
rows_loaded = rows_after - rows_before
print(f"Bronze rows before : {rows_before:,}")
print(f"Bronze rows after  : {rows_after:,}")
print(f"Rows loaded this run: {rows_loaded:,}")
if rows_loaded == 0 and rows_before > 0:
    print("0 new rows = checkpoint recognised the file. Idempotency: PASS.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 9 — Bronze DQ report (report only, NO cleaning)
# MAGIC
# MAGIC Bronze does not fix data. It **measures** it, so Silver decisions are
# MAGIC based on evidence: nulls per column, duplicate transaction ids,
# MAGIC rescued rows, values that will fail type casting in Silver,
# MAGIC discount value distribution, distinct customers/items/categories,
# MAGIC date range. Expected values from offline profiling are compared as
# MAGIC `PASS / WARN` — WARN means "human, look at this", not auto-fail.

# COMMAND ----------

bronze_df = spark.table(BRONZE_TABLE)

# Null / blank counts per source column. Blank string and NULL are both
# counted: in CSV land they arrive differently and Silver must know.
null_exprs = [
    F.sum(
        F.when(F.col(c).isNull() | (F.trim(F.col(c)) == ""), 1).otherwise(0)
    ).alias(c)
    for c in BRONZE_COLUMNS
]
null_counts = bronze_df.agg(*null_exprs).collect()[0].asDict()
print("Null/blank counts per column (kept in Bronze, handled in Silver):")
for col_name in BRONZE_COLUMNS:
    print(f"  {col_name:<18} {null_counts[col_name]:>8,}")

rescued_rows = bronze_df.filter(F.col("_rescued_data").isNotNull()).count()
duplicate_txn_groups = (
    bronze_df.groupBy("txn_id").count().filter(F.col("count") > 1).count()
)
distinct_customers = bronze_df.select("customer_id").distinct().count()
distinct_items = bronze_df.filter(F.col("item").isNotNull()).select("item").distinct().count()
distinct_categories = bronze_df.select("category").distinct().count()
date_range = bronze_df.agg(
    F.min("transaction_date").alias("min_date"),
    F.max("transaction_date").alias("max_date"),
).collect()[0]

# Values that will fail casting in Silver (try_cast returns NULL instead
# of crashing). Counted here so Silver quarantine size is predictable.
bad_numeric = bronze_df.agg(
    F.sum(F.when(
        F.col("price_per_unit").isNotNull()
        & F.expr("try_cast(price_per_unit AS DOUBLE)").isNull(), 1
    ).otherwise(0)).alias("bad_price"),
    F.sum(F.when(
        F.col("quantity").isNotNull()
        & F.expr("try_cast(quantity AS DOUBLE)").isNull(), 1
    ).otherwise(0)).alias("bad_quantity"),
    F.sum(F.when(
        F.col("total_spent").isNotNull()
        & F.expr("try_cast(total_spent AS DOUBLE)").isNull(), 1
    ).otherwise(0)).alias("bad_total"),
    F.sum(F.when(
        F.col("transaction_date").isNotNull()
        & F.expr("try_cast(transaction_date AS DATE)").isNull(), 1
    ).otherwise(0)).alias("bad_date"),
).collect()[0].asDict()

print()
print(f"Total Bronze rows        : {rows_after:,}")
print(f"Rescued rows             : {rescued_rows:,}")
print(f"Duplicate txn_id groups  : {duplicate_txn_groups:,}")
print(f"Distinct customers       : {distinct_customers:,}")
print(f"Distinct items (non-null): {distinct_items:,}")
print(f"Distinct categories      : {distinct_categories:,}")
print(f"Transaction date range   : {date_range['min_date']} -> {date_range['max_date']}")
print(f"Bad numeric/date values  : {bad_numeric}")
print()
print("Discount Applied value distribution (blank = UNKNOWN, Silver decides):")
display(
    bronze_df.groupBy(
        F.coalesce(F.col("discount_applied"), F.lit("<NULL>")).alias("discount_applied")
    ).count().orderBy(F.desc("count"))
)


def _check(label: str, actual, expected) -> None:
    status = "PASS" if actual == expected else "WARN"
    print(f"[{status}] {label}: actual={actual:,} expected={expected:,}")


print()
print("Profile checks (WARN = investigate, not automatic failure):")
_check("Bronze row count", rows_after, EXPECTED_ROWS)
_check("Distinct customers", distinct_customers, EXPECTED_CUSTOMERS)
_check("Distinct items", distinct_items, EXPECTED_ITEMS)
_check("Distinct categories", distinct_categories, EXPECTED_CATEGORIES)
_check("Duplicate txn_id groups", duplicate_txn_groups, 0)
_check("Rescued rows", rescued_rows, 0)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 10 — Write SUCCESS audit row
# MAGIC
# MAGIC One audit row per run, success or failure. This table is the
# MAGIC pipeline's memory: who loaded what file, when, how many rows, and
# MAGIC whether it worked. Mentors and interviewers ask for exactly this.

# COMMAND ----------

finished_at = datetime.now(timezone.utc)
duration_seconds = round((finished_at - RUN_STARTED_AT).total_seconds(), 3)

audit_row = [(
    RUN_ID,
    BATCH_ID,
    PIPELINE_NAME,
    LAYER,
    SOURCE_PATH,
    SOURCE_FILE_HASH,
    BRONZE_TABLE,
    "SUCCESS",
    int(rows_before),
    int(rows_after),
    int(rows_loaded),
    int(rescued_rows),
    int(duplicate_txn_groups),
    RUN_STARTED_AT.replace(tzinfo=None),
    finished_at.replace(tzinfo=None),
    float(duration_seconds),
    current_user,
    None,
)]

audit_schema = StructType([
    StructField("run_id", StringType(), False),
    StructField("batch_id", StringType(), False),
    StructField("pipeline_name", StringType(), False),
    StructField("layer", StringType(), False),
    StructField("source_file", StringType(), False),
    StructField("source_file_hash", StringType(), True),
    StructField("target_table", StringType(), False),
    StructField("status", StringType(), False),
    StructField("rows_before", LongType(), False),
    StructField("rows_after", LongType(), False),
    StructField("rows_loaded", LongType(), False),
    StructField("rescued_rows", LongType(), True),
    StructField("duplicate_txn_groups", LongType(), True),
    StructField("started_at", TimestampType(), False),
    StructField("finished_at", TimestampType(), False),
    StructField("duration_seconds", DoubleType(), True),
    StructField("run_by", StringType(), True),
    StructField("error_message", StringType(), True),
])

spark.createDataFrame(audit_row, audit_schema).write.format("delta").mode("append").saveAsTable(AUDIT_TABLE)

print(f"Audit row written: run_id={RUN_ID} status=SUCCESS "
      f"rows_loaded={rows_loaded:,} duration={duration_seconds}s")
display(
    spark.table(AUDIT_TABLE)
    .orderBy(F.desc("started_at"))
    .limit(5)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 11 — Verification (prove it, don't just claim it)
# MAGIC
# MAGIC Sample rows with lineage columns, table history (Delta transaction
# MAGIC log), and a final count. Screenshot this cell + Cell 9 output for
# MAGIC the mentor: that is Step 1 evidence.

# COMMAND ----------

print(f"Final Bronze row count: {spark.table(BRONZE_TABLE).count():,}")
print(f"Rows from this batch  : "
      f"{bronze_df.filter(F.col('_batch_id') == BATCH_ID).count():,}")

display(
    bronze_df.select(
        "txn_id", "customer_id", "category", "item", "price_per_unit",
        "quantity", "total_spent", "payment_method", "location",
        "transaction_date", "discount_applied",
        "_ingested_at", "_source_file_name", "_batch_id",
    ).limit(10)
)

# Delta history: every write to Bronze is a versioned transaction.
# This is how you answer "what changed in this table, and when?"
display(spark.sql(f"DESCRIBE HISTORY {BRONZE_TABLE} LIMIT 5"))

# Small-table maintenance note: autoOptimize is already enabled in
# TBLPROPERTIES. Manual OPTIMIZE is safe to run occasionally; it compacts
# small files. It is NOT needed after every 12k-row load, and VACUUM must
# never be run casually (it deletes files needed for time travel).
# spark.sql(f"OPTIMIZE {BRONZE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Common errors and fixes
# MAGIC
# MAGIC | Error you see | Real cause | Fix |
# MAGIC |---|---|---|
# MAGIC | `FileNotFoundError: Source file not found` | CSV not uploaded, or uploaded to wrong folder/name | Catalog → salestream → salestream_bronze → Volumes → landing → `raw_sales` → Upload. Name must be exactly `retail_store_sales.csv`. Re-run Cell 5. |
# MAGIC | Cell 3 `AssertionError: Schema ... nahi mila` | Schema naam Step 0 se alag hai | Catalog Explorer me exact naam check karo: `salestream_bronze/silver/gold/ops`. Code naya schema nahi banayega — naam UI me sahi karo. |
# MAGIC | `SCHEMA DRIFT DETECTED` | CSV header changed (Excel re-save, renamed column) | Upload the original CSV. If the change is genuine, update `SOURCE_COLUMNS` deliberately and note it for the mentor. |
# MAGIC | Streaming trigger error / `INFINITE_STREAMING_TRIGGER_NOT_SUPPORTED` | Someone removed `trigger(availableNow=True)` | Restore it. Serverless/Free Edition supports `availableNow`, not continuous triggers. |
# MAGIC | Re-run loaded duplicates | Checkpoint folder was deleted, or a renamed copy of the file was uploaded | Never delete `landing/_pipeline_state/bronze_raw_sales/checkpoint/`. Auto Loader tracks files by path; a renamed copy is a new file by design. |
# MAGIC | Table exists but 0 rows after load | File uploaded after load cell ran, or wrong `SOURCE_DIR` | Check Cell 5 file listing, confirm path, re-run Cell 8. |
# MAGIC | `_rescued_data` has rows | Some values did not fit the schema | Good — evidence kept, not dropped. Inspect them; Silver step will quarantine/decide. |
# MAGIC
# MAGIC ## Step 1 done — checklist
# MAGIC
# MAGIC - [ ] Step 0 structure validated: `salestream` catalog, `salestream_bronze/silver/gold/ops` schemas, `landing` Volume
# MAGIC - [ ] `retail_store_sales.csv` already uploaded: `/Volumes/salestream/salestream_bronze/landing/raw_sales/`
# MAGIC - [ ] Bronze table loaded: **12,575 rows**, all STRING, dirty data kept
# MAGIC - [ ] DQ report reviewed (nulls, duplicates, rescued rows)
# MAGIC - [ ] Audit row `SUCCESS` visible in `salestream.salestream_ops.ingestion_audit`
# MAGIC - [ ] Re-run of Cell 8 loaded **0 new rows** (idempotency proven)
# MAGIC - [ ] Screenshots saved: Cell 9 DQ output + Cell 11 verification
# MAGIC
# MAGIC ## Next step preview (NOT in this notebook)
# MAGIC
# MAGIC **Step 2 — Silver layer only:** read Bronze, cast types safely
# MAGIC (`try_cast`), standardise discount (`True/False/blank` →
# MAGIC `APPLIED/NOT_APPLIED/UNKNOWN`), quarantine bad rows with reason
# MAGIC codes, join `dim_customer`/`dim_product`, add declared synthetic
# MAGIC columns deterministically, MERGE idempotently. One layer at a time,
# MAGIC same production standard as this notebook.