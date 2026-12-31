# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC ## Cell 1 — Config 
# MAGIC
# MAGIC Production rule: catalog, schema, table, path — sab config me, code ke
# MAGIC beech me hardcode nahi. Kal environment badle to sirf ye cell badlega.

# COMMAND ----------

import uuid
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# --- Actual Databricks structure (Step 0 me banaya, screenshot-verified) ---
CATALOG = "salestream"
BRONZE_SCHEMA = "salestream_bronze"
SILVER_SCHEMA = "salestream_silver"
GOLD_SCHEMA = "salestream_gold"      # is file me use nahi hoga, sirf record
OPS_SCHEMA = "salestream_ops"

BRONZE_TABLE = f"{CATALOG}.{BRONZE_SCHEMA}.raw_sales"
SILVER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.sales_enriched"
QUARANTINE_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.quarantine_sales"
DIM_CUSTOMER_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.dim_customer"
DIM_PRODUCT_TABLE = f"{CATALOG}.{SILVER_SCHEMA}.dim_product"
AUDIT_TABLE = f"{CATALOG}.{OPS_SCHEMA}.silver_run_audit"

LANDING_VOLUME = f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/landing"
DIM_CUSTOMER_PATH = f"{LANDING_VOLUME}/reference_dims/dim_customer.csv"
DIM_PRODUCT_PATH = f"{LANDING_VOLUME}/reference_dims/dim_product.csv"

PIPELINE_NAME = "salestream_silver_enrichment"
RUN_ID = str(uuid.uuid4())
STARTED_AT = datetime.now(timezone.utc)

# Expected profile (raw CSV se verified 2026-12-30) — DQ report inse compare karega
EXPECTED = {
    "bronze_rows": 12575,
    "clean_rows": 11362,
    "quarantine_rows": 1213,
    "discount_applied": 3801,
    "discount_not_applied": 3778,
    "discount_unknown": 3783,
    "dim_customer_rows": 25,
    "dim_product_rows": 200,
}

print(f"Pipeline : {PIPELINE_NAME}")
print(f"Run ID   : {RUN_ID}")
print(f"Started  : {STARTED_AT.isoformat()}")
print(f"Bronze   : {BRONZE_TABLE}")
print(f"Silver   : {SILVER_TABLE}")
print(f"Quarantine: {QUARANTINE_TABLE}")
print(f"Dims     : {DIM_CUSTOMER_PATH}")
print(f"           {DIM_PRODUCT_PATH}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 2 — Validate input (fail fast, target ko chhune se pehle)
# MAGIC
# MAGIC Production rule Bronze jaisa hi: **pehle input check, phir kaam.**
# MAGIC Bronze table nahi hai ya dim CSV upload nahi hua to ye cell clear
# MAGIC error dekar ruk jayega — aadha Silver nahi banega.

# COMMAND ----------

# Bronze table exists?
try:
    bronze_count = spark.table(BRONZE_TABLE).count()
except Exception as exc:
    raise RuntimeError(
        f"Bronze table nahi mila: {BRONZE_TABLE}\n"
        "Pehle Bronze notebook (01_bronze_csv_load.py) run karo, "
        "12,575 rows load hone chahiye. Phir ye notebook chalao.\n"
        f"Original error: {exc}"
    ) from exc

print(f"Bronze rows: {bronze_count:,}")
assert bronze_count > 0, "Bronze table khali hai — pehle Bronze load karo."

# Dim files exist?
for path in (DIM_CUSTOMER_PATH, DIM_PRODUCT_PATH):
    try:
        info = dbutils.fs.ls(path)
    except Exception as exc:
        raise FileNotFoundError(
            f"Dim file nahi mili: {path}\n"
            "Catalog -> salestream -> salestream_bronze -> Volumes -> landing "
            "-> reference_dims -> Upload. Naam exact rakho.\n"
            f"Original error: {exc}"
        ) from exc
    print(f"File OK: {path} ({info[0].size:,} bytes)")

print("Input validation: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 3 — Dim tables banao + load karo (MERGE upsert)
# MAGIC
# MAGIC `dim_customer` (25) aur `dim_product` (200) reference data hai —
# MAGIC customer ka state/segment, product ka cost/margin. Ye columns raw CSV
# MAGIC me missing the, isiliye synthetic dims banaye gaye — **declared synthetic**,
# MAGIC real claim nahi.
# MAGIC
# MAGIC MERGE upsert matlab: dobara run karo to duplicate nahi, nayi row aaye
# MAGIC to add, purani row badle to update. Idempotent.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DIM_CUSTOMER_TABLE} (
    customer_id         STRING COMMENT 'Customer key, e.g. CUST_01. Joins to sales customer_id.',
    state               STRING COMMENT 'SYNTHETIC: customer state (raw CSV me missing tha).',
    city                STRING COMMENT 'SYNTHETIC: customer city.',
    customer_segment    STRING COMMENT 'SYNTHETIC: Retail / Repeat / Premium type segment.',
    acquisition_channel STRING COMMENT 'SYNTHETIC: Referral / Organic Search type channel.',
    _loaded_at          TIMESTAMP COMMENT 'Pipeline metadata: dim load time (UTC).'
)
USING DELTA
COMMENT 'SaleStream Silver dim_customer: synthetic reference dimension (mentor-approved synthetic). 25 customers.'
TBLPROPERTIES ('salestream.layer' = 'silver', 'salestream.synthetic_columns' = 'state,city,customer_segment,acquisition_channel')
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {DIM_PRODUCT_TABLE} (
    product_id        STRING COMMENT 'Product key = raw Item value, e.g. Item_10_PAT.',
    product_name      STRING COMMENT 'SYNTHETIC: readable product name, e.g. Cinnamon Roll.',
    category          STRING COMMENT 'Product category, raw CSV category se match karta hai.',
    list_price        DOUBLE COMMENT 'SYNTHETIC: catalogue price. Price impute karne me use hota hai flag ke saath.',
    unit_cost         DOUBLE COMMENT 'SYNTHETIC: per-unit cost. Profit calculation ke liye.',
    target_margin_pct DOUBLE COMMENT 'SYNTHETIC: target margin percent.',
    _loaded_at        TIMESTAMP COMMENT 'Pipeline metadata: dim load time (UTC).'
)
USING DELTA
COMMENT 'SaleStream Silver dim_product: synthetic reference dimension (mentor-approved synthetic). 200 products.'
TBLPROPERTIES ('salestream.layer' = 'silver', 'salestream.synthetic_columns' = 'product_name,list_price,unit_cost,target_margin_pct')
""")
print("Dim tables ready")

# Read dim CSVs with explicit schema — header par bharosa nahi, contract hai.
dim_customer_src = (
    spark.read.option("header", True)
    .csv(DIM_CUSTOMER_PATH)
    .select(
        F.trim("customer_id").alias("customer_id"),
        F.trim("state").alias("state"),
        F.trim("city").alias("city"),
        F.trim("customer_segment").alias("customer_segment"),
        F.trim("acquisition_channel").alias("acquisition_channel"),
        F.current_timestamp().alias("_loaded_at"),
    )
    .filter(F.col("customer_id").isNotNull())
)
dim_product_src = (
    spark.read.option("header", True)
    .csv(DIM_PRODUCT_PATH)
    .select(
        F.trim("product_id").alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.trim("category").alias("category"),
        F.expr("try_cast(list_price as double)").alias("list_price"),
        F.expr("try_cast(unit_cost as double)").alias("unit_cost"),
        F.expr("try_cast(target_margin_pct as double)").alias("target_margin_pct"),
        F.current_timestamp().alias("_loaded_at"),
    )
    .filter(F.col("product_id").isNotNull())
)

dim_customer_src.createOrReplaceTempView("dim_customer_src")
dim_product_src.createOrReplaceTempView("dim_product_src")

spark.sql(f"""
MERGE INTO {DIM_CUSTOMER_TABLE} AS t
USING dim_customer_src AS s
ON t.customer_id = s.customer_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
spark.sql(f"""
MERGE INTO {DIM_PRODUCT_TABLE} AS t
USING dim_product_src AS s
ON t.product_id = s.product_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

print(f"dim_customer rows: {spark.table(DIM_CUSTOMER_TABLE).count():,} (expected {EXPECTED['dim_customer_rows']})")
print(f"dim_product rows : {spark.table(DIM_PRODUCT_TABLE).count():,} (expected {EXPECTED['dim_product_rows']})")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 4 — Bronze padho, dedupe karo, type fix karo
# MAGIC
# MAGIC - Bronze me sab STRING hai (raw fidelity). Silver me type fix hota hai:
# MAGIC   price/total number, quantity integer, date DATE.
# MAGIC - `try_cast` use kiya hai — galat value par crash nahi, NULL aayega
# MAGIC   aur DQ rule use quarantine bhejega.
# MAGIC - Dedupe `txn_id` par, latest `_ingested_at` wala row rakha.
# MAGIC   Bronze me duplicate 0 mile the, phir bhi rule hai — kal Replay step
# MAGIC   me same order dobara aayega to yehi rule bachayega.

# COMMAND ----------

bronze_df = spark.table(BRONZE_TABLE)

# Dedupe: ek txn_id = ek row, sabse latest ingestion wala.
dedupe_window = Window.partitionBy("txn_id").orderBy(F.col("_ingested_at").desc())
deduped_df = (
    bronze_df.withColumn("_rn", F.row_number().over(dedupe_window))
    .filter(F.col("_rn") == 1)
    .drop("_rn")
)

bronze_rows = bronze_df.count()
deduped_rows = deduped_df.count()
print(f"Bronze rows : {bronze_rows:,}")
print(f"After dedupe: {deduped_rows:,} (duplicates removed: {bronze_rows - deduped_rows:,})")

# Type fix + trim. Blank string ko NULL samjho — '' number nahi hota.
def clean_str(col):
    return F.when(F.trim(F.col(col)) == "", None).otherwise(F.trim(F.col(col)))

typed_df = deduped_df.select(
    clean_str("txn_id").alias("txn_id"),
    clean_str("customer_id").alias("customer_id"),
    clean_str("category").alias("category"),
    clean_str("item").alias("item"),
    F.expr("try_cast(nullif(trim(price_per_unit), '') as double)").alias("price_per_unit"),
    F.expr("try_cast(nullif(trim(quantity), '') as double)").alias("quantity_raw"),
    F.expr("try_cast(nullif(trim(total_spent), '') as double)").alias("total_spent"),
    clean_str("payment_method").alias("payment_method"),
    clean_str("location").alias("location"),
    F.expr("try_to_date(nullif(trim(transaction_date), ''), 'yyyy-MM-dd')").alias("transaction_date"),
    clean_str("discount_applied").alias("discount_applied_raw"),
    F.col("_rescued_data"),
    F.col("_ingested_at").alias("_bronze_ingested_at"),
    F.col("_batch_id").alias("_bronze_batch_id"),
    F.col("_record_hash"),
    # Raw JSON evidence — quarantine row ke saath jayega, mentor ko dikhane ke liye
    F.to_json(F.struct(
        "txn_id", "customer_id", "category", "item", "price_per_unit",
        "quantity", "total_spent", "payment_method", "location",
        "transaction_date", "discount_applied",
    )).alias("_raw_json"),
).withColumn(
    "quantity",
    F.when(F.col("quantity_raw").isNotNull(), F.col("quantity_raw").cast("int")),
)

display(typed_df.limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 5 — DQ rules: clean ya quarantine, reason ke saath
# MAGIC
# MAGIC **Mentor rule yahan apply hota hai: 100% clean nahi dikhana.**
# MAGIC Jo row sach me kharab hai wo quarantine jayegi, reason code ke saath.
# MAGIC Jo repair ho sakti hai sirf wahi repair hogi, flag ke saath:
# MAGIC - `total_spent` missing lekin price × quantity hai -> total bharo,
# MAGIC   `is_imputed_total = true`
# MAGIC - `price_per_unit` missing lekin item hai -> dim list_price bharo,
# MAGIC   `is_imputed_price = true`
# MAGIC
# MAGIC Expected result is file par: clean **11,362** + quarantine **1,213**.
# MAGIC (Item null 1,213 rows — unme price/qty bhi null hai, repair possible
# MAGIC nahi, isiliye quarantine hi sahi hai.)

# COMMAND ----------

dim_product_df = spark.table(DIM_PRODUCT_TABLE).select(
    F.col("product_id").alias("_dim_product_id"),
    F.col("list_price").alias("_dim_list_price"),
)

# Repair attempt pehle, phir DQ judgement — order important hai.
repaired_df = (
    typed_df.join(dim_product_df, typed_df["item"] == dim_product_df["_dim_product_id"], "left")
    .withColumn(
        "is_imputed_price",
        F.col("price_per_unit").isNull() & F.col("_dim_list_price").isNotNull(),
    )
    .withColumn(
        "price_per_unit",
        F.coalesce(F.col("price_per_unit"), F.col("_dim_list_price")),
    )
    .withColumn(
        "is_imputed_total",
        F.col("total_spent").isNull()
        & F.col("price_per_unit").isNotNull()
        & F.col("quantity").isNotNull(),
    )
    .withColumn(
        "total_spent",
        F.coalesce(
            F.col("total_spent"),
            F.round(F.col("price_per_unit") * F.col("quantity"), 2),
        ),
    )
    .drop("_dim_product_id", "_dim_list_price")
)

# DQ reason codes — ek row ke multiple reason ho sakte hain, sab likhe jayenge.
reason_expr = F.concat_ws(
    ";",
    F.when(F.col("txn_id").isNull(), F.lit("NULL_TXN_ID")),
    F.when(F.col("item").isNull(), F.lit("NULL_ITEM")),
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
    F.when(F.col("_rescued_data").isNotNull(), F.lit("RESCUED_DATA")),
)

judged_df = repaired_df.withColumn("dq_reason", reason_expr)
clean_df = judged_df.filter(F.col("dq_reason") == "")
quarantine_df = judged_df.filter(F.col("dq_reason") != "")

clean_count = clean_df.count()
quarantine_count = quarantine_df.count()
print(f"Clean rows     : {clean_count:,} (expected {EXPECTED['clean_rows']:,})")
print(f"Quarantine rows: {quarantine_count:,} (expected {EXPECTED['quarantine_rows']:,})")
print(f"Total          : {clean_count + quarantine_count:,} = Bronze {bronze_rows:,}")
print()
print("Quarantine reasons:")
display(
    quarantine_df.groupBy("dq_reason").count().orderBy(F.col("count").desc())
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 6 — Enrichment: dims join + synthetic columns (declared)
# MAGIC
# MAGIC Raw CSV me ye columns missing the, project ke liye chahiye:
# MAGIC `event_time`, payment status, discount rate, fulfillment, state/segment,
# MAGIC product cost. Mentor ne synthetic allow kiya hai — isiliye har synthetic
# MAGIC column **declared** hai, aur generation **deterministic** hai:
# MAGIC `hash(txn_id)` se banta hai, matlab dobara run karo to wahi value,
# MAGIC random nahi. Ye production rule hai — re-run par data badalna nahi chahiye.
# MAGIC
# MAGIC Discount rule dobara: blank = `UNKNOWN`, rate **0**. Discount invent
# MAGIC nahi kiya gaya. Sirf `APPLIED` rows par synthetic rate 5–20% hai.

# COMMAND ----------

def hash_bucket(salt):
    """Deterministic 0.0000–0.9999 bucket from txn_id + salt. Re-run safe."""
    return F.pmod(F.hash(F.concat(F.col("txn_id"), F.lit(salt))), F.lit(10000)) / 10000.0

dim_customer_df = spark.table(DIM_CUSTOMER_TABLE).select(
    F.col("customer_id").alias("_dim_customer_id"),
    "state", "city", "customer_segment", "acquisition_channel",
)
dim_product_full = spark.table(DIM_PRODUCT_TABLE).select(
    F.col("product_id").alias("_dim_product_id"),
    "product_name", "list_price", "unit_cost", "target_margin_pct",
)

enriched_df = (
    clean_df
    .join(dim_customer_df, clean_df["customer_id"] == dim_customer_df["_dim_customer_id"], "left")
    .join(dim_product_full, clean_df["item"] == dim_product_full["_dim_product_id"], "left")
    # Dim match flags — match na mile to row rakho, flag false. Row delete nahi.
    .withColumn("customer_dim_match", F.col("_dim_customer_id").isNotNull())
    .withColumn("product_dim_match", F.col("_dim_product_id").isNotNull())
    .withColumn("product_id", F.col("item"))
    # Discount: True=APPLIED, False=NOT_APPLIED, blank=UNKNOWN (rate 0, invent nahi)
    .withColumn(
        "discount_status",
        F.when(F.lower(F.col("discount_applied_raw")) == "true", F.lit("APPLIED"))
        .when(F.lower(F.col("discount_applied_raw")) == "false", F.lit("NOT_APPLIED"))
        .otherwise(F.lit("UNKNOWN")),
    )
    .withColumn(
        "discount_rate",
        F.when(
            F.col("discount_status") == "APPLIED",
            F.round(0.05 + hash_bucket("|discount") * 0.15, 4),  # SYNTHETIC 5-20%
        ).otherwise(F.lit(0.0)),
    )
    # Money maths — gross real hai (price x qty), discount/net synthetic rate par
    .withColumn("gross_amount", F.round(F.col("price_per_unit") * F.col("quantity"), 2))
    .withColumn("discount_amount", F.round(F.col("gross_amount") * F.col("discount_rate"), 2))
    .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
    .withColumn("estimated_cogs", F.round(F.col("unit_cost") * F.col("quantity"), 2))
    .withColumn("estimated_profit", F.round(F.col("net_amount") - F.col("estimated_cogs"), 2))
    .withColumn(
        "profit_margin_pct",
        F.when(F.col("net_amount") > 0,
               F.round(F.col("estimated_profit") / F.col("net_amount") * 100, 2)),
    )
    # SYNTHETIC event_time: transaction_date + din ke andar ka time (08:00-22:00).
    # Replay/streaming step isi column par orders ko time order me bhejega.
    # NOTE: DATE par seconds/microseconds wala interval add nahi hota
    # (INVALID_INTERVAL_WITH_MICROSECONDS_ADDITION) — pehle TIMESTAMP cast karo.
    .withColumn(
        "event_time",
        F.expr("CAST(transaction_date AS TIMESTAMP) + make_interval(0, 0, 0, 0, 0, 0, "
               "28800 + pmod(hash(concat(txn_id, '|event')), 50400))"),
    )
    .withColumn("event_hour", F.hour("event_time"))
    .withColumn("is_weekend", F.dayofweek("transaction_date").isin(1, 7))
    # SYNTHETIC payment outcome: ~90% PAID, ~6% FAILED, ~4% REFUNDED
    .withColumn(
        "payment_status",
        F.when(hash_bucket("|payment") < 0.90, F.lit("PAID"))
        .when(hash_bucket("|payment") < 0.96, F.lit("FAILED"))
        .otherwise(F.lit("REFUNDED")),
    )
    .withColumn(
        "payment_gateway",
        F.when(F.col("payment_method") == "Digital Wallet", F.lit("UPI Instant"))
        .when(F.col("payment_method") == "Credit Card", F.lit("Card Gateway"))
        .when(F.col("payment_method") == "Debit Card", F.lit("Card Gateway"))
        .when(F.col("payment_method") == "Cash", F.lit("Cash Counter"))
        .otherwise(F.lit("Other Gateway")),
    )
    # SYNTHETIC fulfillment: location ke hisaab se
    .withColumn(
        "fulfillment_mode",
        F.when(
            F.col("location") == "In-store",
            F.when(hash_bucket("|fulfill") < 0.85,
                   F.lit("In-Store Checkout")).otherwise(F.lit("Click & Collect")),
        ).otherwise(
            F.when(hash_bucket("|fulfill") < 0.70,
                   F.lit("Standard Shipping")).otherwise(F.lit("Express Delivery")),
        ),
    )
    .withColumn("_silver_run_id", F.lit(RUN_ID))
    .withColumn("_silver_processed_at", F.current_timestamp())
)

silver_source_df = enriched_df.select(
    "txn_id", "customer_id", "category", "product_id", "product_name",
    "price_per_unit", "quantity", "total_spent", "gross_amount",
    "discount_status", "discount_rate", "discount_amount", "net_amount",
    "unit_cost", "estimated_cogs", "estimated_profit", "profit_margin_pct",
    "target_margin_pct", "payment_method", "payment_status", "payment_gateway",
    "location", "fulfillment_mode", "transaction_date", "event_time",
    "event_hour", "is_weekend", "state", "city", "customer_segment",
    "acquisition_channel", "customer_dim_match", "product_dim_match",
    "is_imputed_price", "is_imputed_total",
    "_bronze_ingested_at", "_bronze_batch_id", "_record_hash",
    "_silver_run_id", "_silver_processed_at",
)

quarantine_source_df = quarantine_df.select(
    "txn_id", "customer_id", "category", "item",
    "price_per_unit", "quantity", "total_spent", "payment_method",
    "location", "transaction_date", "discount_applied_raw",
    F.col("dq_reason").alias("quarantine_reason"),
    F.col("_raw_json").alias("raw_json"),
    F.col("_rescued_data"),
    "_bronze_ingested_at", "_bronze_batch_id", "_record_hash",
    F.lit(RUN_ID).alias("_silver_run_id"),
    F.current_timestamp().alias("_silver_processed_at"),
)

print(f"Silver source rows    : {silver_source_df.count():,}")
print(f"Quarantine source rows: {quarantine_source_df.count():,}")
display(silver_source_df.limit(5))


# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 7 — Silver + Quarantine tables banao (DDL, comments)
# MAGIC
# MAGIC Column comments me synthetic vs real declared hai — Catalog Explorer
# MAGIC me dikhega, Genie/BI user wahi padhega. Ye governance hai.

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER_TABLE} (
    txn_id              STRING COMMENT 'Order key. MERGE key — ek txn_id, ek row.',
    customer_id         STRING COMMENT 'Customer key from raw data.',
    category            STRING COMMENT 'Product category from raw data.',
    product_id          STRING COMMENT 'Product key = raw Item value.',
    product_name        STRING COMMENT 'SYNTHETIC: readable name from dim_product.',
    price_per_unit      DOUBLE COMMENT 'Typed price. Imputed ho to is_imputed_price true.',
    quantity            INT COMMENT 'Typed quantity.',
    total_spent         DOUBLE COMMENT 'Typed total. Imputed ho to is_imputed_total true.',
    gross_amount        DOUBLE COMMENT 'price_per_unit x quantity, before discount.',
    discount_status     STRING COMMENT 'APPLIED / NOT_APPLIED / UNKNOWN. Blank raw = UNKNOWN, guess nahi.',
    discount_rate       DOUBLE COMMENT 'SYNTHETIC: 5-20% sirf APPLIED par, deterministic hash(txn_id). UNKNOWN/NOT_APPLIED = 0.',
    discount_amount     DOUBLE COMMENT 'gross_amount x discount_rate.',
    net_amount          DOUBLE COMMENT 'gross_amount - discount_amount.',
    unit_cost           DOUBLE COMMENT 'SYNTHETIC: per-unit cost from dim_product.',
    estimated_cogs      DOUBLE COMMENT 'unit_cost x quantity.',
    estimated_profit    DOUBLE COMMENT 'net_amount - estimated_cogs.',
    profit_margin_pct   DOUBLE COMMENT 'estimated_profit / net_amount x 100.',
    target_margin_pct   DOUBLE COMMENT 'SYNTHETIC: target margin from dim_product.',
    payment_method      STRING COMMENT 'Payment method from raw data.',
    payment_status      STRING COMMENT 'SYNTHETIC: PAID/FAILED/REFUNDED, deterministic hash(txn_id).',
    payment_gateway     STRING COMMENT 'SYNTHETIC: gateway mapped from payment_method.',
    location            STRING COMMENT 'Online / In-store from raw data.',
    fulfillment_mode    STRING COMMENT 'SYNTHETIC: delivery/checkout mode from location + hash.',
    transaction_date    DATE COMMENT 'Typed order date.',
    event_time          TIMESTAMP COMMENT 'SYNTHETIC: date + time-of-day. Streaming Replay step isi par chalega.',
    event_hour          INT COMMENT 'Hour of event_time, 8-21.',
    is_weekend          BOOLEAN COMMENT 'Saturday/Sunday flag from transaction_date.',
    state               STRING COMMENT 'SYNTHETIC: customer state from dim_customer.',
    city                STRING COMMENT 'SYNTHETIC: customer city from dim_customer.',
    customer_segment    STRING COMMENT 'SYNTHETIC: segment from dim_customer.',
    acquisition_channel STRING COMMENT 'SYNTHETIC: channel from dim_customer.',
    customer_dim_match  BOOLEAN COMMENT 'dim_customer join match hua ya nahi. False par row rakhi gayi hai.',
    product_dim_match   BOOLEAN COMMENT 'dim_product join match hua ya nahi.',
    is_imputed_price    BOOLEAN COMMENT 'True agar price dim list_price se bhara gaya.',
    is_imputed_total    BOOLEAN COMMENT 'True agar total price x quantity se bhara gaya.',
    _bronze_ingested_at TIMESTAMP COMMENT 'Lineage: Bronze ingestion time.',
    _bronze_batch_id    STRING COMMENT 'Lineage: Bronze batch id.',
    _record_hash        STRING COMMENT 'Lineage: Bronze SHA-256 record hash.',
    _silver_run_id      STRING COMMENT 'Pipeline metadata: Silver run id, audit table se trace.',
    _silver_processed_at TIMESTAMP COMMENT 'Pipeline metadata: Silver processing time (UTC).'
)
USING DELTA
COMMENT 'SaleStream Silver sales_enriched: cleaned, typed, deduped, dim-enriched sales. Synthetic columns declared in column comments (mentor-approved). Quarantine rows alag table me hain — ye table 100% clean claim nahi karti, reconciliation DQ report me hai.'
TBLPROPERTIES ('salestream.layer' = 'silver', 'salestream.synthetic_columns' = 'product_name,discount_rate,payment_status,payment_gateway,fulfillment_mode,event_time,state,city,customer_segment,acquisition_channel,unit_cost,target_margin_pct')
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {QUARANTINE_TABLE} (
    txn_id              STRING COMMENT 'Order key of quarantined row.',
    customer_id         STRING COMMENT 'Raw customer id, typed where possible.',
    category            STRING COMMENT 'Raw category.',
    item                STRING COMMENT 'Raw item. NULL_ITEM rows me NULL hoga — yehi sach hai.',
    price_per_unit      DOUBLE COMMENT 'Typed price, NULL agar missing/invalid.',
    quantity            INT COMMENT 'Typed quantity, NULL agar missing/invalid.',
    total_spent         DOUBLE COMMENT 'Typed total, NULL agar missing/invalid.',
    payment_method      STRING COMMENT 'Raw payment method.',
    location            STRING COMMENT 'Raw location.',
    transaction_date    DATE COMMENT 'Typed date, NULL agar invalid.',
    discount_applied_raw STRING COMMENT 'Raw discount value True/False/blank.',
    quarantine_reason   STRING COMMENT 'DQ reason codes, semicolon separated. E.g. NULL_ITEM;NULL_PRICE.',
    raw_json            STRING COMMENT 'Poora raw Bronze row JSON me — evidence, kuch chhupaya nahi.',
    _rescued_data       STRING COMMENT 'Auto Loader rescued data agar tha.',
    _bronze_ingested_at TIMESTAMP COMMENT 'Lineage: Bronze ingestion time.',
    _bronze_batch_id    STRING COMMENT 'Lineage: Bronze batch id.',
    _record_hash        STRING COMMENT 'Lineage: Bronze record hash. MERGE key ka hissa.',
    _silver_run_id      STRING COMMENT 'Pipeline metadata: Silver run id.',
    _silver_processed_at TIMESTAMP COMMENT 'Pipeline metadata: Silver processing time (UTC).'
)
USING DELTA
COMMENT 'SaleStream Silver quarantine_sales: DQ-failed rows with reason codes and raw JSON evidence. Delete nahi hote — mentor rule: not 100% clean, dirty data dikhao.'
TBLPROPERTIES ('salestream.layer' = 'silver', 'salestream.table_type' = 'quarantine')
""")
print(f"Silver table ready    : {SILVER_TABLE}")
print(f"Quarantine table ready: {QUARANTINE_TABLE}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 8 — MERGE INTO Silver + Quarantine (idempotent write)
# MAGIC
# MAGIC Ye streaming-ready hone ka proof hai: **dobara run karo, duplicate
# MAGIC nahi hoga.** MERGE `txn_id` par match karta hai — row hai to update,
# MAGIC nahi hai to insert. Kal Replay step chhote batches bhejega, yehi
# MAGIC MERGE har batch ko safely apply karega.

# COMMAND ----------

silver_before = spark.table(SILVER_TABLE).count()
quarantine_before = spark.table(QUARANTINE_TABLE).count()
print(f"Silver rows before    : {silver_before:,}")
print(f"Quarantine rows before: {quarantine_before:,}")

silver_source_df.createOrReplaceTempView("silver_source")
quarantine_source_df.createOrReplaceTempView("quarantine_source")

spark.sql(f"""
MERGE INTO {SILVER_TABLE} AS t
USING silver_source AS s
ON t.txn_id = s.txn_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
spark.sql(f"""
MERGE INTO {QUARANTINE_TABLE} AS t
USING quarantine_source AS s
ON t.txn_id = s.txn_id AND t._record_hash = s._record_hash
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")

silver_after = spark.table(SILVER_TABLE).count()
quarantine_after = spark.table(QUARANTINE_TABLE).count()
print(f"Silver rows after     : {silver_after:,} (new: {silver_after - silver_before:,})")
print(f"Quarantine rows after : {quarantine_after:,} (new: {quarantine_after - quarantine_before:,})")
print("Re-run par new = 0 aana chahiye — yehi idempotency proof hai.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 9 — Audit row (Ops)
# MAGIC
# MAGIC Har run ka ek audit record — success ho ya fail. Bronze audit se alag
# MAGIC table hai kyunki Silver ke counts alag hain (clean/quarantine).

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {AUDIT_TABLE} (
    run_id           STRING COMMENT 'Unique Silver run id.',
    pipeline_name    STRING COMMENT 'Notebook/pipeline that ran.',
    layer            STRING COMMENT 'Medallion layer written (silver).',
    source_table     STRING COMMENT 'Bronze table read by this run.',
    target_table     STRING COMMENT 'Silver clean table written.',
    quarantine_table STRING COMMENT 'Quarantine table written.',
    status           STRING COMMENT 'SUCCESS or FAILED.',
    bronze_rows      LONG COMMENT 'Bronze rows read.',
    clean_rows       LONG COMMENT 'Clean rows after DQ.',
    quarantine_rows  LONG COMMENT 'Quarantined rows after DQ.',
    silver_rows_after LONG COMMENT 'Silver table total after MERGE.',
    started_at       TIMESTAMP COMMENT 'Run start (UTC).',
    finished_at      TIMESTAMP COMMENT 'Run finish (UTC).',
    run_by           STRING COMMENT 'User/service that ran the pipeline.'
)
USING DELTA
COMMENT 'SaleStream Ops Silver run audit: one row per Silver run. Never delete audit rows.'
TBLPROPERTIES ('salestream.layer' = 'ops')
""")

finished_at = datetime.now(timezone.utc)
run_by = spark.sql("SELECT current_user() AS u").first()["u"]
spark.createDataFrame(
    [(
        RUN_ID, PIPELINE_NAME, "silver", BRONZE_TABLE, SILVER_TABLE,
        QUARANTINE_TABLE, "SUCCESS", bronze_rows, clean_count,
        quarantine_count, silver_after, STARTED_AT, finished_at, run_by,
    )],
    ["run_id", "pipeline_name", "layer", "source_table", "target_table",
     "quarantine_table", "status", "bronze_rows", "clean_rows",
     "quarantine_rows", "silver_rows_after", "started_at", "finished_at",
     "run_by"],
).write.mode("append").saveAsTable(AUDIT_TABLE)

print(f"Audit SUCCESS row written: {AUDIT_TABLE}")
print(f"Run ID: {RUN_ID}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 10 — DQ report + reconciliation (MENTOR PROOF)
# MAGIC
# MAGIC Ye cell screenshot lene wali hai:
# MAGIC **clean + quarantine = bronze**, discount teeno status ke counts,
# MAGIC dim match %, imputed counts, payment status split.

# COMMAND ----------

silver_df = spark.table(SILVER_TABLE)
quarantine_final_df = spark.table(QUARANTINE_TABLE)
silver_total = silver_df.count()
quarantine_total = quarantine_final_df.count()

print("=" * 60)
print("RECONCILIATION — mentor proof")
print("=" * 60)
print(f"Bronze rows    : {bronze_rows:,}")
print(f"Clean rows     : {silver_total:,}")
print(f"Quarantine rows: {quarantine_total:,}")
print(f"Clean+Quarantine: {silver_total + quarantine_total:,}")
reconciled = (silver_total + quarantine_total) == bronze_rows
print(f"Reconciliation : {'PASS' if reconciled else 'FAIL — investigate karo'}")
print()
print("Discount status (blank = UNKNOWN, rate 0 — invent nahi kiya):")
display(silver_df.groupBy("discount_status").count().orderBy("discount_status"))
print("Payment status (SYNTHETIC):")
display(silver_df.groupBy("payment_status").count().orderBy("payment_status"))
print("Quarantine reasons:")
display(quarantine_final_df.groupBy("quarantine_reason").count()
        .orderBy(F.col("count").desc()))
print("Dim match + imputation:")
display(silver_df.select(
    F.sum(F.when(F.col("customer_dim_match"), 1).otherwise(0)).alias("customer_match"),
    F.sum(F.when(F.col("product_dim_match"), 1).otherwise(0)).alias("product_match"),
    F.sum(F.when(F.col("is_imputed_price"), 1).otherwise(0)).alias("imputed_price"),
    F.sum(F.when(F.col("is_imputed_total"), 1).otherwise(0)).alias("imputed_total"),
    F.count("*").alias("total"),
))

assert reconciled, "RECONCILIATION FAIL: clean + quarantine != bronze. Gold par mat jao, pehle ye fix karo."
print("DQ report: PASS")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Cell 11 — Verification queries (Catalog me bhi check karo)
# MAGIC
# MAGIC Sample rows + table history. Catalog Explorer me jaakar
# MAGIC `salestream -> salestream_silver -> sales_enriched` bhi kholo —
# MAGIC column comments me synthetic declaration dikhega.

# COMMAND ----------

display(spark.sql(f"""
SELECT txn_id, customer_id, product_name, category, quantity,
       gross_amount, discount_status, discount_rate, net_amount,
       estimated_profit, payment_status, fulfillment_mode,
       state, customer_segment, event_time
FROM {SILVER_TABLE}
ORDER BY event_time
LIMIT 10
"""))

display(spark.sql(f"""
SELECT txn_id, quarantine_reason, item, price_per_unit, quantity
FROM {QUARANTINE_TABLE}
LIMIT 10
"""))

display(spark.sql(f"DESCRIBE HISTORY {SILVER_TABLE} LIMIT 5"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Silver complete checklist
# MAGIC - [ ] Reconciliation PASS: 11,362 + 1,213 = 12,575
# MAGIC - [ ] Discount: APPLIED 3,801 / NOT_APPLIED 3,778 / UNKNOWN 3,783
# MAGIC - [ ] Re-run par Silver new rows = 0 (idempotency)
# MAGIC - [ ] Catalog me `sales_enriched` + `quarantine_sales` dikhe
# MAGIC - [ ] Audit SUCCESS row `silver_run_audit` me
