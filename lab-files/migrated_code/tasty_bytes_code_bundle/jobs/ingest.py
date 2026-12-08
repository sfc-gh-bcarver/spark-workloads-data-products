"""
SCOS Migration Output
=====================
Source File: ingest.py
Migrated on: 2026-12-07

Changes Overview:
- [Line 18] [SPRKCNTPY3500-Fixed] Start Snowpark Connect through the shared lab runtime.
- [Line 59] [SPRKCNTPY3200-Fixed] Read typed CSV inputs from the configured stage.
- [Line 194] [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
- [Line 225] [SPRKCNTPY3200-Fixed] Persist the stage output as a Snowflake table.

Known Limitations:
- None — all issues resolved
"""
# Ingest: schema enforcement, type casting, null handling, and reject rows
# Built from the lab notebooks 01_data_ingestion_schema.ipynb; each notebook is one function below.
# SCOS: [SPRKCNTPY3500-Fixed] Start Snowpark Connect through the shared lab runtime.
from scos_runtime import input_path, output_table, start_spark


def run_data_ingestion(spark):
    # # 01 — Data Ingestion and Schema Enforcement
    # ### Tasty Bytes Consulting — Financial Data Pipeline
    #
    # **Stage 1 of 5** in the Tasty Bytes Consulting data pipeline.
    #
    # This notebook ingests raw client, asset, and portfolio data, enforces
    # explicit schemas, handles nulls, and produces a data-quality summary
    # before passing clean DataFrames to downstream stages.
    #
    # Demonstrates:
    # - `StructType` schema declaration and enforcement
    # - Type casting (string → date, decimal, boolean)
    # - Null handling strategies (`fillna`, `dropna`, `when`)
    # - Reject-row separation for bad source records
    # - Per-column null profiling


    from pyspark.sql.functions import (
        col, when, trim, lower,
        expr, current_timestamp, sum as _sum,
    )
    from pyspark.sql.types import (
        StructType, StructField,
        StringType, IntegerType,
    )



    print(f"Pipeline: Tasty Bytes Consulting")
    print(f"Spark version: {spark.version}")

    # ## 1. Load data from CSV files
    #
    # All source DataFrames are loaded from CSV files in the configured Snowflake stage —
    # the single source of truth for Tasty Bytes Consulting reference data.

    # SCOS: [SPRKCNTPY3200-Fixed] Read typed CSV inputs from the configured stage.
    accounts_df = (spark.read.option("header", "true")
                   .schema("account_id STRING, customer_name STRING, account_type STRING, "
                           "opened_date STRING, status STRING, credit_limit STRING")
                   .csv(input_path("accounts.csv")))
    transactions_df = (spark.read.option("header", "true")
                       .schema("transaction_id STRING, account_id STRING, amount DOUBLE, transaction_type STRING, "
                               "transaction_date STRING, merchant_category STRING, description STRING")
                       .csv(input_path("transactions.csv")))

    print("=== Raw record counts ===")
    print(f"  accounts    : {accounts_df.count()} rows")
    print(f"  transactions: {transactions_df.count()} rows")
    print("\n=== Accounts schema ===")
    accounts_df.printSchema()

    # ## 2. Type casting and coercion
    #
    # Source strings are parsed to their target types in a single transformation
    # pass.  Bad casts become `null` and are handled in the next step.

    accounts_typed = (
        accounts_df
        .withColumn("opened_date", expr("try_cast(opened_date AS DATE)"))
        .withColumn("credit_limit", expr("try_cast(credit_limit AS DECIMAL(18, 2))"))
        .withColumn("account_type", trim(lower(col("account_type"))))
        .withColumn("status", trim(lower(col("status"))))
        .withColumn("etl_loaded_at", current_timestamp())
    )

    print("=== Accounts after type casting ===")
    accounts_typed.select(
        "account_id", "customer_name", "account_type", "status",
        "credit_limit", "opened_date", "etl_loaded_at"
    ).show(5, truncate=False)
    accounts_typed.printSchema()

    # ## 3. Null handling strategies
    #
    # Three approaches are used depending on the column's business criticality:
    # 1. `fillna` — safe default for non-critical optional fields
    # 2. `dropna` — remove records missing business-critical identifiers
    # 3. `when / otherwise` — conditional derivation for enrichment columns

    # Strategy 1 — fill optional fields with safe defaults
    accounts_filled = accounts_typed.fillna({
        "customer_name": "Unknown",
        "account_type": "unknown",
    })

    # Strategy 2 — drop records missing business keys
    accounts_clean = accounts_filled.dropna(subset=["account_id", "customer_name", "credit_limit"])
    print(f"Rows after dropna on critical fields: {accounts_clean.count()} (was {accounts_filled.count()})")

    # Strategy 3 — derive credit tier from credit_limit
    accounts_enriched = accounts_clean.withColumn(
        "credit_tier",
        when(col("credit_limit") < 5000, "Tier 3: <$5K")
        .when(col("credit_limit") < 15000, "Tier 2: $5-15K")
        .when(col("credit_limit") < 30000, "Tier 1: $15-30K")
        .otherwise("Tier 0: $30K+")
    )

    print("\n=== Accounts with credit tier ===")
    accounts_enriched.select(
        "account_id", "customer_name", "account_type", "credit_limit", "credit_tier"
    ).show(truncate=False)

    # ## 4. Schema enforcement on incoming raw data
    #
    # Simulates a realistic scenario: raw portfolio data arriving as strings
    # from an upstream CSV feed.  Invalid casts become `null`; records are
    # split into valid vs. rejected sets.

    raw_feed = [
        ("ACC051", "New Customer A", "CHECKING", "2024-03-01", "ACTIVE", "5000.00"),
        ("ACC052", "New Customer B", "SAVINGS", "2024-05-15", "ACTIVE", "12000.00"),
        ("ACC053", "Bad Record", "CREDIT", "not-a-date", "INVALID_STATUS", "INVALID"),
        ("ACC054", "New Customer C", "CHECKING", "2024-06-01", "ACTIVE", "8000.00"),
    ]
    raw_feed_schema = StructType([
        StructField(f, StringType(), True)
        for f in ["account_id", "customer_name", "account_type", "opened_date", "status", "credit_limit"]
    ])
    raw_feed_df = spark.createDataFrame(raw_feed, schema=raw_feed_schema)

    coerced_df = (
        raw_feed_df
        .withColumn("opened_date", expr("try_cast(opened_date AS DATE)"))
        .withColumn("credit_limit", expr("try_cast(credit_limit AS DOUBLE)"))
    )

    valid_df = coerced_df.dropna(subset=["opened_date", "credit_limit"])
    reject_df = coerced_df.filter(
        col("opened_date").isNull() | col("credit_limit").isNull()
    )

    print(f"Valid rows: {valid_df.count()},  Rejected rows: {reject_df.count()}")
    print("\n=== Rejected records ===")
    reject_df.show(truncate=False)

    # ## 5. Data quality summary
    #
    # Before passing data downstream, generate a per-column null count and
    # basic descriptive statistics for numerical fields.

    def null_summary(df, label: str = ""):
        """Print null count and null % for every column in *df*."""
        # Lab fix (not from the skill): in a Code Bundle, count() returns a NumPy int64, and the
        # NumPy float it produces below cannot be typed by createDataFrame. int() keeps it a Python number.
        total = int(df.count())
        if total == 0:
            print(f"=== Null summary: {label} (no rows) ===")
            return
        null_counts = df.select([
            _sum(col(c).isNull().cast(IntegerType())).alias(c)
            for c in df.columns
        ]).collect()[0].asDict()

        rows = [
            (c, null_counts[c], round(null_counts[c] / total * 100, 1))
            for c in df.columns
        ]
        result = spark.createDataFrame(rows, ["column", "null_count", "null_pct"])
        if label:
            print(f"=== Null summary: {label} ===")
        result.show()


    null_summary(accounts_enriched, "accounts")
    null_summary(transactions_df, "transactions")

    print("=== Descriptive statistics: credit limits ===")
    accounts_enriched.select("credit_limit").describe().show()

    print("=== Account distribution by credit tier ===")
    accounts_enriched.groupBy("credit_tier").count().orderBy("credit_tier").show()
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    accounts_enriched.cache()

    # ## 6. Stage output — clean DataFrames ready for downstream use
    #
    # Register clean DataFrames as temp views so subsequent pipeline stages
    # (or SQL queries) can access them.

    accounts_enriched.createOrReplaceTempView("stg_accounts")
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    transactions_df.cache()
    transactions_df.createOrReplaceTempView("stg_transactions")

    print("Stage 1 complete — views registered: stg_accounts, stg_transactions")
    print(f"  stg_accounts     : {accounts_enriched.count()} rows")
    print(f"  stg_transactions : {transactions_df.count()} rows")

    # Quick cross-check: every transaction should have a matching account
    orphaned = spark.sql("""
    SELECT t.transaction_id, t.account_id
    FROM   stg_transactions t
    LEFT JOIN stg_accounts a ON t.account_id = a.account_id
    WHERE  a.account_id IS NULL
""")
    print(f"\nOrphaned transactions (no matching account): {orphaned.count()}")

    # ## 7. Write the stage outputs
    #
    # Clean accounts and transactions are the input to the downstream jobs.
    # Rejected rows go to a Snowflake table so they can be reviewed and fixed at the source.

    # SCOS: [SPRKCNTPY3200-Fixed] Persist the stage output as a Snowflake table.
    accounts_enriched.write.mode("overwrite").saveAsTable(output_table("clean_accounts"))
    # SCOS: [SPRKCNTPY3200-Fixed] Persist the stage output as a Snowflake table.
    transactions_df.write.mode("overwrite").saveAsTable(output_table("clean_transactions"))
    # SCOS: [SPRKCNTPY3200-Fixed] Persist the stage output as a Snowflake table.
    reject_df.write.mode("overwrite").saveAsTable(output_table("rejects"))
    print("Snowflake output tables written.")

def run(spark):
    # This lab intentionally sends invalid values to the rejects table.
    previous_ansi = spark.conf.get("spark.sql.ansi.enabled")
    spark.conf.set("spark.sql.ansi.enabled", "false")
    try:
        run_data_ingestion(spark)
    finally:
        spark.conf.set("spark.sql.ansi.enabled", previous_ansi)


if __name__ == "__main__":
    spark = start_spark()
    try:
        run(spark)
    finally:
        spark.stop()
