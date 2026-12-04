"""
SCOS Migration Output
=====================
Source File: jobs/analyze.py
Migrated on: 2026-11-06

Changes Overview:
- [SPRKCNTPY4002-Fixed] sparkcontext_noop_comment_out_rewrite: commented out sparkContext.setLogLevel() — no SCOS equivalent (log verbosity is not user-configurable on Snowflake warehouses)
- [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
- [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
- [SPRKCNTPY5400-Fixed] cast ROUND(mom_pct_change,1) to DECIMAL(38,1) before CONCAT so SCOS keeps the trailing '.0' like Spark

Known Limitations:
- None — all issues resolved
"""
# Analyze: aggregations, pivots, window functions, date utilities, and SQL interop
# Built from the lab notebooks 03_aggregations_pivot_windows.ipynb, 05_date_utilities_sql_interop.ipynb; each notebook is one function below.
import os

from pyspark.sql import SparkSession

# SCOS: [SPRKCNTPY3200-IO] spark_io_detect: reads now point at the Snowflake stage
DATA_DIR = "@DEMO_DB.FINANCE.LAB_STAGE"


def run_aggregations():
    # # 03 — Aggregations, Pivot Tables, and Window Functions
    #
    # **Tasty Bytes Consulting** — financial transaction analytics demo.
    #
    # Demonstrates advanced PySpark aggregation patterns over accounts and transactions data:
    #
    # - `groupBy` with multiple aggregation functions (txn count, total/avg/max spend by merchant category)
    # - `pivot` to reshape account × merchant category from long → wide
    # - Window functions: `row_number`, `rank`, `dense_rank`
    # - Running totals using `rowsBetween(Window.unboundedPreceding, Window.currentRow)`
    # - `lag` and `lead` for month-over-month spend comparison
    # - `collect_set` to gather merchant categories per account
    # - `rollup` for account_type → merchant_category → transaction_type subtotals

    import sys
    import os
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window

    # Point Reads at the Stage: the local data folder is replaced by the stage.
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    accounts_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "accounts.csv"))
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    transactions_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "transactions.csv"))

    print(f"Spark version: {spark.version}")
    print(f"Accounts: {accounts_df.count()} rows")
    print(f"Transactions: {transactions_df.count()} rows")
    transactions_df.printSchema()

    # ## 1. `groupBy` aggregations — account × merchant category
    #
    # Aggregate transactions by `account_id` and `merchant_category` to summarize
    # spending activity: count, total spend, average spend, and max spend.
    # Join `accounts` for the customer name and account type.

    account_spend_summary = (
        transactions_df
        .filter(F.col("transaction_type").isin("DEBIT", "TRANSFER"))
        .groupBy("account_id", "merchant_category")
        .agg(
            F.count("*").alias("txn_count"),
            F.round(F.sum("amount"), 2).alias("total_spend"),
            F.round(F.avg("amount"), 2).alias("avg_spend"),
            F.round(F.max("amount"), 2).alias("max_spend"),
        )
    )

    account_summary = (
        account_spend_summary
        .join(accounts_df.select("account_id", "customer_name", "account_type"), "account_id", "left")
        .select(
            "account_id", "customer_name", "account_type", "merchant_category",
            "txn_count", "total_spend", "avg_spend", "max_spend",
        )
        .orderBy("account_id", "merchant_category")
    )

    print("=== Account x Merchant Category Spend Summary ===")
    account_summary.show(20, truncate=False)

    # ## 2. `pivot` — total spend by merchant category (wide format)
    #
    # Pivot transactions from long to wide — one column per `merchant_category`
    # showing total spend per account.

    spend_pivot = (
        transactions_df
        .filter(F.col("transaction_type").isin("DEBIT", "TRANSFER"))
        .groupBy("account_id")
        .pivot("merchant_category", ["GROCERIES", "DINING", "TRAVEL", "RETAIL", "UTILITIES", "HEALTHCARE", "ENTERTAINMENT"])
        .agg(F.round(F.sum("amount"), 2))
        .fillna(0.0)
        .join(
            accounts_df.select("account_id", "customer_name", "account_type"),
            "account_id", "left"
        )
        .select(
            "account_id", "customer_name", "account_type",
            "GROCERIES", "DINING", "TRAVEL", "RETAIL", "UTILITIES", "HEALTHCARE", "ENTERTAINMENT",
        )
        .orderBy("account_id")
    )

    print("=== Spend Pivot: Account x Merchant Category ===")
    spend_pivot.show(truncate=False)

    # ## 3. Window functions — rank accounts by total spending
    #
    # Compute total spend per account, then rank using `rank()`, `dense_rank()`,
    # and `row_number()`. Also rank within each account type.

    # Total spend per account
    account_totals = (
        transactions_df
        .filter(F.col("transaction_type").isin("DEBIT", "TRANSFER"))
        .groupBy("account_id")
        .agg(
            F.round(F.sum("amount"), 2).alias("total_spend"),
            F.count("*").alias("txn_count"),
        )
        .join(accounts_df.select("account_id", "customer_name", "account_type"), "account_id", "left")
    )

    # Rank accounts by total_spend using rank, dense_rank, row_number
    spend_window = Window.orderBy(F.desc("total_spend"))
    type_window = Window.partitionBy("account_type").orderBy(F.desc("total_spend"))

    ranked_accounts = (
        account_totals
        .withColumn("overall_rank", F.rank().over(spend_window))
        .withColumn("dense_rank", F.dense_rank().over(spend_window))
        .withColumn("row_number", F.row_number().over(spend_window))
        .withColumn("rank_within_type", F.rank().over(type_window))
        .select(
            "account_id", "customer_name", "account_type",
            "total_spend", "txn_count",
            "overall_rank", "dense_rank", "row_number", "rank_within_type",
        )
        .orderBy("overall_rank")
    )

    print("=== Account Spending Ranking ===")
    ranked_accounts.show(20, truncate=False)

    print("=== Top Spender per Account Type ===")
    ranked_accounts.filter(F.col("rank_within_type") == 1).show(truncate=False)

    # ## 4. Running totals, `lag`, and `lead` — monthly spending for ACC001
    #
    # For account ACC001, compute:
    # - Monthly aggregated spend
    # - `lag`: previous month's spend
    # - `lead`: next month's spend (look-ahead)
    # - Running total using `rowsBetween(Window.unboundedPreceding, Window.currentRow)`

    # Monthly spend for ACC001
    acc001_monthly = (
        transactions_df
        .filter(F.col("account_id") == "ACC001")
        .filter(F.col("transaction_type").isin("DEBIT", "TRANSFER"))
        .withColumn("txn_date", F.to_date(F.col("transaction_date"), "yyyy-MM-dd"))
        .withColumn("year_month", F.date_format(F.col("txn_date"), "yyyy-MM"))
        .groupBy("year_month")
        .agg(F.round(F.sum("amount"), 2).alias("monthly_spend"))
        .orderBy("year_month")
    )

    month_window = Window.orderBy("year_month")
    rows_window = month_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

    acc001_ts = (
        acc001_monthly
        .withColumn("prev_month_spend", F.lag("monthly_spend", 1).over(month_window))
        .withColumn("next_month_spend", F.lead("monthly_spend", 1).over(month_window))
        .withColumn("mom_change", F.round(F.col("monthly_spend") - F.col("prev_month_spend"), 2))
        .withColumn("mom_change_pct",
                    F.when(F.col("prev_month_spend").isNotNull(),
                           F.round((F.col("monthly_spend") - F.col("prev_month_spend")) / F.col("prev_month_spend") * 100, 2))
                    .otherwise(F.lit(None)))
        .withColumn("cumulative_spend", F.round(F.sum("monthly_spend").over(rows_window), 2))
    )

    print("=== ACC001 Monthly Spend: Running Total, Lag & Lead ===")
    acc001_ts.show(truncate=False)

    # ## 5. `collect_set` — merchant categories per account
    #
    # Aggregate transactions to produce a per-account profile: the set of distinct
    # merchant categories used, first and last transaction dates, and total transaction count.

    account_profile = (
        transactions_df
        .filter(F.col("transaction_type").isin("DEBIT", "TRANSFER"))
        .withColumn("txn_date", F.to_date(F.col("transaction_date"), "yyyy-MM-dd"))
        .groupBy("account_id")
        .agg(
            F.collect_set("merchant_category").alias("categories_used"),
            F.min("txn_date").alias("first_txn_date"),
            F.max("txn_date").alias("last_txn_date"),
            F.count("*").alias("total_transactions"),
            F.round(F.sum("amount"), 2).alias("total_spend"),
        )
        .join(
            accounts_df.select("account_id", "customer_name", "account_type"),
            "account_id", "left"
        )
        .select(
            "account_id", "customer_name", "account_type",
            "categories_used", "first_txn_date", "last_txn_date",
            "total_transactions", "total_spend",
        )
        .orderBy("account_id")
    )

    print("=== Account Spending Profile (collect_set) ===")
    account_profile.show(truncate=False)

    # ## 6. `rollup` — multi-level subtotals
    #
    # `rollup` generates subtotals at each level of a hierarchy plus a grand total.
    # Roll up transactions by `account_type` → `merchant_category` → `transaction_type`.

    txn_enriched = (
        transactions_df
        .join(accounts_df.select("account_id", "account_type"), "account_id", "left")
    )

    rollup_df = (
        txn_enriched
        .rollup("account_type", "merchant_category", "transaction_type")
        .agg(
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.count("*").alias("txn_count"),
        )
        .withColumn(
            "level",
            F.when(F.col("account_type").isNull(), "Grand Total")
             .when(F.col("merchant_category").isNull(), "Account Type Subtotal")
             .when(F.col("transaction_type").isNull(), "Category Subtotal")
             .otherwise("Detail"),
        )
        .orderBy(
            F.col("account_type").asc_nulls_last(),
            F.col("merchant_category").asc_nulls_last(),
            F.col("transaction_type").asc_nulls_last(),
        )
    )

    print("=== Rollup: Account Type \u2192 Merchant Category \u2192 Transaction Type ===")
    rollup_df.show(50, truncate=False)


def run_date_utilities_sql():
    # # 05 — Date Utilities and SQL Interoperability
    #
    # Demonstrates PySpark date/time handling and the SQL/DataFrame API boundary for
    # **Tasty Bytes Consulting** — a fictional financial services firm.
    #
    # - Core date functions: `to_date`, `date_format`, `datediff`, `add_months`, `date_trunc`
    # - Time-period classification (quarters, fiscal periods, custom rounds)
    # - Business-day counting via a Python UDF
    # - `createOrReplaceTempView` — bridging DataFrames to Spark SQL
    # - `spark.sql()` for complex queries on registered views
    # - Mixed SQL + DataFrame API workflows applied to accounts and transactions data

    import sys
    import os
    import datetime

    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    from pyspark.sql.types import IntegerType, StringType

    # Point Reads at the Stage: the local data folder is replaced by the stage.
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    accounts_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "accounts.csv"))
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    transactions_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "transactions.csv"))

    print(f"Company      : Tasty Bytes Consulting")
    print(f"Spark        : {spark.version}")
    print(f"Accounts     : {accounts_df.count()} rows")
    print(f"Transactions : {transactions_df.count()} rows")

    # ## 1. Core date functions
    #
    # Parse `transaction_date` strings to `DateType`, then derive
    # year-month label, calendar quarter, day-of-week, and
    # month-start using `datediff`, `date_format`, `date_trunc`, and `add_months`.

    dates_df = (
        transactions_df
        .withColumn("txn_date", F.to_date(F.col("transaction_date"), "yyyy-MM-dd"))
        .withColumn("year_month", F.date_format(F.col("txn_date"), "yyyy-MM"))
        .withColumn("one_month_later", F.add_months(F.col("txn_date"), 1))
        .withColumn("quarter",
                    F.when(F.month("txn_date") <= 3, "Q1")
                     .when(F.month("txn_date") <= 6, "Q2")
                     .when(F.month("txn_date") <= 9, "Q3")
                     .otherwise("Q4"))
        .withColumn("day_of_week", F.dayofweek(F.col("txn_date")))
        .withColumn("day_name", F.date_format(F.col("txn_date"), "EEEE"))
        .withColumn("month_start", F.date_trunc("month", F.col("txn_date")))
        .withColumn("days_since_txn", F.datediff(F.current_date(), F.col("txn_date")))
    )

    print("=== Core date functions on transactions ===")
    dates_df.select(
        "transaction_id", "txn_date", "year_month", "one_month_later",
        "quarter", "day_of_week", "day_name", "month_start", "days_since_txn",
    ).show(10, truncate=False)
    dates_df.printSchema()

    # ## 2. Time-period classification
    #
    # A closure returning a `DataFrame -> DataFrame` transformer appends calendar
    # quarters, fiscal halves, and custom business rounds.
    # Tasty Bytes uses three-round reporting: R1 (Jan-Apr), R2 (May-Aug), R3 (Sep-Dec).

    def add_time_periods(date_col: str = "txn_date"):
        """
    Return a DataFrame -> DataFrame transformer that appends period columns.

    calendar_quarter : Q1-Q4
    fiscal_half      : H1/H2
    business_round   : R1/R2/R3 (Jan-Apr / May-Aug / Sep-Dec)
    period_label     : e.g. '2024 Q3'
    """
        def _(df: DataFrame) -> DataFrame:
            m = F.month(F.col(date_col))
            y = F.year(F.col(date_col)).cast(StringType())

            cal_q = (
                F.when(m <= 3, "Q1").when(m <= 6, "Q2")
                 .when(m <= 9, "Q3").otherwise("Q4")
            )
            fis_h = F.when(m <= 6, "H1").otherwise("H2")
            biz_r = (
                F.when(m <= 4, "R1").when(m <= 8, "R2").otherwise("R3")
            )
            return (
                df
                .withColumn("calendar_quarter", cal_q)
                .withColumn("fiscal_half", fis_h)
                .withColumn("business_round", biz_r)
                # SCOS: [SPRKCNTPY1000-Warning] concat inputs are all strings (y cast to StringType, lit, when/otherwise string literals) — SCOS-parity safe, no extra cast needed
                .withColumn("period_label", F.concat(y, F.lit(" "), cal_q))
            )
        return _


    period_df = dates_df.transform(add_time_periods("txn_date"))

    print("=== Time-period classification on transactions ===")
    period_df.select(
        "transaction_id", "txn_date", "account_id",
        "calendar_quarter", "fiscal_half",
        "business_round", "period_label",
    ).show(10, truncate=False)

    # ## 3. Python UDF for business-day counting
    #
    # Count business days between consecutive transactions for the same account.
    # This UDF counts actual weekday business days using a simple loop.

    def count_business_days(start_str: str, end_str: str) -> int:
        """Count weekday business days in the half-open interval [start, end)."""
        if not start_str or not end_str:
            return None
        start = datetime.datetime.strptime(start_str, "%Y-%m-%d").date()
        end = datetime.datetime.strptime(end_str, "%Y-%m-%d").date()
        total, current = 0, start
        while current < end:
            if current.weekday() < 5:
                total += 1
            current += datetime.timedelta(days=1)
        return total


    biz_days_udf = F.udf(
        lambda s, e: count_business_days(str(s), str(e)) if s and e else None,
        IntegerType(),
    )

    # Count business days between each transaction and the next transaction for the same account
    from pyspark.sql.window import Window as W
    acct_window = W.partitionBy("account_id").orderBy("txn_date")

    biz_days_df = (
        dates_df
        .withColumn("next_txn_date", F.lead("txn_date", 1).over(acct_window))
        .withColumn(
            "biz_days_to_next_txn",
            biz_days_udf(
                F.col("txn_date").cast(StringType()),
                F.col("next_txn_date").cast(StringType()),
            ),
        )
    )

    print("=== Business days between consecutive transactions ===")
    biz_days_df.select(
        "transaction_id", "account_id",
        "txn_date", "next_txn_date",
        "days_since_txn", "biz_days_to_next_txn",
    ).filter(F.col("next_txn_date").isNotNull()).show(15, truncate=False)

    # ## 4. `createOrReplaceTempView` — bridging DataFrames to Spark SQL
    #
    # Register enriched DataFrames as temp views so SQL queries can reference
    # accounts and transactions by name.

    enriched_txn_df = (
        transactions_df
        .withColumn("txn_date", F.to_date(F.col("transaction_date"), "yyyy-MM-dd"))
        .withColumn("year_month", F.date_format(F.to_date(F.col("transaction_date"), "yyyy-MM-dd"), "yyyy-MM"))
        .withColumn("quarter",
                    F.when(F.month(F.to_date(F.col("transaction_date"), "yyyy-MM-dd")) <= 3, "Q1")
                     .when(F.month(F.to_date(F.col("transaction_date"), "yyyy-MM-dd")) <= 6, "Q2")
                     .when(F.month(F.to_date(F.col("transaction_date"), "yyyy-MM-dd")) <= 9, "Q3")
                     .otherwise("Q4"))
    )
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    enriched_txn_df.cache()

    enriched_txn_df.createOrReplaceTempView("vw_transactions")
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    accounts_df.cache()
    accounts_df.createOrReplaceTempView("vw_accounts")

    print("Registered views: vw_transactions, vw_accounts")
    spark.sql("SHOW VIEWS").show()

    # ## 5. Spark SQL queries on registered views
    #
    # Queries spanning transaction volume by account type and spending by category.

    # Query 1: Monthly transaction volume by account type
    monthly_vol = spark.sql("""
    SELECT
        a.account_type,
        t.year_month,
        COUNT(*) AS txn_count,
        ROUND(SUM(t.amount), 2) AS total_amount
    FROM vw_transactions t
    JOIN vw_accounts a ON t.account_id = a.account_id
    WHERE t.transaction_type IN ('DEBIT', 'TRANSFER')
    GROUP BY a.account_type, t.year_month
    ORDER BY a.account_type, t.year_month
""")
    print("=== Monthly transaction volume by account type ===")
    monthly_vol.show(20, truncate=False)
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    monthly_vol.cache()
    monthly_vol.createOrReplaceTempView("vw_monthly_volume")

    # Query 2: Top spending categories overall
    category_summary = spark.sql("""
    SELECT
        merchant_category,
        transaction_type,
        COUNT(*) AS txn_count,
        ROUND(SUM(amount), 2) AS total_amount,
        ROUND(AVG(amount), 2) AS avg_amount
    FROM vw_transactions
    WHERE transaction_type IN ('DEBIT', 'TRANSFER')
    GROUP BY merchant_category, transaction_type
    ORDER BY total_amount DESC
""")
    print("=== Spending by category ===")
    category_summary.show(truncate=False)

    # Month-over-month spending for top 5 accounts
    mom_spending = spark.sql("""
    WITH monthly AS (
        SELECT
            t.account_id,
            a.customer_name,
            t.year_month,
            ROUND(SUM(t.amount), 2) AS monthly_spend
        FROM vw_transactions t
        JOIN vw_accounts a ON t.account_id = a.account_id
        WHERE t.transaction_type IN ('DEBIT', 'TRANSFER')
        GROUP BY t.account_id, a.customer_name, t.year_month
    )
    SELECT
        account_id,
        customer_name,
        year_month,
        monthly_spend,
        ROUND(monthly_spend - LAG(monthly_spend) OVER (PARTITION BY account_id ORDER BY year_month), 2) AS mom_change
    FROM monthly
    WHERE account_id IN ('ACC001', 'ACC003', 'ACC009', 'ACC027', 'ACC024')
    ORDER BY account_id, year_month
""")
    print("=== Month-over-month spending (selected accounts) ===")
    mom_spending.show(30, truncate=False)
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    mom_spending.cache()
    mom_spending.createOrReplaceTempView("vw_mom_spending")

    # ## 6. Mixed SQL + DataFrame API workflow
    #
    # A three-step pipeline that fluidly alternates between Spark SQL and the
    # DataFrame API, registering intermediate results as temp views between steps.

    # Step 1: SQL -- compute monthly spend per account with prior-month lag
    spark.sql("""
    SELECT
        account_id,
        year_month,
        ROUND(SUM(amount), 2) AS monthly_spend
    FROM vw_transactions
    WHERE transaction_type IN ('DEBIT', 'TRANSFER')
    GROUP BY account_id, year_month
""").createOrReplaceTempView("vw_monthly_spend_raw")

    monthly_spend_df = spark.sql("""
    SELECT
        account_id,
        year_month,
        monthly_spend,
        LAG(monthly_spend) OVER (PARTITION BY account_id ORDER BY year_month) AS prev_month_spend,
        ROUND((monthly_spend - LAG(monthly_spend) OVER (PARTITION BY account_id ORDER BY year_month))
              / NULLIF(LAG(monthly_spend) OVER (PARTITION BY account_id ORDER BY year_month), 0) * 100, 2) AS mom_pct_change
    FROM vw_monthly_spend_raw
""")

    # Step 2: DataFrame API -- rank accounts by spend growth
    growth_window = Window.partitionBy("year_month").orderBy(F.desc("mom_pct_change"))

    ranked_df = (
        monthly_spend_df
        .filter(F.col("prev_month_spend").isNotNull())
        .withColumn("growth_rank", F.rank().over(growth_window))
        .withColumn("performance",
                    F.when(F.col("growth_rank") == 1, "Highest Growth")
                     .when(F.col("growth_rank") <= 3, "High Growth")
                     .otherwise("Standard"))
        .orderBy("year_month", "growth_rank")
    )

    print("=== Monthly spending growth rankings ===")
    ranked_df.filter(F.col("growth_rank") <= 5).show(20, truncate=False)
    # SCOS: [SPRKCNTPY6500-Fixed] tempview_multiuse_cache_rewrite: temp views are lazy in SCOS; cache() the source DataFrame before registration so multi-use queries don't recompute the underlying plan.
    ranked_df.cache()

    # Step 3: Back to SQL
    ranked_df.createOrReplaceTempView("vw_ranked_growth")

    # SCOS: [SPRKCNTPY5400-Fixed] cast ROUND(mom_pct_change,1) to DECIMAL(38,1) before CONCAT so SCOS keeps the trailing '.0' like Spark
    final_report = spark.sql("""
    SELECT
        year_month AS report_month,
        account_id,
        ROUND(monthly_spend, 2) AS spend_usd,
        CONCAT(CAST(CAST(ROUND(mom_pct_change, 1) AS DECIMAL(38,1)) AS STRING), '%') AS monthly_growth,
        growth_rank,
        performance
    FROM vw_ranked_growth
    WHERE performance IN ('Highest Growth', 'High Growth')
    ORDER BY year_month, growth_rank
""")

    print("=== Monthly top growth accounts — Tasty Bytes Consulting ===")
    final_report.show(20, truncate=False)

    # ## 7. Listing and cleaning up temp views
    #
    # `SHOW VIEWS` lists all active temp views. Drop them when the notebook
    # finishes to avoid stale state across sessions.

    print("Registered temp views:")
    spark.sql("SHOW VIEWS").show()

    views_to_drop = [
        "vw_transactions",
        "vw_accounts",
        "vw_monthly_volume",
        "vw_mom_spending",
        "vw_monthly_spend_raw",
        "vw_ranked_growth",
    ]
    for view in views_to_drop:
        spark.catalog.dropTempView(view)

    print("All views dropped.")
    spark.sql("SHOW VIEWS").show()


if __name__ == "__main__":
    from snowflake import snowpark_connect

    spark = snowpark_connect.init_spark_session()
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    # SCOS: [SPRKCNTPY4002-Fixed] sparkcontext_noop_comment_out_rewrite: commented out sparkContext.setLogLevel() — no SCOS equivalent (log verbosity is not user-configurable on Snowflake warehouses)
    # spark.sparkContext.setLogLevel("WARN")
    run_aggregations()
    run_date_utilities_sql()
    spark.stop()
