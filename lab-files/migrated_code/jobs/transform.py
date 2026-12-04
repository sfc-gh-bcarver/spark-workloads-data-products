"""
SCOS Migration Output
=====================
Source File: jobs/transform.py
Migrated on: 2026-11-06

Changes Overview:
- [SPRKCNTPY4002-Fixed] sparkcontext_noop_comment_out_rewrite: commented out sparkContext.setLogLevel() — no SCOS equivalent (log verbosity is not user-configurable on Snowflake warehouses)
- [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).

Known Limitations:
- None — all issues resolved
"""
# Transform: slowly changing dimensions and a functional transformation pipeline
# Built from the lab notebooks 02_scd_patterns.ipynb, 04_functional_pipeline.ipynb; each notebook is one function below.
import os

from pyspark.sql import SparkSession

# SCOS: [SPRKCNTPY3200-IO] spark_io_detect: reads now point at the Snowflake stage
DATA_DIR = "@DEMO_DB.FINANCE.LAB_STAGE"


def run_scd_patterns():
    # # 02 — SCD Patterns and Audit Columns
    #
    # Demonstrates Slowly Changing Dimension (SCD) patterns using PySpark:
    #
    # - SHA-256 hash-based change detection (business key, Type I, Type II)
    # - Adding standard audit columns to dimension and fact DataFrames
    # - Detecting new vs. changed vs. unchanged records
    # - Applying Type I (in-place) and Type II (versioned) update logic
    # - Caching DataFrames for repeated use

    # ## Tasty Bytes Consulting — Account Dimension SCD
    #
    # This notebook walks through SCD change detection for `dim_accounts` —
    # the master account dimension for Tasty Bytes Consulting. Incoming
    # batches are compared against the warehouse snapshot using SHA-256
    # fingerprints so that only genuinely changed records trigger upserts.

    import os
    import datetime

    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql.functions import col, sha2, concat_ws, lit, when
    from pyspark.sql.types import StringType, BinaryType, TimestampType, BooleanType

    COMPANY_NAME = "Tasty Bytes Consulting"
    print(f'{COMPANY_NAME} — SCD Patterns demo')
    print(f'Spark version: {spark.version}')

    # ## 1. Helper: hash a sorted set of columns
    #
    # Hashing produces a compact, comparable fingerprint of a record's values.
    # Sorting column names ensures the hash is deterministic regardless of
    # DataFrame column order.

    def make_hash(columns: list):
        '''Return a SHA-256 Column expression over *columns* (sorted, pipe-delimited).'''
        sorted_cols = sorted(columns, key=str.lower)
        return sha2(
            concat_ws('|', *[col(c).cast(StringType()) for c in sorted_cols]),
            256,
        ).cast(BinaryType())


    def add_dimension_audit_columns(
        df: DataFrame,
        business_key_cols: list,
        type_i_cols: list = None,
        created_col: str = None,
        modified_col: str = None,
    ) -> DataFrame:
        '''
    Append SCD audit columns to a dimension DataFrame.

    Columns added
    -------------
    __BusinessKeyHash          - fingerprint of natural/business key
    __Type1Hash                - fingerprint of in-place update columns
    __Type2Hash                - fingerprint of versioned (history) columns
    __DeletedFlag              - False for all active records
    __CreateDateTime           - pipeline run timestamp
    __DataCreationDateTime     - source record creation time (or null)
    __DataModificationDateTime - source record modification time (or null)
    '''
        type_i_cols = type_i_cols or []
        audit_cols  = {created_col, modified_col} - {None}
        data_cols   = [c for c in df.columns if not c.startswith('__')]

        type_ii_cols = list(
            set(data_cols)
            - set(business_key_cols)
            - set(type_i_cols)
            - audit_cols
        )

        result = (
            df
            .withColumn('__BusinessKeyHash', make_hash(business_key_cols))
            .withColumn('__Type1Hash',
                        make_hash(type_i_cols) if type_i_cols
                        else lit(None).cast(BinaryType()))
            .withColumn('__Type2Hash',
                        make_hash(type_ii_cols) if type_ii_cols
                        else lit(None).cast(BinaryType()))
            .withColumn('__DeletedFlag',   lit(False).cast(BooleanType()))
            .withColumn('__CreateDateTime',
                        lit(datetime.datetime.now()).cast(TimestampType()))
        )

        result = result.withColumn(
            '__DataCreationDateTime',
            col(created_col).cast(TimestampType()) if created_col and created_col in df.columns
            else lit(None).cast(TimestampType()),
        )
        result = result.withColumn(
            '__DataModificationDateTime',
            col(modified_col).cast(TimestampType()) if modified_col and modified_col in df.columns
            else lit(None).cast(TimestampType()),
        )
        return result


    print('Helpers defined.')

    # ## 2. Load the account dimension and simulate a source batch
    #
    # The **source** batch contains 6 account records from the latest extract.
    # The **target** represents the current `dim_accounts` snapshot in the warehouse.
    #
    # | account_id | Change type | What changed |
    # |-----------|-------------|------|
    # | ACC001 | unchanged | — |
    # | ACC003 | unchanged | — |
    # | ACC005 | Type II | credit_limit increased from 8000 to 12000 |
    # | ACC007 | Type I | status ACTIVE→INACTIVE (account closure) |
    # | ACC009 | Type II | customer_name updated |
    # | ACC051 | new | Brand-new account |

    # Load canonical accounts from CSV
    # Point Reads at the Stage: the local data folder is replaced by the stage.
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    accounts_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "accounts.csv"))

    # Source batch - 6 accounts from the latest extract
    src_cols = ['account_id', 'customer_name', 'account_type', 'opened_date', 'status', 'credit_limit']

    source_data = [
        # ACC001 - unchanged
        ('ACC001', 'James Mitchell', 'CHECKING', '2018-03-15', 'ACTIVE', 5000.0),
        # ACC003 - unchanged
        ('ACC003', 'Michael Torres', 'CREDIT', '2020-01-10', 'ACTIVE', 25000.0),
        # ACC005 - Type II: credit_limit increased 8000->12000
        ('ACC005', 'David Park', 'SAVINGS', '2021-04-18', 'ACTIVE', 12000.0),
        # ACC007 - Type I: status ACTIVE->INACTIVE
        ('ACC007', 'Robert Kim', 'CHECKING', '2020-06-14', 'INACTIVE', 4500.0),
        # ACC009 - Type II: customer_name updated (e.g. marriage)
        ('ACC009', 'William Brown-Smith', 'CREDIT', '2021-08-07', 'ACTIVE', 30000.0),
        # ACC051 - new account
        ('ACC051', 'New Customer', 'CHECKING', '2024-10-01', 'ACTIVE', 7500.0),
    ]
    source_df = spark.createDataFrame(source_data, src_cols)

    # Target - prior warehouse state
    target_data = [
        ('ACC001', 'James Mitchell', 'CHECKING', '2018-03-15', 'ACTIVE', 5000.0),
        ('ACC003', 'Michael Torres', 'CREDIT', '2020-01-10', 'ACTIVE', 25000.0),
        ('ACC005', 'David Park', 'SAVINGS', '2021-04-18', 'ACTIVE', 8000.0),
        ('ACC007', 'Robert Kim', 'CHECKING', '2020-06-14', 'ACTIVE', 4500.0),
        ('ACC009', 'William Brown', 'CREDIT', '2021-08-07', 'ACTIVE', 30000.0),
    ]
    target_df = spark.createDataFrame(target_data, src_cols)

    print('Source batch (6 records):')
    source_df.show(truncate=False)
    print('Target snapshot (5 records - ACC051 not yet loaded):')
    target_df.show(truncate=False)

    # ## 3. Add audit / hash columns
    #
    # - `status` is a **Type I** column: account closure is corrected in-place
    # - `credit_limit` and `customer_name` are **Type II**: changes are versioned

    BK_COLS = ['account_id']
    T1_COLS = ['status']   # in-place update - account status changes

    source_enriched = add_dimension_audit_columns(
        source_df,
        business_key_cols=BK_COLS,
        type_i_cols=T1_COLS,
        created_col='opened_date',
    )

    target_enriched = add_dimension_audit_columns(
        target_df,
        business_key_cols=BK_COLS,
        type_i_cols=T1_COLS,
        created_col='opened_date',
    )

    # Cache target - it will be joined against multiple times
    target_enriched.cache()
    print(f'Target cached: {target_enriched.count()} rows')

    print()
    print('Source with audit columns (key fields):')
    source_enriched.select(
        'account_id', 'customer_name', 'account_type', 'status',
        'credit_limit', '__DeletedFlag', '__CreateDateTime',
    ).show(truncate=False)

    # ## 4. Change detection via hash comparison
    #
    # Join source against target on the business key.  Compare hash columns
    # to classify each source record as **new**, **type_i_changed**,
    # **type_ii_changed**, or **unchanged**.

    # Prefix target columns to avoid collision after join
    tgt = target_enriched.select(
        col('account_id').alias('tgt_account_id'),
        col('__BusinessKeyHash').alias('tgt_bk_hash'),
        col('__Type1Hash').alias('tgt_t1_hash'),
        col('__Type2Hash').alias('tgt_t2_hash'),
    )

    joined = source_enriched.join(
        tgt,
        source_enriched['account_id'] == tgt['tgt_account_id'],
        how='left',
    )

    classified = joined.withColumn(
        'change_type',
        when(col('tgt_bk_hash').isNull(),
             'new')
        .when(col('__Type1Hash') != col('tgt_t1_hash'),
             'type_i_changed')
        .when(col('__Type2Hash') != col('tgt_t2_hash'),
             'type_ii_changed')
        .otherwise('unchanged'),
    )

    print('Change classification:')
    classified.select(
        'account_id', 'customer_name', 'account_type', 'status',
        'credit_limit', 'change_type',
    ).show(truncate=False)

    # ## 5. Apply Type I and Type II update logic
    #
    # - **Type I** changes: overwrite in place — the record takes the new values
    # - **Type II** changes: preserve history — mark the old record as superseded
    #   and insert a new active version
    # - **New** records: insert directly

    base_cols = src_cols + [
        '__BusinessKeyHash', '__Type1Hash', '__Type2Hash',
        '__DeletedFlag', '__CreateDateTime',
        '__DataCreationDateTime', '__DataModificationDateTime',
    ]

    # Records to upsert (new + changed)
    upsert_df = classified.filter(
        col('change_type') != 'unchanged'
    ).select(*base_cols)

    print(f'Records to upsert: {upsert_df.count()}')
    upsert_df.select(
        'account_id', 'customer_name', 'account_type', 'status', 'credit_limit',
    ).show(truncate=False)

    # Unchanged records pass through unmodified
    unchanged_df = classified.filter(
        col('change_type') == 'unchanged'
    ).select(*base_cols)
    print(f'Unchanged records: {unchanged_df.count()}')

    # Simulate final merged state
    merged_df = unchanged_df.union(upsert_df)
    print()
    print(f'Final merged dim_accounts: {merged_df.count()} rows')
    merged_df.select(
        'account_id', 'customer_name', 'account_type', 'status', 'credit_limit',
    ).show(truncate=False)

    # ## 6. Fact table audit columns
    #
    # Fact tables use a simpler audit pattern: a single `__FactKeyHash`
    # (hash of the grain / business key) plus `__DeletedFlag` and `__CreateDateTime`.
    #
    # Here the grain is a **portfolio valuation event** — each portfolio valued
    # once per quarter-end (`portfolio_id` + `valuation_date`).

    valuation_data = [
        ('VAL-001', 'PRT-001', '2024-09-30', 148_500_000.0),
        ('VAL-002', 'PRT-002', '2024-09-30', 281_200_000.0),
        ('VAL-003', 'PRT-004', '2024-09-30',  13_100_000.0),
        ('VAL-004', 'PRT-005', '2024-09-30',  97_800_000.0),
        ('VAL-005', 'PRT-007', '2024-09-30', 318_750_000.0),
        ('VAL-006', 'PRT-009', '2024-09-30', 198_400_000.0),
    ]
    valuations_df = spark.createDataFrame(
        valuation_data,
        ['valuation_id', 'portfolio_id', 'valuation_date', 'nav_usd'],
    )

    fact_key_cols = ['valuation_id']
    fact_enriched = (
        valuations_df
        .withColumn('__FactKeyHash',
                    make_hash(fact_key_cols))
        .withColumn('__DeletedFlag',  lit(False).cast(BooleanType()))
        .withColumn('__CreateDateTime',
                    lit(datetime.datetime.now()).cast(TimestampType()))
    )

    print('Portfolio valuation events with audit columns:')
    fact_enriched.show(truncate=False)
    fact_enriched.printSchema()


def run_functional_pipeline():
    # # 04 — Functional Transformation Pipeline
    #
    # Demonstrates the functional composition pattern for building PySpark pipelines
    # applied to **Tasty Bytes Consulting** transaction enrichment:
    #
    # - `DataFrame.transform(fn)` API for clean left-to-right chaining
    # - Closures / functions returning functions for parameterised transforms
    # - Dynamic `when` chains built from configuration lists
    # - Join-based enrichment encapsulated as transform functions
    # - Inline validation steps integrated into the pipeline
    # - ETL timestamp metadata pattern

    import sys
    import os
    from pyspark.sql import SparkSession, DataFrame
    from pyspark.sql import functions as F
    from pyspark.sql.types import StringType

    # Point Reads at the Stage: the local data folder is replaced by the stage.
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    accounts_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "accounts.csv"))
    # SCOS: [SPRKCNTPY3200-IO] spark_io_detect: file I/O — read from a path variable; on SCOS this must go through a Snowflake stage/table (external stage, storage integration, or COPY INTO an internal stage).
    transactions_df = spark.read.option("header", "true").option("inferSchema", "true").csv(os.path.join(DATA_DIR, "transactions.csv"))

    print(f"Company : Tasty Bytes Consulting")
    print(f"Spark   : {spark.version}")
    print(f"Rows    : {transactions_df.count()} transactions loaded")

    # ## 1. The `transform` API — simple column derivation
    #
    # `df.transform(fn)` applies a function `fn(df) -> df` to a DataFrame.
    # It is syntactic sugar for `fn(df)` but enables clean left-to-right chaining.
    #
    # Here we categorize transaction amounts into size bands.

    def with_amount_category(df: DataFrame) -> DataFrame:
        '''Categorize transaction amounts into size bands.'''
        return df.withColumn(
            'amount_category',
            F.when(F.col('amount') < 50, 'small')
             .when(F.col('amount') < 500, 'medium')
             .otherwise('large'),
        )

    transactions_df.transform(with_amount_category).select(
        'transaction_id', 'account_id', 'amount', 'transaction_type',
        'merchant_category', 'amount_category',
    ).show(10, truncate=False)

    # ## 2. Parameterised transforms — functions returning functions
    #
    # A closure captures parameters and returns a `DataFrame -> DataFrame` function,
    # making each transform configurable without losing composability.

    def with_txn_type_label(col_name: str = 'transaction_type', output_col: str = 'txn_type_label'):
        '''Map transaction_type codes to descriptive labels.'''
        def _(df: DataFrame) -> DataFrame:
            return df.withColumn(
                output_col,
                F.when(F.col(col_name) == 'DEBIT',    'Outflow \u2014 Debit Purchase')
                 .when(F.col(col_name) == 'CREDIT',   'Inflow \u2014 Credit/Deposit')
                 .when(F.col(col_name) == 'TRANSFER', 'Transfer \u2014 Peer/Account')
                 .otherwise('Other'),
            )
        return _


    def with_null_filled(column: str, default):
        '''Fill nulls in *column* with *default*.'''
        def _(df: DataFrame) -> DataFrame:
            return df.withColumn(
                column,
                F.when(F.col(column).isNull(), F.lit(default)).otherwise(F.col(column)),
            )
        return _


    def with_parsed_date(date_col: str = 'transaction_date', output_col: str = 'txn_date'):
        '''Parse date string to DateType.'''
        def _(df: DataFrame) -> DataFrame:
            return df.withColumn(output_col, F.to_date(F.col(date_col), 'yyyy-MM-dd'))
        return _


    def with_year_month(date_col: str = 'txn_date', output_col: str = 'year_month'):
        '''Extract year-month string from a date column.'''
        def _(df: DataFrame) -> DataFrame:
            return df.withColumn(output_col, F.date_format(F.col(date_col), 'yyyy-MM'))
        return _


    def with_etl_timestamp(df: DataFrame) -> DataFrame:
        '''Append pipeline run timestamp as etl_updated_dt.'''
        return df.withColumn('etl_updated_dt', F.current_timestamp())


    print('Transform functions defined.')

    # ## 3. Chained pipeline using `.transform()`
    #
    # Chain transforms left-to-right: fill nulls \u2192 amount_category \u2192 txn_type_label \u2192 parsed_date \u2192 year_month \u2192 etl_timestamp.

    enriched_df = (
        transactions_df
        .transform(with_null_filled('amount', 0.0))
        .transform(with_amount_category)
        .transform(with_txn_type_label())
        .transform(with_parsed_date())
        .transform(with_year_month())
        .transform(with_etl_timestamp)
    )

    print('=== Enriched Transactions ===')
    enriched_df.select(
        'transaction_id', 'account_id',
        'transaction_type', 'txn_type_label',
        'amount', 'amount_category', 'year_month',
    ).show(12, truncate=False)

    # ## 4. Dynamic `when` chain from configuration
    #
    # Build a merchant category classification from a config list at runtime, mirroring
    # real-world patterns where mappings are driven by config files or lookup tables.

    category_label_map = [
        ('GROCERIES',     'Essential \u2014 Food & Household'),
        ('DINING',        'Lifestyle \u2014 Food & Drink'),
        ('TRAVEL',        'Lifestyle \u2014 Travel & Transport'),
        ('RETAIL',        'Discretionary \u2014 Shopping'),
        ('UTILITIES',     'Essential \u2014 Bills & Services'),
        ('HEALTHCARE',    'Essential \u2014 Medical'),
        ('ENTERTAINMENT', 'Lifestyle \u2014 Entertainment'),
    ]


    def with_label_from_map(source_col: str, mapping: list, output_col: str = None):
        '''Build a when/otherwise chain from a list of (match_value, label) tuples.'''
        out = output_col or (source_col + '_label')

        def _(df: DataFrame) -> DataFrame:
            if not mapping:
                return df.withColumn(out, F.lit(None).cast(StringType()))
            condition = F.when(F.col(source_col) == mapping[0][0], mapping[0][1])
            for match_val, label in mapping[1:]:
                condition = condition.when(F.col(source_col) == match_val, label)
            condition = condition.otherwise(F.lit('Unknown'))
            return df.withColumn(out, condition)
        return _


    category_enriched_df = enriched_df.transform(
        with_label_from_map('merchant_category', category_label_map, 'category_label')
    )

    print('=== Merchant Category Classification ===')
    category_enriched_df.select('transaction_id', 'merchant_category', 'category_label').show(15, truncate=False)

    # ## 5. Join-based enrichment as transforms
    #
    # Encapsulate joins inside transform functions for a readable main pipeline
    # and independently testable enrichment steps.

    def with_account_info(accounts_df: DataFrame):
        '''Left join on account_id; bring in customer_name, account_type, credit_limit, status.'''
        account_lookup = accounts_df.select(
            'account_id', 'customer_name', 'account_type', 'credit_limit', 'status',
        )

        def _(df: DataFrame) -> DataFrame:
            return df.join(account_lookup, on='account_id', how='left')
        return _


    fully_enriched_df = (
        category_enriched_df
        .transform(with_account_info(accounts_df))
    )

    print('=== Fully Enriched Transactions ===')
    fully_enriched_df.select(
        'transaction_id', 'account_id', 'customer_name', 'account_type',
        'credit_limit', 'status', 'amount', 'category_label',
    ).show(10, truncate=False)

    # ## 6. Validation integrated into the pipeline
    #
    # Inline validation steps raise an error early rather than propagating
    # bad data to downstream tables.

    def validate_columns(required: list):
        '''Assert required columns exist; raise ValueError if any are missing.'''
        def _(df: DataFrame) -> DataFrame:
            missing = [c for c in required if c not in df.columns]
            if missing:
                raise ValueError(f'Pipeline validation failed \u2014 missing columns: {missing}')
            print(f'Column validation passed: {required}')
            return df
        return _


    def validate_no_nulls_on(columns: list):
        '''Assert none of *columns* contain null values.'''
        def _(df: DataFrame) -> DataFrame:
            for c in columns:
                n = df.filter(F.col(c).isNull()).count()
                if n > 0:
                    raise ValueError(f'Validation failed \u2014 column {c} has {n} null(s).')
            print(f'No-null validation passed for: {columns}')
            return df
        return _


    required_cols = [
        'transaction_id', 'account_id', 'amount',
        'amount_category', 'txn_type_label', 'year_month',
        'category_label', 'customer_name', 'account_type',
    ]

    validated_df = (
        transactions_df
        .transform(validate_columns(['transaction_id', 'account_id', 'amount', 'transaction_type']))
        .transform(with_null_filled('amount', 0.0))
        .transform(with_amount_category)
        .transform(with_txn_type_label())
        .transform(with_parsed_date())
        .transform(with_year_month())
        .transform(with_label_from_map('merchant_category', category_label_map, 'category_label'))
        .transform(with_account_info(accounts_df))
        .transform(validate_columns(required_cols))
        .transform(validate_no_nulls_on(['transaction_id', 'account_id']))
        .transform(with_etl_timestamp)
    )

    print(f'\nFull pipeline completed successfully: {validated_df.count()} rows')
    validated_df.select(
        'transaction_id', 'account_id', 'customer_name', 'txn_type_label',
        'amount', 'amount_category', 'category_label', 'account_type',
    ).show(10, truncate=False)


if __name__ == "__main__":
    from snowflake import snowpark_connect

    spark = snowpark_connect.init_spark_session()
    spark.conf.set("spark.sql.shuffle.partitions", "4")
    # SCOS: [SPRKCNTPY4002-Fixed] sparkcontext_noop_comment_out_rewrite: commented out sparkContext.setLogLevel() — no SCOS equivalent (log verbosity is not user-configurable on Snowflake warehouses)
    # spark.sparkContext.setLogLevel("WARN")
    run_scd_patterns()
    run_functional_pipeline()
    spark.stop()
