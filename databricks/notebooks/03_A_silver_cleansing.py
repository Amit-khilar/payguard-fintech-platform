# Databricks notebook source
# 02_silver_cleansing: Deduplicate & Standardize Payment Authorizations -> External Silver Table
from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp, row_number, to_date, to_timestamp
from pyspark.sql.window import Window

silver_base = "abfss://secondary-storage@adlspayguard02.dfs.core.windows.net/silver"
silver_table_path = f"{silver_base}/fact_payment_authorizations"

# 1. Create Silver schema inside existing catalog (adb_payguard_dev)
spark.sql("CREATE SCHEMA IF NOT EXISTS payguard_fintech_silver")

# 2. Pre-register EXTERNAL Silver Delta table
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS payguard_fintech_silver.fact_payment_authorizations (
        transaction_id STRING,
        merchant_id STRING,
        payment_method STRING,
        payment_status STRING,
        auth_amount DOUBLE,
        currency STRING,
        customer_phone STRING,
        upi_id STRING,
        card_last_four STRING,
        client_ip STRING,
        event_timestamp TIMESTAMP,
        event_date DATE,
        _source_file STRING,
        _silver_processed_at TIMESTAMP
    )
    USING DELTA
    PARTITIONED BY (event_date)
    LOCATION '{silver_table_path}'
""")

# 3. Read Bronze, enforce data quality rules, and deduplicate network retries on transaction_id
bronze_df = spark.table("payguard_fintech_bronze.payment_auth_events")

dedup_window = Window.partitionBy("transaction_id").orderBy(col("_ingested_at").asc())

clean_auth_df = (
    bronze_df
    .filter(col("transaction_id").isNotNull() & (col("auth_amount") > 0))
    .withColumn("event_timestamp", to_timestamp(col("event_timestamp")))
    .withColumn("event_date", to_date(col("event_timestamp")))
    .withColumn("_rn", row_number().over(dedup_window))
    .filter(col("_rn") == 1)
    .drop("_rn", "_ingested_at", "_rescued_data")
    .withColumn("_silver_processed_at", current_timestamp())
)

# 4. Idempotent Delta MERGE into External Silver Table
silver_target = DeltaTable.forName(spark, "payguard_fintech_silver.fact_payment_authorizations")

(
    silver_target.alias("t")
    .merge(clean_auth_df.alias("s"), "t.transaction_id = s.transaction_id")
    .whenNotMatchedInsertAll()
    .execute()
)

# 5. Verify deduplication (247 Bronze -> 238 unique Silver rows) & EXTERNAL status
display(spark.sql("""
    SELECT 
        (SELECT COUNT(*) FROM payguard_fintech_bronze.payment_auth_events) AS bronze_raw_rows,
        (SELECT COUNT(*) FROM payguard_fintech_silver.fact_payment_authorizations) AS silver_unique_rows
"""))
display(spark.sql("DESCRIBE EXTENDED payguard_fintech_silver.fact_payment_authorizations"))