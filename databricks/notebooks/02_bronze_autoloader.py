# Databricks notebook source
# 01_bronze_autoloader: Ingest raw JSON payment events -> Unity Catalog External Bronze Table
from pyspark.sql.functions import current_timestamp, col

landing_path = "abfss://landing@adlspayguard02.dfs.core.windows.net/stream_landing/"
bronze_base = "abfss://secondary-storage@adlspayguard02.dfs.core.windows.net/bronze"

table_path = f"{bronze_base}/payment_auth_events"
checkpoint_path = f"{bronze_base}/_checkpoints/payment_auth_events"
schema_path = f"{bronze_base}/_schemas/payment_auth_events"

# 1. Use your existing default catalog (no new catalog created) and create the Bronze schema
active_catalog = spark.sql("SELECT current_catalog()").first()[0]
print(f"Using existing catalog: {active_catalog}")

spark.sql("CREATE SCHEMA IF NOT EXISTS payguard_fintech_bronze")

# 2. Pre-register the EXTERNAL Delta table in Unity Catalog (auto-creates bronze/payment_auth_events folder)
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS payguard_fintech_bronze.payment_auth_events (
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
        event_timestamp STRING,
        _ingested_at TIMESTAMP,
        _source_file STRING
    )
    USING DELTA
    LOCATION '{table_path}'
""")

# 3. Stream raw JSON files from landing -> External Bronze Delta Table
raw_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "json")
    .option("cloudFiles.schemaLocation", schema_path)
    .option("cloudFiles.inferColumnTypes", "true")
    .load(landing_path)
    .withColumn("_ingested_at", current_timestamp())
    .withColumn("_source_file", col("_metadata.file_path"))
)

query = (
    raw_stream.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_path)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable("payguard_fintech_bronze.payment_auth_events")
)

query.awaitTermination()

# 4. Verify row count & confirm table type is EXTERNAL
display(spark.sql("SELECT COUNT(*) AS bronze_row_count FROM payguard_fintech_bronze.payment_auth_events"))
display(spark.sql("DESCRIBE EXTENDED payguard_fintech_bronze.payment_auth_events"))