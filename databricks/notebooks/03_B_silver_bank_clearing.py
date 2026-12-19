# Databricks notebook source
# 02b_silver_bank_clearing: Incremental Auto Loader + Idempotent Delta MERGE -> External Silver Table
from delta.tables import DeltaTable
from pyspark.sql.functions import col, current_timestamp, row_number, to_date, to_timestamp
from pyspark.sql.window import Window

adf_parquet_landing_path = "abfss://landing@adlspayguard02.dfs.core.windows.net/sql_incremental/partner_bank_clearing/"
silver_base = "abfss://secondary-storage@adlspayguard02.dfs.core.windows.net/silver"

bank_silver_path = f"{silver_base}/fact_bank_clearing"
checkpoint_path = f"{silver_base}/_checkpoints/fact_bank_clearing"
schema_path = f"{silver_base}/_schemas/fact_bank_clearing"

# 1. Pre-register EXTERNAL Silver Delta table in adb_payguard_dev.payguard_fintech_silver
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS payguard_fintech_silver.fact_bank_clearing (
        clearing_record_id STRING,
        transaction_id STRING,
        bank_reference_number STRING,
        partner_bank_code STRING,
        clearing_amount DOUBLE,
        interchange_fee DOUBLE,
        net_clearing_amount DOUBLE,
        clearing_status STRING,
        settlement_cycle_date DATE,
        cutoff_batch_tag STRING,
        expected_settlement_cycle STRING,
        clearing_received_timestamp TIMESTAMP,
        _silver_processed_at TIMESTAMP
    )
    USING DELTA
    LOCATION '{bank_silver_path}'
""")

# 2. Micro-batch function: deduplicate new batch & MERGE into External Silver table
def merge_bank_microbatch(microbatch_df, batch_id):
    if microbatch_df.isEmpty():
        return

    dedup_win = Window.partitionBy("transaction_id").orderBy(col("clearing_received_timestamp").desc())

    clean_df = (
        microbatch_df
        .filter(col("transaction_id").isNotNull())
        .withColumn("settlement_cycle_date", to_date(col("settlement_cycle_date")))
        .withColumn("clearing_received_timestamp", to_timestamp(col("clearing_received_timestamp")))
        .withColumn("_rn", row_number().over(dedup_win))
        .filter(col("_rn") == 1)
        .drop("_rn", "_rescued_data")
        .withColumn("_silver_processed_at", current_timestamp())
    )

    bank_target = DeltaTable.forName(spark, "payguard_fintech_silver.fact_bank_clearing")
    (
        bank_target.alias("t")
        .merge(clean_df.alias("s"), "t.transaction_id = s.transaction_id")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )

# 3. Stream ONLY newly arrived Parquet files from ADF landing folder
bank_stream = (
    spark.readStream
    .format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", schema_path)
    .load(adf_parquet_landing_path)
)

query = (
    bank_stream.writeStream
    .foreachBatch(merge_bank_microbatch)
    .option("checkpointLocation", checkpoint_path)
    .trigger(availableNow=True)
    .start()
)

query.awaitTermination()

# 4. Verify row counts per cut-off batch
display(spark.sql("""
    SELECT cutoff_batch_tag, expected_settlement_cycle, COUNT(*) AS silver_bank_rows
    FROM payguard_fintech_silver.fact_bank_clearing
    GROUP BY cutoff_batch_tag, expected_settlement_cycle
"""))