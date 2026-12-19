# Databricks notebook source
# 04_gold_reconciliation: Two-Way Reconciliation Ledger, Merchant Payouts & Fraud Velocity Alerts
from delta.tables import DeltaTable
from pyspark.sql.functions import (
    col, count, current_timestamp, expr, lit, round as spark_round, sum as spark_sum, when, window
)

gold_base = "abfss://secondary-storage@adlspayguard02.dfs.core.windows.net/gold"
ledger_path = f"{gold_base}/settlement_reconciliation_ledger"
merchant_summary_path = f"{gold_base}/merchant_daily_settlement"
breaks_path = f"{gold_base}/reconciliation_breaks"
fraud_alerts_path = f"{gold_base}/fraud_velocity_alerts"

# 1. Create Gold schema inside existing catalog (adb_payguard_dev)
spark.sql("CREATE SCHEMA IF NOT EXISTS payguard_fintech_gold")

# 2. Pre-register EXTERNAL Gold Delta tables
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS payguard_fintech_gold.settlement_reconciliation_ledger (
        transaction_id STRING,
        merchant_id STRING,
        payment_method STRING,
        auth_amount DOUBLE,
        event_timestamp TIMESTAMP,
        event_date DATE,
        clearing_record_id STRING,
        bank_reference_number STRING,
        partner_bank_code STRING,
        clearing_amount DOUBLE,
        interchange_fee DOUBLE,
        settlement_cycle_date DATE,
        recon_status STRING,
        payout_status STRING,
        net_merchant_payout DOUBLE,
        last_reconciled_at TIMESTAMP
    )
    USING DELTA
    LOCATION '{ledger_path}'
""")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS payguard_fintech_gold.fraud_velocity_alerts (
        alert_id STRING,
        merchant_id STRING,
        window_start TIMESTAMP,
        window_end TIMESTAMP,
        tx_count BIGINT,
        total_window_amount DOUBLE,
        risk_severity STRING,
        detected_at TIMESTAMP
    )
    USING DELTA
    LOCATION '{fraud_alerts_path}'
""")

# 3. Check if Silver bank clearing table exists yet (Track B runs next)
bank_table_exists = spark.catalog.tableExists("payguard_fintech_silver.fact_bank_clearing")

auth_df = (
    spark.table("payguard_fintech_silver.fact_payment_authorizations")
    .filter("event_date >= current_date() - INTERVAL 7 DAYS")
    .alias("a")
)

if bank_table_exists:
    bank_df = spark.table("payguard_fintech_silver.fact_bank_clearing").alias("b")
    joined_df = auth_df.join(bank_df, col("a.transaction_id") == col("b.transaction_id"), "left")
else:
    # Day T view before Track B bank clearing arrives
    joined_df = (
        auth_df
        .withColumn("b_transaction_id", lit(None).cast("string"))
        .withColumn("clearing_record_id", lit(None).cast("string"))
        .withColumn("bank_reference_number", lit(None).cast("string"))
        .withColumn("partner_bank_code", lit(None).cast("string"))
        .withColumn("clearing_amount", lit(None).cast("double"))
        .withColumn("interchange_fee", lit(None).cast("double"))
        .withColumn("settlement_cycle_date", lit(None).cast("date"))
    )

bank_id_col = col("b.transaction_id") if bank_table_exists else col("b_transaction_id")
clear_amt_col = col("b.clearing_amount") if bank_table_exists else col("clearing_amount")
interchange_col = col("b.interchange_fee") if bank_table_exists else col("interchange_fee")

# 4. Classify reconciliation & payout states (using 5-minute SLA window for lab testing)
recon_candidates = joined_df.select(
    col("a.transaction_id"),
    col("a.merchant_id"),
    col("a.payment_method"),
    col("a.auth_amount"),
    col("a.event_timestamp"),
    col("a.event_date"),
    col("clearing_record_id"),
    col("bank_reference_number"),
    col("partner_bank_code"),
    clear_amt_col.alias("clearing_amount"),
    interchange_col.alias("interchange_fee"),
    col("settlement_cycle_date"),
    when(
        bank_id_col.isNotNull() & (expr("ABS(a.auth_amount - clearing_amount) <= 0.01")),
        lit("PERFECT_MATCH"),
    )
    .when(bank_id_col.isNotNull(), lit("AMOUNT_MISMATCH"))
    .when(
        col("a.event_timestamp") >= expr("current_timestamp() - INTERVAL 5 MINUTES"),
        lit("PENDING_T1_CLEARING"),
    )
    .otherwise(lit("UNRECONCILED_MISSING_BANK"))
    .alias("recon_status"),
    when(
        bank_id_col.isNotNull() & (expr("ABS(a.auth_amount - clearing_amount) <= 0.01")),
        lit("READY_FOR_PAYOUT"),
    )
    .otherwise(lit("HOLD"))
    .alias("payout_status"),
    when(
        bank_id_col.isNotNull() & (expr("ABS(a.auth_amount - clearing_amount) <= 0.01")),
        spark_round(clear_amt_col - interchange_col - (clear_amt_col * lit(0.015)), 2),
    )
    .otherwise(lit(0.0))
    .alias("net_merchant_payout"),
    current_timestamp().alias("last_reconciled_at"),
)

# 5. Idempotent Delta MERGE into Gold Settlement Ledger
ledger_target = DeltaTable.forName(spark, "payguard_fintech_gold.settlement_reconciliation_ledger")

(
    ledger_target.alias("t")
    .merge(recon_candidates.alias("s"), "t.transaction_id = s.transaction_id")
    .whenMatchedUpdate(
        condition="t.payout_status <> 'PAID_OUT'",
        set={
            "clearing_record_id": "s.clearing_record_id",
            "bank_reference_number": "s.bank_reference_number",
            "partner_bank_code": "s.partner_bank_code",
            "clearing_amount": "s.clearing_amount",
            "interchange_fee": "s.interchange_fee",
            "settlement_cycle_date": "s.settlement_cycle_date",
            "recon_status": "s.recon_status",
            "payout_status": "s.payout_status",
            "net_merchant_payout": "s.net_merchant_payout",
            "last_reconciled_at": "s.last_reconciled_at",
        },
    )
    .whenNotMatchedInsertAll()
    .execute()
)

# 6. Build Gold Fraud Velocity Alerts (5-minute tumbling/sliding window >= 4 high-value txns)
fraud_df = (
    spark.table("payguard_fintech_silver.fact_payment_authorizations")
    .filter("auth_amount >= 25000")
    .groupBy(col("merchant_id"), window(col("event_timestamp"), "5 minutes", "1 minute").alias("w"))
    .agg(
        count("transaction_id").alias("tx_count"),
        spark_round(spark_sum("auth_amount"), 2).alias("total_window_amount"),
    )
    .filter("tx_count >= 4")
    .select(
        expr("concat('FRD_', merchant_id, '_', unix_timestamp(w.start))").alias("alert_id"),
        col("merchant_id"),
        col("w.start").alias("window_start"),
        col("w.end").alias("window_end"),
        col("tx_count"),
        col("total_window_amount"),
        lit("HIGH_VELOCITY_BURST").alias("risk_severity"),
        current_timestamp().alias("detected_at"),
    )
    .dropDuplicates(["alert_id"])
)

fraud_df.write.format("delta").mode("overwrite").save(fraud_alerts_path)

# 7. Create/Refresh Gold Views for Merchant Payouts & Exception Breaks
spark.sql("""
    CREATE OR REPLACE VIEW payguard_fintech_gold.vw_merchant_daily_settlement AS
    SELECT
        event_date AS settlement_date,
        merchant_id,
        COUNT(*) AS cleared_tx_count,
        ROUND(SUM(clearing_amount), 2) AS gross_cleared_amount,
        ROUND(SUM(interchange_fee), 2) AS total_interchange_fee,
        ROUND(SUM(net_merchant_payout), 2) AS net_payable_to_merchant
    FROM payguard_fintech_gold.settlement_reconciliation_ledger
    WHERE recon_status = 'PERFECT_MATCH'
    GROUP BY event_date, merchant_id
""")

spark.sql("""
    CREATE OR REPLACE VIEW payguard_fintech_gold.vw_reconciliation_breaks AS
    SELECT *
    FROM payguard_fintech_gold.settlement_reconciliation_ledger
    WHERE recon_status IN ('UNRECONCILED_MISSING_BANK', 'AMOUNT_MISMATCH')
""")

# 8. Inspect Day T Gold Results
display(spark.sql("""
    SELECT recon_status, payout_status, COUNT(*) AS tx_count, ROUND(SUM(auth_amount), 2) AS total_auth_inr
    FROM payguard_fintech_gold.settlement_reconciliation_ledger
    GROUP BY recon_status, payout_status
"""))
display(spark.sql("SELECT * FROM payguard_fintech_gold.fraud_velocity_alerts"))