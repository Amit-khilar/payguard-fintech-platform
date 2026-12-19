# Databricks notebook source
# 05_resolve_bank_breaks.py: Auto-resolve AMOUNT_MISMATCH breaks in Azure SQL (sqldb-payguard)
import pyodbc
import time
from pyspark.sql.functions import col

# 1. Fetch active AMOUNT_MISMATCH breaks from Gold
breaks_df = (
    spark.table("payguard_fintech_gold.vw_reconciliation_breaks")
    .filter(col("recon_status") == "AMOUNT_MISMATCH")
    .select("transaction_id", "auth_amount", "clearing_amount")
)

breaks_list = breaks_df.collect()

if not breaks_list:
    print("No AMOUNT_MISMATCH breaks found in Gold. Nothing to adjust.")
else:
    print(f"Found {len(breaks_list)} AMOUNT_MISMATCH break(s). Connecting to Azure SQL...")

    SQL_SERVER = dbutils.secrets.get(scope="payguard-sc-dev", key="sql-server")
    SQL_DB = dbutils.secrets.get(scope="payguard-sc-dev", key="sqldb")
    SQL_USER = dbutils.secrets.get(scope="payguard-sc-dev", key="sql-user")
    SQL_PASS = dbutils.secrets.get(scope="payguard-sc-dev", key="sql-password")

    # Retry on transient 40613 (database unavailable / serverless DB resuming)
    for attempt in range(1, 7):
        try:
            conn = pyodbc.connect(
                "Driver={ODBC Driver 18 for SQL Server};"
                f"Server=tcp:{SQL_SERVER},1433;Database={SQL_DB};"
                f"Uid={SQL_USER};Pwd={SQL_PASS};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=120;",
                timeout=120,
            )
            break
        except pyodbc.Error as e:
            if "40613" not in str(e) or attempt == 6:
                raise
            print(f"Database not yet available (attempt {attempt}/6). Retrying in 30s...")
            time.sleep(30)
    cursor = conn.cursor()

    try:
        # 2. Fetch current ADF watermark so adjusted timestamps are strictly greater than last_watermark_value
        cursor.execute("""
            SELECT last_watermark_value
            FROM dbo.etl_watermarks
            WHERE table_name = 'dbo.partner_bank_clearing';
        """)
        row = cursor.fetchone()
        current_wm = row[0] if row else None

        # 3. Post supplemental bank adjustment credit for each mismatched transaction
        update_sql = """
            UPDATE dbo.partner_bank_clearing
            SET
                clearing_amount = ?,
                interchange_fee = ROUND(? * 0.0075, 2),
                net_clearing_amount = ROUND(? - (? * 0.0075), 2),
                clearing_status = 'ADJUSTED_CLEARED',
                clearing_received_timestamp = CASE
                    WHEN ? IS NOT NULL AND ? >= SYSUTCDATETIME() THEN DATEADD(SECOND, 10, ?)
                    ELSE SYSUTCDATETIME()
                END
            WHERE transaction_id = ?;
        """

        updated_count = 0
        for b in breaks_list:
            tx_id = b["transaction_id"]
            exact_amt = float(b["auth_amount"])
            old_amt = float(b["clearing_amount"])

            cursor.execute(
                update_sql,
                exact_amt,
                exact_amt,
                exact_amt,
                exact_amt,
                current_wm,
                current_wm,
                current_wm,
                tx_id,
            )
            updated_count += cursor.rowcount
            print(f"Adjusted {tx_id}: {old_amt:.2f} -> {exact_amt:.2f} INR (ADJUSTED_CLEARED)")

        conn.commit()
        print(f"\nSuccessfully posted {updated_count} adjustment(s) in dbo.partner_bank_clearing.")
    finally:
        cursor.close()
        conn.close()