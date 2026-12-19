# Databricks notebook source
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone
import pyodbc
from faker import Faker
 
fake = Faker("en_IN")
 
# --- CONFIGURATION ---
STORAGE_ACCOUNT = "adlspayguard02"
CONTAINER_NAME = "landing"  # Matches your ADLS landing container
LANDING_FOLDER = "stream_landing"
BASE_ABFSS_PATH = f"abfss://{CONTAINER_NAME}@{STORAGE_ACCOUNT}.dfs.core.windows.net/{LANDING_FOLDER}"
 
SQL_SERVER = dbutils.secrets.get(scope="payguard-secret-scope", key="sqlserver")
SQL_DB = dbutils.secrets.get(scope="payguard-secret-scope", key="sqldb")
SQL_USER = dbutils.secrets.get(scope="payguard-secret-scope", key="sql-user")
SQL_PASS = dbutils.secrets.get(scope="payguard-secret-scope", key="sql-password")
 
RUN_DURATION_SECONDS = 3600   # 1 hour simulation
CUTOFF_MINUTE = 45            # Min 0-45 = Pre-Cut-Off (T+1), Min 46-60 = Post-Cut-Off (T+2)
MIN_SLEEP_SECONDS = 30
MAX_SLEEP_SECONDS = 180
# ---------------------
 
MERCHANT_IDS = ["MERC_IND_001", "MERC_IND_002", "MERC_IND_003", "MERC_IND_004", "MERC_IND_005"]
PAYMENT_METHODS = ["UPI", "CREDIT_CARD", "DEBIT_CARD", "NET_BANKING"]
PARTNER_BANKS = ["HDFC", "ICICI", "SBIN", "AXIS", "KOTAK"]
 
 
def get_sql_conn(retries: int = 6, wait_seconds: int = 20):
    for attempt in range(1, retries + 1):
        try:
            return pyodbc.connect(
                "Driver={ODBC Driver 18 for SQL Server};"
                f"Server=tcp:{SQL_SERVER},1433;Database={SQL_DB};"
                f"Uid={SQL_USER};Pwd={SQL_PASS};Encrypt=yes;TrustServerCertificate=no;Connection Timeout=120;",
                timeout=120,
            )
        except pyodbc.Error as ex:
            # 40613: Azure SQL database not currently available (e.g. serverless resuming from auto-pause)
            if "40613" in str(ex) and attempt < retries:
                print(f"SQL database not available yet (attempt {attempt}/{retries}); retrying in {wait_seconds}s...")
                time.sleep(wait_seconds)
            else:
                raise
 
 
def build_batch(batch_num: int):
    records = []
    for _ in range(random.randint(15, 35)):
        tx_id = str(uuid.uuid4())
        method = random.choice(PAYMENT_METHODS)
        amount = round(random.uniform(100.0, 12000.0), 2)
        event = {
            "transaction_id": tx_id,
            "merchant_id": random.choice(MERCHANT_IDS),
            "payment_method": method,
            "payment_status": "AUTHORIZED",
            "auth_amount": amount,
            "currency": "INR",
            "customer_phone": random.choice("6789") + "".join(random.choices("0123456789", k=9)),
            "upi_id": f"{fake.user_name()}@okicici" if method == "UPI" else None,
            "card_last_four": str(random.randint(1000, 9999)) if method != "UPI" else None,
            "client_ip": fake.ipv4(),
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
        }
        records.append(event)
        # 3% network retry duplicate (emitted to ADLS only; bank SQL stays unique)
        if random.random() < 0.03:
            records.append(event)
 
    # Batch 3: Inject 5 rapid ₹49,999 transactions to trigger sliding-window fraud alert
    if batch_num == 3:
        for _ in range(5):
            records.append({
                "transaction_id": str(uuid.uuid4()),
                "merchant_id": "MERC_IND_005",
                "payment_method": "UPI",
                "payment_status": "AUTHORIZED",
                "auth_amount": 49999.00,
                "currency": "INR",
                "customer_phone": "9876543210",
                "upi_id": "velocity.burst@okaxis",
                "card_last_four": None,
                "client_ip": fake.ipv4(),
                "event_timestamp": datetime.now(timezone.utc).isoformat(),
            })
    return records
 
 
def main():
    start_time = time.time()
    end_time = start_time + RUN_DURATION_SECONDS
    batch_num = 0
    sql_conn = get_sql_conn()
    cursor = sql_conn.cursor()
 
    insert_sql = """
    INSERT INTO dbo.partner_bank_clearing (
        clearing_record_id, transaction_id, bank_reference_number,
        partner_bank_code, clearing_amount, interchange_fee,
        net_clearing_amount, clearing_status, settlement_cycle_date,
        cutoff_batch_tag, expected_settlement_cycle, clearing_received_timestamp
    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'CLEARED', ?, ?, ?, ?);
    """
 
    print("Starting 1-hour PayGuard ADLS + Cut-Off Bank Simulator...")
    try:
        while time.time() < end_time:
            batch_num += 1
            elapsed_mins = (time.time() - start_time) / 60.0
            events = build_batch(batch_num)
 
            # 1. Write 100% of events to ADLS Gen2 using cluster Spark config via dbutils.fs.put
            ts_tag = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
            file_name = f"auth_{ts_tag}_{uuid.uuid4().hex[:6]}.json"
            full_abfss_path = f"{BASE_ABFSS_PATH}/{file_name}"
            ndjson_body = "\n".join(json.dumps(e) for e in events)
            dbutils.fs.put(full_abfss_path, ndjson_body, overwrite=True)
 
            # 2. Write 100% unique transactions to Azure SQL with Cut-Off Rollover Tagging
            seen_ids = set()
            now_utc = datetime.now(timezone.utc)
            is_pre_cutoff = elapsed_mins <= CUTOFF_MINUTE 
 
            for idx, e in enumerate(events):
                if e["transaction_id"] in seen_ids:
                    continue
                seen_ids.add(e["transaction_id"])
 
                # Inject 1 deliberate ₹25.00 amount mismatch on Batch 2 for break testing
                cleared_amt = round(e["auth_amount"] - 25.00, 2) if (batch_num == 2 and idx == 0) else e["auth_amount"]
                interchange = round(cleared_amt * 0.0075, 2)
                net_amt = round(cleared_amt - interchange, 2)
 
                if is_pre_cutoff:
                    clearing_ts = now_utc
                    cycle_date = (now_utc + timedelta(days=1)).date()
                    batch_tag = "BATCH_1_PRE_CUTOFF"
                    exp_cycle = "T+1"
                else:
                    # Post-cutoff rows arrive +24h later so T+1 ADF run leaves them pending until T+2
                    clearing_ts = now_utc + timedelta(hours=24)
                    cycle_date = (now_utc + timedelta(days=2)).date()
                    batch_tag = "BATCH_2_POST_CUTOFF"
                    exp_cycle = "T+2"
 
                cursor.execute(
                    insert_sql,
                    f"CLR_{uuid.uuid4().hex[:24]}",
                    e["transaction_id"],
                    f"BRN{random.randint(1000000000, 9999999999)}",
                    random.choice(PARTNER_BANKS),
                    cleared_amt,
                    interchange,
                    net_amt,
                    cycle_date,
                    batch_tag,
                    exp_cycle,
                    clearing_ts.replace(tzinfo=None),
                )
            sql_conn.commit()
 
            print(f"[Batch #{batch_num} | {batch_tag}] Wrote {file_name} ({len(events)} raw events, {len(seen_ids)} unique bank rows)")
            if time.time() >= end_time:
                break
            time.sleep(random.randint(MIN_SLEEP_SECONDS, MAX_SLEEP_SECONDS))
    finally:
        cursor.close()
        sql_conn.close()
 
 
if __name__ == "__main__":
    main()