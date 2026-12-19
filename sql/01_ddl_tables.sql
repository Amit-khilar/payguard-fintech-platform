-- 1. Partner Bank Clearing Table (Simulates HDFC/ICICI T+1 & T+2 Cut-Off Feed)
CREATE TABLE dbo.partner_bank_clearing (
    clearing_record_id VARCHAR(64) PRIMARY KEY,
    transaction_id VARCHAR(64) NOT NULL,
    bank_reference_number VARCHAR(64) NOT NULL,
    partner_bank_code VARCHAR(20) NOT NULL,
    clearing_amount DECIMAL(12, 2) NOT NULL,
    interchange_fee DECIMAL(10, 2) NOT NULL,
    net_clearing_amount DECIMAL(12, 2) NOT NULL,
    clearing_status VARCHAR(30) NOT NULL,
    settlement_cycle_date DATE NOT NULL,
    cutoff_batch_tag VARCHAR(30) NULL,          -- 'BATCH_1_PRE_CUTOFF' vs 'BATCH_2_POST_CUTOFF'
    expected_settlement_cycle VARCHAR(10) NULL, -- 'T+1' vs 'T+2'
    clearing_received_timestamp DATETIME2(3) NOT NULL
);

CREATE NONCLUSTERED INDEX IX_partner_bank_clearing_watermark
ON dbo.partner_bank_clearing (clearing_received_timestamp)
INCLUDE (transaction_id, clearing_amount, interchange_fee, net_clearing_amount, clearing_status, settlement_cycle_date);

-- 2. Merchant Master Table (Source for SCD Type 2 Dimension)
CREATE TABLE dbo.src_merchants (
    merchant_id VARCHAR(32) PRIMARY KEY,
    merchant_name VARCHAR(120) NOT NULL,
    business_category VARCHAR(60) NOT NULL,
    mdr_rate DECIMAL(5, 4) NOT NULL,
    risk_tier VARCHAR(20) NOT NULL,
    settlement_account_last4 VARCHAR(4) NOT NULL,
    updated_at DATETIME2(3) NOT NULL DEFAULT SYSUTCDATETIME()
);

-- 3. ADF Watermark Control Table & Stored Procedure
CREATE TABLE dbo.etl_watermarks (
    table_name VARCHAR(100) PRIMARY KEY,
    watermark_column VARCHAR(100) NOT NULL,
    last_watermark_value DATETIME2(3) NOT NULL,
    last_updated_at DATETIME2(3) DEFAULT SYSUTCDATETIME()
);