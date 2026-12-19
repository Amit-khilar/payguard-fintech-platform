# PayGuard – End-to-End Azure & Databricks FinTech Settlement and Reconciliation Platform

## Project Overview

PayGuard is an end-to-end FinTech data engineering project built using **Microsoft Azure, Azure Data Factory, Azure Data Lake Storage Gen2, Azure SQL Database, and Azure Databricks**.

The platform processes payment authorization events and partner bank clearing records to perform settlement reconciliation, merchant payout calculations, and fraud velocity detection.

The solution uses a **Medallion Architecture (Bronze, Silver, and Gold)** to transform raw payment data into reliable, analytics-ready datasets.

It also implements incremental data ingestion using Azure Data Factory watermark logic and Databricks Auto Loader for file-based ingestion.

The primary objective is to build a scalable and reliable payment settlement platform that identifies successful matches, reconciliation mismatches, pending settlements, and suspicious payment activity.

---

## Business Problem

In a payment processing ecosystem, payment authorization events and partner bank clearing records may arrive at different times or contain different transaction amounts.

This creates several business challenges:

- Payment authorization and bank clearing records may not match.
- Bank settlement files may arrive after the expected settlement cut-off.
- Duplicate payment events may be generated because of network retries.
- Merchant payouts must be calculated accurately.
- Suspicious high-value transaction patterns must be identified.
- Reconciliation mismatches must be tracked and resolved.

PayGuard addresses these challenges through automated ingestion, data cleansing, reconciliation, and fraud detection pipelines.

---

## Architecture

The project uses the following Azure and Databricks services:

- **Azure SQL Database:** Stores partner bank clearing records, merchant information, and ETL watermark values.
- **Azure Data Factory:** Performs incremental extraction from Azure SQL using high-watermark logic.
- **Azure Data Lake Storage Gen2:** Stores raw source files and Bronze, Silver, and Gold Delta datasets.
- **Azure Key Vault:** Securely stores credentials and connection secrets.
- **Azure Databricks:** Performs large-scale data processing using PySpark and Delta Lake.
- **Databricks Auto Loader:** Ingests incoming NDJSON and Parquet files incrementally.
- **Unity Catalog:** Provides centralized governance and access control.
- **Databricks Lakeflow Jobs:** Orchestrates the end-to-end data pipeline.

### Architecture Flow

```mermaid
flowchart TD
    A[Payment Authorization Events] --> B[ADLS Gen2 Landing]
    C[Azure SQL Database] --> D[Azure Data Factory]
    D --> E[Incremental Extraction using Watermarks]
    E --> F[ADLS Gen2 Parquet Landing]

    B --> G[Databricks Auto Loader]
    F --> G

    G --> H[Bronze Layer]
    H --> I[Silver Layer]
    I --> J[Gold Layer]

    J --> K[Settlement Reconciliation Ledger]
    J --> L[Fraud Velocity Alerts]
    J --> M[Merchant Settlement Reporting]
    J --> N[Reconciliation Breaks]

    O[Azure Key Vault] --> P[Secure Credentials]
    P --> D
    P --> G

    Q[Unity Catalog] --> H
    Q --> I
    Q --> J
```

---

## Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Azure | Cloud infrastructure |
| Azure SQL Database | Source database and watermark management |
| Azure Data Factory | Incremental data ingestion |
| ADLS Gen2 | Data lake storage |
| Azure Key Vault | Secret management |
| Azure Databricks | Data processing |
| PySpark | Data transformation |
| Delta Lake | Reliable data storage |
| Databricks Auto Loader | Incremental file ingestion |
| Unity Catalog | Data governance |
| Databricks Lakeflow Jobs | Workflow orchestration |
| SQL | Data querying and reconciliation |

---

## Source Systems

The project uses two primary data sources.

### 1. Payment Authorization Events

Payment authorization events are generated as raw NDJSON files and delivered to the ADLS Gen2 landing container.

**Landing location:**

```text
landing/
    stream_landing/
```

These events contain payment transaction information such as:

- Transaction ID
- Merchant ID
- Payment method
- Authorization amount
- Event timestamp
- Payment authorization details

Databricks Auto Loader detects and processes newly arriving files.

### 2. Partner Bank Clearing Records

Partner bank clearing records are stored in Azure SQL Database.

The source database contains:

| Table | Purpose |
|---|---|
| `dbo.partner_bank_clearing` | Partner bank clearing transactions |
| `dbo.src_merchants` | Merchant source information |
| `dbo.etl_watermarks` | Stores incremental extraction watermarks |

Azure Data Factory extracts newly available records and writes them as Parquet files into ADLS Gen2.

**Landing location:**

```text
landing/
    sql_incremental/
        partner_bank_clearing/
```

---

## Data Ingestion Strategy

### 1. Azure Data Factory – Incremental SQL Ingestion

Azure Data Factory uses a watermark-based incremental extraction approach.

The pipeline is named:

```text
pl_ingest_sql_to_bronze
```

It uses the following activities:

1. `Lookup_Old_Watermark`
2. `Lookup_Dynamic_Cutoff_Bound`
3. `Copy_Bank_Clearing_To_ADLS`
4. `Update_Watermark`

**Pipeline execution flow:**

```text
Read Previous Watermark
        |
        v
Calculate Dynamic Cut-Off
        |
        v
Extract New Bank Records
        |
        v
Write Parquet Files to ADLS
        |
        v
Update Watermark
```

This approach avoids repeatedly extracting the entire source table.

The pipeline also supports T+1 and T+2 settlement cut-off processing.

### 2. Databricks Auto Loader

Databricks Auto Loader is used to incrementally ingest files from ADLS Gen2.

It supports:

- NDJSON payment authorization ingestion.
- Parquet bank clearing ingestion.
- Schema tracking using `cloudFiles.schemaLocation`.
- Checkpoint-based processing.
- Incremental file discovery.
- File arrival-triggered processing.

For payment authorization events, Auto Loader reads the `stream_landing` directory.

For bank clearing records, Auto Loader reads the Parquet files generated by Azure Data Factory.

---

## Medallion Architecture

The project follows the Bronze, Silver, and Gold architecture.

### Bronze Layer – Raw Data Ingestion

The Bronze layer stores incoming source data in Delta format.

**Main responsibilities:**

- Ingest raw payment authorization events.
- Ingest partner bank clearing records.
- Preserve source data for downstream processing.
- Capture ingestion timestamp.
- Capture source file path.
- Handle schema evolution and unexpected fields.

**Bronze tables:**

| Table | Description |
|---|---|
| `payment_auth_events` | Raw payment authorization events |
| `bank_clearing` | Raw partner bank clearing records |

**Storage locations:**

```text
secondary-storage/
    bronze/
        payment_auth_events/
        bank_clearing/
```

### Silver Layer – Data Cleansing and Transformation

The Silver layer contains cleaned, deduplicated, and standardized datasets.

It has two processing tracks.

**Track A – Payment Authorization Cleansing**

Source:

```text
payguard_fintech_bronze.payment_auth_events
```

Target:

```text
payguard_fintech_silver.fact_payment_authorizations
```

Transformations include:

- Data type conversion.
- Timestamp standardization.
- Duplicate transaction removal.
- Network retry handling.
- Data quality checks.
- Event date derivation.
- Idempotent Delta processing.

Window functions and `row_number()` are used to identify duplicate payment events.

In the verified sample execution, the Bronze dataset contained 247 rows, which were reduced to 238 unique records in Silver.

**Track B – Bank Clearing Processing**

Source:

```text
ADLS Gen2 SQL incremental Parquet files
```

Target:

```text
payguard_fintech_silver.fact_bank_clearing
```

Transformations include:

- Incremental Parquet ingestion.
- Data type standardization.
- Cut-off batch identification.
- Settlement cycle derivation.
- Idempotent Delta MERGE operations.

**Silver storage location:**

```text
secondary-storage/
    silver/
        fact_payment_authorizations/
        fact_bank_clearing/
```

### Gold Layer – Business-Level Analytics

The Gold layer contains business-ready datasets for settlement reconciliation, merchant payouts, and fraud detection.

**Main tables:**

| Table | Description |
|---|---|
| `settlement_reconciliation_ledger` | Final payment and bank clearing reconciliation |
| `fraud_velocity_alerts` | Suspicious high-velocity payment activity |

**Reporting views:**

| View | Description |
|---|---|
| `vw_merchant_daily_settlement` | Daily merchant settlement summary |
| `vw_reconciliation_breaks` | Unmatched and mismatched transactions |

**Gold storage location:**

```text
secondary-storage/
    gold/
        settlement_reconciliation_ledger/
        fraud_velocity_alerts/
        merchant_daily_settlement/
        reconciliation_breaks/
```

---

## Two-Way Settlement Reconciliation

One of the most important features of PayGuard is two-way reconciliation between payment authorization records and partner bank clearing records.

The platform compares:

- Payment authorization transaction ID.
- Merchant ID.
- Authorization amount.
- Bank clearing amount.
- Bank reference number.
- Interchange fee.
- Settlement cycle date.

Each transaction is classified into one of four reconciliation statuses.

| Reconciliation Status | Meaning |
|---|---|
| `PERFECT_MATCH` | Authorization and bank clearing records match |
| `AMOUNT_MISMATCH` | Authorization and bank clearing amounts differ |
| `PENDING_T1_CLEARING` | Expected bank clearing has not yet arrived |
| `UNRECONCILED_MISSING_BANK` | No corresponding bank clearing record is available |

This classification helps identify settlement discrepancies and pending transactions.

### Merchant Payout Calculation

The project calculates the net merchant payout using the following formula:

```text
Net Merchant Payout =
Clearing Amount
- Interchange Fee
- (Clearing Amount × 1.5%)
```

The 1.5% component represents the merchant discount rate (MDR) used in this project.

Transactions that are not successfully reconciled are held rather than treated as ready for payout.

---

## Fraud Velocity Detection

PayGuard also implements a rule-based fraud velocity detection mechanism.

The system identifies high-value transaction bursts using a time-based sliding window.

**Detection rules:**

- Authorization amount must be greater than or equal to ₹25,000.
- At least 4 qualifying transactions must occur within the configured five-minute window.
- The window advances at one-minute intervals.
- Matching patterns generate a high-velocity fraud alert.

The resulting alerts are stored in:

```text
payguard_fintech_gold.fraud_velocity_alerts
```

Each alert includes:

- Alert ID
- Merchant ID
- Window start and end timestamps
- Transaction count
- Total transaction amount
- Risk severity
- Detection timestamp

This is a rule-based detection mechanism for identifying suspicious transaction patterns. It is not a machine-learning fraud prediction model.

---

## T+1 and T+2 Settlement Processing

The project simulates real-world settlement cut-off processing.

| Processing Stage | Description |
|---|---|
| Day T | Payment authorization events are processed |
| Day T+1 | Bank clearing records are processed using a dynamic cut-off |
| Day T+2 | Remaining eligible clearing records are processed |
| Break Resolution | Adjusted bank clearing records are reprocessed and reconciliation is updated |

This approach demonstrates how settlement data can arrive at different times and how the reconciliation ledger changes as new bank records become available.

---

## Workflow Orchestration

The project uses a Databricks Lakeflow Job named:

```text
payguard
```

The workflow contains four tasks.

```mermaid
flowchart TD
    A[File Arrival Trigger] --> B[01_bronze_autoloader]
    B --> C[02a_silver_cleansing]
    B --> D[02b_silver_bank_clearing]
    C --> E[03_gold_reconciliation]
    D --> E
```

| Task | Responsibility |
|---|---|
| `01_bronze_autoloader` | Ingest raw payment events |
| `02a_silver_cleansing` | Clean and deduplicate payment events |
| `02b_silver_bank_clearing` | Process incremental bank clearing records |
| `03_gold_reconciliation` | Generate reconciliation ledger and fraud alerts |

The two Silver processing tasks can run in parallel after Bronze ingestion. Gold reconciliation runs after both Silver tasks complete.

The job uses a file-arrival trigger on the payment authorization landing directory.

---

## Security and Governance

Security is implemented using Azure and Databricks identity and access management features.

### Azure Key Vault

Key Vault stores sensitive credentials and connection information.

The project uses:

```text
kv-payguard-01
```

A Databricks secret scope named `payguard-sc-dev` is used to access the configured secrets.

### Databricks Access Connector

The project uses an Azure Databricks Access Connector with a system-assigned managed identity.

The managed identity is granted the required Storage Blob Data Contributor permission on ADLS Gen2.

### Unity Catalog

Unity Catalog manages access to external storage locations and Delta tables.

The external location is:

```text
payguard-external-location
```

It provides governed access to the project's ADLS Gen2 storage.

File events are enabled for the configured external location to support file-arrival processing.

---

## Project Configuration

| Component | Resource Name |
|---|---|
| Resource Group | `rg-payguard-dev` |
| Azure SQL Server | `sqlsrv-payguard-01` |
| Azure SQL Database | `sqldb-payguard` |
| Azure Data Factory | `adf-payguard-dev` |
| ADLS Gen2 Account | `adlspayguard01` |
| Azure Key Vault | `kv-payguard-01` |
| Databricks Workspace | `adb-payguard-dev` |
| Unity Catalog | `adb_payguard_dev` |
| Databricks Secret Scope | `payguard-sc-dev` |
| Databricks Job | `payguard` |

*Note: Resource names and configuration values reflect the project environment. Credentials, passwords, access keys, and other secrets must never be committed to GitHub.*

---

## Verified Execution Results

The following results were recorded in the project's implementation guide.

| Metric | Verified Result |
|---|---:|
| Bronze payment authorization records | 247 |
| Source JSON files | 8 |
| Silver deduplicated authorization records | 238 |
| Gold matched transactions | 307 |
| Reconciliation breaks | 4 |
| Transactions held at the reported cut-off stage | 52 |
| Net matched amount ready | ₹2,579,851.79 |

These are results from the documented sample execution, not guaranteed results for every future pipeline run.

---

## Key Data Engineering Concepts Demonstrated

This project demonstrates practical implementation of:

- End-to-end Azure data engineering.
- Azure Data Factory incremental ingestion.
- High-watermark-based extraction.
- ADLS Gen2 data lake architecture.
- Databricks Auto Loader.
- Schema evolution and schema tracking.
- Checkpoint-based ingestion.
- PySpark transformations.
- Window functions and deduplication.
- Delta Lake MERGE operations.
- Idempotent data processing.
- Medallion Architecture.
- Unity Catalog external locations.
- Managed identity authentication.
- Time-window-based fraud detection.
- Two-way financial reconciliation.
- T+1 and T+2 settlement processing.
- Databricks Lakeflow job orchestration.

---

## Future Enhancements

Potential enhancements to the platform include:

- Integrating Power BI dashboards for settlement monitoring.
- Implementing advanced anomaly detection using machine learning.
- Adding automated notifications for reconciliation breaks.
- Introducing configurable merchant-specific settlement rules.
- Implementing more comprehensive data quality monitoring.
- Adding automated retry and recovery mechanisms.
- Extending the platform to support additional payment providers.

---

## Conclusion

PayGuard demonstrates how Azure and Databricks can be combined to build an end-to-end financial data engineering platform.

The project integrates incremental extraction, cloud-based storage, scalable PySpark processing, Delta Lake transformations, financial reconciliation, and rule-based fraud detection.

It provides practical experience in building a governed and automated lakehouse architecture for real-world FinTech settlement processing.

---

**Project Name:** PayGuard – FinTech Settlement & Reconciliation Platform  
**Architecture:** Azure + Databricks Medallion Architecture  
**Processing Framework:** PySpark and Delta Lake  
**Orchestration:** Azure Data Factory and Databricks Lakeflow Jobs