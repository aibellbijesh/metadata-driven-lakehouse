# Metadata-Driven Lakehouse Pipeline

A metadata-driven medallion pipeline built using **Databricks, PySpark, and Delta Lake**, covering Bronze ingestion, Silver data quality quarantine and incremental `MERGE`, Gold analytics tables, and an SCD Type 2 customer dimension.

## Architecture

![Architecture Diagram](docs/architecture.png)

## Project Overview

This project demonstrates a configuration-driven approach to ingesting, validating, and transforming Olist e-commerce data on Databricks using Delta Lake.

- **Metadata-driven ingestion:** Uses `ingestion_metadata.json` to drive ingestion across 8 source datasets without code changes per source.
- **Quality & quarantine:** Validates records in the Silver layer and routes invalid rows to a quarantine table with run-level logging instead of silently dropping them.
- **Incremental & historical modeling:** Uses Delta `MERGE` for incremental Silver updates, reconciles Gold analytics tables against Silver, and tracks historical attribute changes in `dim_customer` using SCD Type 2.

## Technology Stack

- Databricks (Databricks Free Edition)
- Apache Spark (PySpark)
- Delta Lake & Delta `MERGE`
- Unity Catalog
- Python
- JSON

## Pipeline Implementation

### 1. Bronze Layer
- Metadata-driven ingestion for 8 source datasets configured in `config/ingestion_metadata.json`.
- Writes raw records to Delta tables while preserving raw values as strings and adding ingestion audit metadata.

### 2. Silver Layer
- Standardizes types, deduplicates incoming records, and applies incremental `MERGE` logic.
- Runs rule-based data quality checks, isolates rejected records in a quarantine table, and records execution details in a run log.

### 3. Gold Layer & SCD Type 2
- **`gold_monthly_revenue`:** Tracks monthly revenue trends across time; only **delivered** orders count toward revenue.
- **`gold_delivery_by_state`:** Breaks down delivery performance and order patterns by customer state.
- **`dim_customer` (SCD Type 2):** Maintains `valid_from`, `valid_to`, and `is_current` using SHA-256 row hashing to detect attribute changes and preserve history.

## Results & Verification

- **Quarantine & Data Quality:** Quarantined **8** inconsistent orders out of **99,441** (orders marked as delivered that had a carrier delivery date but were missing a customer delivery date under the `delivered_has_delivery_date` rule).
- **Deduplication & Incremental MERGE:** Collapsed **60** incoming customer rows down to **30** unique rows before merging, and verified incremental updates (**50 updated** and **5 inserted** in Delta history) with idempotent reruns.
- **Gold Reconciliation:** Gold delivered revenue matched Silver exactly (**13,220,248.93** initially; **13,214,212.66** after a simulated batch of **50** status changes).
- **SCD Type 2 (`dim_customer`):** Verified **99,441 current** rows and **30 historical** rows after simulating customer attribute changes.

### Quarantine Sample
![Quarantine Sample](docs/quarantine_sample.png)

### Delta MERGE History
![Merge History](docs/merge_history.png)

### SCD Type 2 Customer History
![SCD2 Example](docs/scd2_example.png)

### Data Quality Run Log
![DQ Run Log](docs/dq_run_log.png)

## How to Run

### Prerequisites
1. Use **Databricks Free Edition** with **Unity Catalog** enabled.
2. Create catalog `olist` with schemas `bronze`, `silver`, `gold`, and `lakehouse`.
3. Create volume `landing` and upload the Olist CSV files plus `_config/ingestion_metadata.json` into it.

### Execution Order
Run the notebooks in Databricks in this order:

1. `notebooks/01_bronze_ingestion.py` — Initial Bronze ingestion from metadata config.
2. `notebooks/02_silver_transform.py` — Silver transformations, deduplication, DQ checks, quarantine, and incremental `MERGE`.
3. `notebooks/03_gold_aggregates.py` — Gold layer aggregations (`gold_monthly_revenue`, `gold_delivery_by_state`) and reconciliation.
4. `notebooks/04_simulate_batch2.py` — Simulates a second batch of incoming order status changes.
5. `notebooks/05_scd2_dim_customer.py` — Builds and updates the SCD Type 2 `dim_customer` table.
6. `notebooks/06_simulate_customer_changes.py` — Simulates customer location/attribute updates to test SCD Type 2 history.

> **Warning:** Do **not** re-run `01_bronze_ingestion.py`, `04_simulate_batch2.py`, or `06_simulate_customer_changes.py` once test batches have been generated, as re-running them can overwrite or duplicate simulated/raw records.

## Known Limitations

- **Watermark on rejected batches:** The watermark does not track or advance cleanly for a fully rejected batch.
- **Bronze overwrite behavior:** Bronze ingestion is overwrite-only rather than append/incremental.
- **Quarantine duplicates:** Rerunning validations can accumulate duplicate rows in the quarantine table.
- **SCD2 grain key:** `dim_customer` tracks SCD Type 2 history keyed on `customer_id` rather than `customer_unique_id`.

## Dataset

Source: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The original CSV files are not included in this repository.

## Repository Structure

```text
metadata-driven-lakehouse/
├── README.md
├── .gitignore
├── LICENSE
├── config/
│   └── ingestion_metadata.json
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transform.py
│   ├── 03_gold_aggregates.py
│   ├── 04_simulate_batch2.py
│   ├── 05_scd2_dim_customer.py
│   └── 06_simulate_customer_changes.py
└── docs/
    ├── architecture.png
    ├── quarantine_sample.png
    ├── merge_history.png
    ├── scd2_example.png
    └── dq_run_log.png
