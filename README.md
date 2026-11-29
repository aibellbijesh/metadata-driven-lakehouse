# Metadata-Driven Lakehouse Pipeline

A metadata-driven data engineering pipeline built using **Databricks, PySpark, and Delta Lake**, implementing the Bronze and Silver layers of the Medallion Architecture.

## Architecture

![Architecture Diagram](docs/architecture.png)

## Project Overview

This project demonstrates a configuration-driven approach to ingesting and transforming e-commerce data using a Medallion Architecture.

The pipeline uses JSON metadata to manage source ingestion and applies data quality validation during Silver-layer processing. Invalid records are isolated in a quarantine table rather than silently discarded.

## Technology Stack

- Databricks
- Apache Spark (PySpark)
- Delta Lake
- Python
- JSON
- Medallion Architecture

## Pipeline Implementation

### 1. Bronze Layer

- Implemented metadata-driven ingestion for 8 CSV source files.
- Used JSON configuration to define source ingestion metadata.
- Ingested raw data into Delta tables.
- Added audit columns to support ingestion tracking.
- Preserved source values as strings in the raw layer.

### 2. Silver Layer

- Applied data type conversions and standardization.
- Implemented rule-based data quality validation.
- Isolated rejected records in a quarantine table.
- Maintained data quality execution details in a run log.
- Applied deduplication during transformation.

### 3. Gold Layer

*Under development.*

## Data Quality Findings

The validation process identified 8 orders marked as delivered that contained a carrier delivery date but were missing the customer delivery date.

These records were quarantined using the `delivered_has_delivery_date` validation rule rather than being included in downstream analytical datasets.

## Dataset

Source: [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce)

The original CSV files are not included in this repository.

## Repository Structure

```text
metadata-driven-lakehouse/
├── README.md
├── .gitignore
├── config/
│   └── ingestion_metadata.json
├── notebooks/
│   ├── 01_bronze_ingestion.py
│   ├── 02_silver_transform.py
│   └── 03_gold_aggregates.py
└── docs/
    ├── architecture.png
    └── quarantine_sample.png
```

## Future Enhancements

- Incremental ingestion using Delta Lake MERGE.
- Pipeline orchestration and scheduling.
- Improved monitoring and failure handling.
- Automated testing and CI/CD integration.
