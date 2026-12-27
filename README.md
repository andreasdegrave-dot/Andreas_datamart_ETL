# MegaMart End-to-End Data Warehouse & Data Quality ETL Pipeline

An automated **Medallion Architecture (`Bronze` → `Governance` → `Silver` → `Gold`)** ETL and Data Quality pipeline built with **Python**, **DuckDB**, **Pandas**, and **YAML**.

## Architecture Overview

1. **Bronze Layer (`run_sql.py` / `load_bronze.sql`)**:
   - Ingests raw retail CSV datasets (`transactions`, `customers`, `inventory_daily`, `stores`, `bank_settlements`) using schema-on-read with `all_varchar=true` and fault-tolerant `TRY_CAST` conversions.
2. **Data Governance & Quality Gate (`dq_rules.yaml`, `dq_engine.py`, `run_dq_rules.py`)**:
   - Metadata-driven validation engine evaluating **26 automated Data Quality rules** across *Completeness*, *Accuracy*, *Validity*, *Timeliness*, and *Uniqueness*.
   - Uses strict `Decimal` (`ROUND_HALF_UP`) accounting precision and logs every audit run into `governance.dq_audit_results`.
3. **Silver Layer & Quarantine (`transform_silver.sql`)**:
   - Cleanses and deduplicates records into `silver.*` tables, applies **PII Masking** (`nik` & `phone`) for data privacy compliance, and routes invalid records (e.g., 11% VAT tax discrepancies) into `governance.quarantine_*` tables.
4. **Gold Layer / BI Data Marts (`transform_gold.sql`)**:
   - Builds analytical tables (`fact_transactions`, `mart_daily_sales`, `mart_bank_reconciliation`, `mart_inventory_health`, `mart_dq_scorecard`) ready for **Power BI** reporting.

## Quick Start

```bash
# 1. Install dependencies
pip install -r requirements.txt

# 2. Run the full ETL & Data Quality pipeline
python run_dq_rules.py
```

## Power BI Executive Dashboard Preview

![MegaMart Executive Sales Dashboard](dashboard_preview.png)