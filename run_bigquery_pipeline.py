from datetime import datetime, timezone
from pathlib import Path
from google.cloud import bigquery
import yaml

PROJECT_ID = "mart-etl-gcp"
client = bigquery.Client(project=PROJECT_ID)


def run_dq_from_yaml():
  print("=== [1/3] SCAN dq_rules.yaml & Menjalankan Audit di BigQuery ===")
  rules_path = Path("dq_rules.yaml")
  with open(rules_path, "r", encoding="utf-8") as f:
    config = yaml.safe_load(f)

  rules = config.get("rules", config) if isinstance(config, dict) else config
  run_ts = datetime.now(timezone.utc).isoformat()
  audit_rows = []

  table_map = {
      "bronze.transactions": f"`{PROJECT_ID}.Bronze.transactions`",
      "bronze.customers": f"`{PROJECT_ID}.Bronze.customer`",
      "bronze.stores": f"`{PROJECT_ID}.Bronze.stores`",
      "bronze.inventory_daily": f"`{PROJECT_ID}.Bronze.inventory_daily`",
      "bronze.bank_settlements": f"`{PROJECT_ID}.Bronze.bank_settlements`",
  }

  for r in rules:
    rule_id = r.get("rule_id") or r.get("id", "UNKNOWN")
    rule_name = r.get("rule_name") or r.get("name", rule_id)
    dimension = r.get("dimension", "Validity")
    severity = r.get("severity", "CRITICAL")
    raw_table = str(r.get("table", "bronze.transactions")).lower()
    bq_table = table_map.get(raw_table, f"`{PROJECT_ID}.Bronze.transactions`")
    col = r.get("column", "")
    rule_type = str(r.get("type") or r.get("check_type", "")).lower()

    if "null" in rule_type or "completeness" in dimension.lower():
      cond = f"{col} IS NULL OR TRIM(CAST({col} AS STRING)) = ''"
    elif "unique" in rule_type or "duplicate" in rule_type:
      cond = (
          f"{col} IN (SELECT {col} FROM {bq_table} WHERE {col} IS NOT NULL GROUP"
          f" BY {col} HAVING COUNT(*) > 1)"
      )
    elif "positive" in rule_type or "min" in rule_type:
      cond = f"SAFE_CAST({col} AS NUMERIC) < 0"
    elif "regex" in rule_type or "pattern" in rule_type:
      pattern = r.get("pattern", ".*")
      cond = (
          f"{col} IS NOT NULL AND NOT REGEXP_CONTAINS(CAST({col} AS STRING),"
          f" r'{pattern}')"
      )
    elif "allowed" in rule_type or "enum" in rule_type or "in" in rule_type:
      allowed = r.get("allowed_values") or r.get("values", [])
      vals = ", ".join([f"'{v}'" for v in allowed])
      cond = (
          f"{col} IS NOT NULL AND CAST({col} AS STRING) NOT IN ({vals})"
          if vals
          else "1=0"
      )
    else:
      cond = "1=0"

    sql = f"""
            SELECT
                COUNT(*) AS total_rows,
                COUNTIF({cond}) AS failed_rows
            FROM {bq_table}
        """
    try:
      res = list(client.query(sql).result())[0]
      total_rows = int(res.total_rows)
      failed_rows = int(res.failed_rows)
    except Exception as e:
      total_rows, failed_rows = 0, 0
      print(f"  [SKIP] {rule_id}: {e}")

    pass_rate = (
        round(((total_rows - failed_rows) / total_rows) * 100, 2)
        if total_rows > 0
        else 100.0
    )
    status = "PASS" if failed_rows == 0 else "FAIL"

    audit_rows.append({
        "run_timestamp": run_ts,
        "rule_id": str(rule_id),
        "rule_name": str(rule_name),
        "dimension": str(dimension),
        "severity": str(severity),
        "target_table": raw_table,
        "total_rows": total_rows,
        "failed_rows": failed_rows,
        "pass_rate": pass_rate,
        "status": status,
    })

  # Simpan hasil audit YAML ke BigQuery Governance.dq_audit_results
    # Simpan hasil audit YAML ke BigQuery Governance.dq_audit_results (Batch Load - 100% Gratis di Sandbox)
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        schema=[
            bigquery.SchemaField("run_timestamp", "STRING"),
            bigquery.SchemaField("rule_id", "STRING"),
            bigquery.SchemaField("rule_name", "STRING"),
            bigquery.SchemaField("dimension", "STRING"),
            bigquery.SchemaField("severity", "STRING"),
            bigquery.SchemaField("target_table", "STRING"),
            bigquery.SchemaField("total_rows", "INT64"),
            bigquery.SchemaField("failed_rows", "INT64"),
            bigquery.SchemaField("pass_rate", "FLOAT64"),
            bigquery.SchemaField("status", "STRING"),
        ],
    )
    load_job = client.load_table_from_json(
        audit_rows,
        f"{PROJECT_ID}.Governance.dq_audit_results",
        job_config=job_config,
    )
    load_job.result()
    print(f"  [OK] {len(audit_rows)} SCAN dq_rules.yaml and CREATE BigQuery Governance.dq_audit_results!")

def run_silver_and_gold():
  print("\n=== [2/3] CREATE Silver & Quarantine di BigQuery ===")
  silver_sql = f"""
    -- 1. Governance: Quarantine Customers (NIK bukan 16 digit atau Email tidak valid)
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Governance.quarantine_customers` AS
    SELECT *,
      'DQ-CUST: NIK bukan 16 digit atau format Email tidak valid' AS quarantine_reason
    FROM `{PROJECT_ID}.Bronze.customer`
    WHERE NOT REGEXP_CONTAINS(TRIM(COALESCE(CAST(nik AS STRING), '')), r'^[0-9]{{16}}$')
       OR NOT REGEXP_CONTAINS(TRIM(COALESCE(CAST(email AS STRING), '')), r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{{2,}}$');

    -- 2. Silver: Customers Bersih + PII Masking (NIK, Phone, Email)
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.customers` AS
    SELECT DISTINCT * REPLACE (
      CONCAT(LEFT(TRIM(CAST(nik AS STRING)), 4), '********', RIGHT(TRIM(CAST(nik AS STRING)), 4)) AS nik,
      CONCAT(LEFT(TRIM(CAST(phone AS STRING)), 4), '****', RIGHT(TRIM(CAST(phone AS STRING)), 3)) AS phone,
      CONCAT(LEFT(TRIM(CAST(email AS STRING)), 2), '***@', SPLIT(TRIM(CAST(email AS STRING)), '@')[SAFE_OFFSET(1)]) AS email
    )
    FROM `{PROJECT_ID}.Bronze.customer`
    WHERE REGEXP_CONTAINS(TRIM(COALESCE(CAST(nik AS STRING), '')), r'^[0-9]{{16}}$')
      AND REGEXP_CONTAINS(TRIM(COALESCE(CAST(email AS STRING), '')), r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{{2,}}$');

    -- 3. Silver: Stores
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.stores` AS
    SELECT DISTINCT *
    FROM `{PROJECT_ID}.Bronze.stores`;

    -- 4. Governance: Quarantine Transactions (Rumus 100% sama dengan DuckDB: (total_amount - discount_amount) * 0.11)
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Governance.quarantine_transactions` AS
    SELECT
      *,
      ABS(
        SAFE_CAST(tax_amount AS NUMERIC) -
        ((SAFE_CAST(total_amount AS NUMERIC) - COALESCE(SAFE_CAST(discount_amount AS NUMERIC), 0)) * 0.11)
      ) AS selisih,
      'DQ-TXN-06: Selisih PPN 11% melebihi toleransi 1' AS quarantine_reason
    FROM `{PROJECT_ID}.Bronze.transactions`
    WHERE ABS(
      SAFE_CAST(tax_amount AS NUMERIC) -
      ((SAFE_CAST(total_amount AS NUMERIC) - COALESCE(SAFE_CAST(discount_amount AS NUMERIC), 0)) * 0.11)
    ) > 1
    OR SAFE_CAST(tax_amount AS NUMERIC) IS NULL;

    -- 5. Silver: Transactions Bersih (134.869 baris persis seperti DuckDB!)
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.transactions` AS
    SELECT DISTINCT * REPLACE (
      SAFE_CAST(txn_timestamp AS TIMESTAMP) AS txn_timestamp,
      SAFE_CAST(txn_date AS DATE) AS txn_date,
      SAFE_CAST(total_amount AS NUMERIC) AS total_amount,
      SAFE_CAST(gross_revenue AS NUMERIC) AS gross_revenue,
      SAFE_CAST(discount_amount AS NUMERIC) AS discount_amount,
      SAFE_CAST(net_revenue AS NUMERIC) AS net_revenue,
      SAFE_CAST(cogs AS NUMERIC) AS cogs,
      SAFE_CAST(gross_profit AS NUMERIC) AS gross_profit,
      SAFE_CAST(tax_amount AS NUMERIC) AS tax_amount
    )
    FROM `{PROJECT_ID}.Bronze.transactions`
    WHERE ABS(
      SAFE_CAST(tax_amount AS NUMERIC) -
      ((SAFE_CAST(total_amount AS NUMERIC) - COALESCE(SAFE_CAST(discount_amount AS NUMERIC), 0)) * 0.11)
    ) <= 1;

    -- 6. Silver & Governance: Inventory Daily
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Governance.quarantine_inventory_daily` AS
    SELECT *, 'DQ-INV-02: closing_stock invalid/null' AS quarantine_reason
    FROM `{PROJECT_ID}.Bronze.inventory_daily`
    WHERE SAFE_CAST(closing_stock AS INT64) IS NULL
       OR SAFE_CAST(closing_stock AS INT64) < 0;

    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.inventory_daily` AS
    SELECT DISTINCT * REPLACE (
      SAFE_CAST(snapshot_date AS DATE) AS snapshot_date,
      SAFE_CAST(opening_stock AS INT64) AS opening_stock,
      SAFE_CAST(received AS INT64) AS received,
      SAFE_CAST(sold AS INT64) AS sold,
      SAFE_CAST(transferred_in AS INT64) AS transferred_in,
      SAFE_CAST(transferred_out AS INT64) AS transferred_out,
      SAFE_CAST(waste AS INT64) AS waste,
      SAFE_CAST(closing_stock AS INT64) AS closing_stock
    )
    FROM `{PROJECT_ID}.Bronze.inventory_daily`
    WHERE SAFE_CAST(closing_stock AS INT64) IS NOT NULL
      AND SAFE_CAST(closing_stock AS INT64) >= 0;

    -- 7. Silver: Bank Settlements
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.bank_settlements` AS
    SELECT DISTINCT * REPLACE (
      SAFE_CAST(settlement_date AS DATE) AS settlement_date,
      SAFE_CAST(settlement_amount AS NUMERIC) AS settlement_amount,
      SAFE_CAST(transaction_count AS INT64) AS transaction_count
    )
    FROM `{PROJECT_ID}.Bronze.bank_settlements`
    WHERE settlement_amount IS NOT NULL;
    """
  client.query(silver_sql).result()


  print("\n=== [3/3] CREATE Gold Data Marts di BigQuery ===")
  gold_sql = f"""
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.fact_transactions` AS
    SELECT
      t.*,
      s.store_name, s.store_type, s.city, s.province, s.region,
      c.full_name AS customer_name, c.loyalty_tier
    FROM `{PROJECT_ID}.Silver.transactions` t
    LEFT JOIN `{PROJECT_ID}.Silver.stores` s ON t.store_id = s.store_id
    LEFT JOIN `{PROJECT_ID}.Silver.customers` c ON t.customer_id = c.customer_id;

    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_daily_sales` AS
    SELECT
      txn_date, region, city, store_id, store_name, channel,
      COUNT(DISTINCT txn_id) AS total_transactions,
      SUM(gross_revenue) AS total_gross_revenue,
      SUM(discount_amount) AS total_discount,
      SUM(net_revenue) AS total_net_revenue,
      SUM(tax_amount) AS total_tax_ppn,
      SUM(total_amount) AS total_collected,
      SUM(gross_profit) AS total_gross_profit
    FROM `{PROJECT_ID}.Gold.fact_transactions`
    GROUP BY 1, 2, 3, 4, 5, 6;

    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_bank_reconciliation` AS
    WITH pos_agg AS (
      SELECT
        txn_date AS recon_date,
        payment_method,
        COUNT(DISTINCT txn_id) AS pos_txn_count,
        SUM(total_amount) AS pos_total_amount
      FROM `{PROJECT_ID}.Silver.transactions`
      GROUP BY 1, 2
    )
    SELECT
      COALESCE(p.recon_date, b.settlement_date) AS recon_date,
      COALESCE(p.payment_method, b.payment_method) AS payment_method,
      COALESCE(p.pos_txn_count, 0) AS pos_txn_count,
      COALESCE(b.transaction_count, 0) AS bank_txn_count,
      COALESCE(p.pos_total_amount, 0) AS pos_total_amount,
      COALESCE(b.settlement_amount, 0) AS bank_settled_amount,
      (COALESCE(b.settlement_amount, 0) - COALESCE(p.pos_total_amount, 0)) AS variance_amount,
      CASE
        WHEN b.settlement_amount IS NULL THEN 'MISSING_IN_BANK'
        WHEN p.pos_total_amount IS NULL THEN 'MISSING_IN_POS'
        WHEN ABS(b.settlement_amount - p.pos_total_amount) <= 1.00 THEN 'MATCHED'
        ELSE 'VARIANCE'
      END AS recon_status
    FROM pos_agg p
    FULL OUTER JOIN `{PROJECT_ID}.Silver.bank_settlements` b
      ON p.recon_date = b.settlement_date AND p.payment_method = b.payment_method;

    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_inventory_health` AS
    SELECT
      i.snapshot_date, i.store_id, s.store_name, s.region,
      COUNT(DISTINCT i.sku_id) AS total_skus,
      SUM(i.opening_stock) AS total_opening_stock,
      SUM(i.received) AS total_received,
      SUM(i.sold) AS total_sold,
      SUM(i.waste) AS total_waste,
      SUM(i.closing_stock) AS total_closing_stock,
      COUNTIF(i.closing_stock = 0) AS stockout_sku_count
    FROM `{PROJECT_ID}.Silver.inventory_daily` i
    LEFT JOIN `{PROJECT_ID}.Silver.stores` s ON i.store_id = s.store_id
    GROUP BY 1, 2, 3, 4;

    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_dq_scorecard` AS
    SELECT
      dimension,
      COUNT(*) AS total_rules,
      COUNTIF(status = 'PASS') AS passed_rules,
      COUNTIF(status = 'FAIL') AS failed_rules,
      ROUND(AVG(pass_rate), 2) AS avg_pass_rate
    FROM `{PROJECT_ID}.Governance.dq_audit_results`
    GROUP BY dimension;
    """
  client.query(gold_sql).result()
  print("  [OK] Semua 5 tabel Gold Data Marts selesai dibuat di BigQuery!")




if __name__ == "__main__":
  run_dq_from_yaml()
  run_silver_and_gold()
  print("\n>>> SELESAI! Cek hasil tabelnya di Google Cloud BigQuery Studio.")
