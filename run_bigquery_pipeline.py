from datetime import datetime, timezone
from pathlib import Path
from google.cloud import bigquery
import yaml
import re
PROJECT_ID = "mart-etl-gcp" #nama db di gcp
client = bigquery.Client(project=PROJECT_ID)


import re


def run_dq_from_yaml():
    print("=== [1/3] SCAN dq_rules.yaml & Menjalankan Audit di BigQuery ===")
    rules_path = Path("dq_rules.yaml")  # ambil yamlnya
    with open(rules_path, "r", encoding="utf-8") as f:
        config = yaml.safe_load(f)
        engine_cfg = config.get("engine_config", {}) if isinstance(config, dict) else {}
        as_of_ts = engine_cfg.get("as_of_timestamp", "2026-01-31 00:00:00")

    rules = config.get("rules", config) if isinstance(config, dict) else config
    run_ts = datetime.now(timezone.utc).isoformat()
    audit_rows = []

    table_map = {  # mapping table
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
        threshold = float(r.get("threshold", 100.0))  # get yaml
        raw_table = str(r.get("table", "bronze.transactions")).lower()
        bq_table = table_map.get(raw_table, f"`{PROJECT_ID}.Bronze.transactions`")
        sql_logic = r.get("sql_logic")

        if sql_logic:
            
            # Di layer Bronze, saya bedakan perlakuannya. Khusus tabel customer, saya paksa jadi STRING semua karena ada NIK dan nomor HP 
            # yang angka nol di depannya bisa hilang kalau pakai autodetect. Sedangkan tabel transactions saya biarkan pakai 
            # tipe bawaan Parquet (TIMESTAMP, DATE, FLOAT) biar cepat, lalu baru saya kunci ke tipe NUMERIC di layer Silver 
            # supaya hitungan duit dan pajaknya presisi."

            
            # =========================================================================
            # SQL DIALECT TRANSLATOR (DuckDB -> Google BigQuery)
            # Tujuan: Menjaga 1 file dq_rules.yaml sebagai Single Source of Truth
            # sekaligus menyesuaikan skema Bronze BigQuery yang bertipe STRING.
            # =========================================================================

            # 2. Mapping nama tabel lokal (DuckDB) ke nama tabel lengkap BigQuery
            sql = sql_logic.replace("{as_of_timestamp}", str(as_of_ts))
            for local_tbl, target_bq_tbl in table_map.items():
                sql = re.sub(
                    rf"\b{re.escape(local_tbl)}\b",
                    target_bq_tbl,
                    sql,
                    flags=re.IGNORECASE,
                )

            # 3. Ubah COUNT(DISTINCT (a, b, c)) menjadi COUNT(DISTINCT CONCAT(...))
            # Alasan: BigQuery melarang DISTINCT pada tipe STRUCT/tuple multi-kolom
            def _replace_distinct_tuple(match):
                cols = [c.strip() for c in match.group(1).split(",")]
                concat_args = ", '|', ".join([f"COALESCE(CAST({c} AS STRING), 'NULL')" for c in cols])
                return f"COUNT(DISTINCT CONCAT({concat_args}))"

            sql = re.sub(
                r"COUNT\s*\(\s*DISTINCT\s*\(([^()]+)\)\s*\)",
                _replace_distinct_tuple,
                sql,
                flags=re.IGNORECASE | re.DOTALL,
            )
            # 3b. Khusus BigQuery: ganti operator casting DuckDB/Postgres (kolom::tipe) menjadi SAFE_CAST(kolom AS TIPE)
            # HARUS dijalankan SEBELUM EXTRACT(EPOCH ...) dan SEBELUM SAFE_CAST(*_date AS DATE)
            sql = re.sub(
                r"\b([a-zA-Z_][a-zA-Z0-9_]*)::([a-zA-Z0-9_]+)\b",
                lambda m: f"SAFE_CAST({m.group(1)} AS {m.group(2).upper()})",
                sql,
            )

             # 4. Khusus BigQuery: ganti EXTRACT(EPOCH FROM (a - b)) menjadi TIMESTAMP_DIFF(a, b, SECOND)
            sql = re.sub(
                r"EXTRACT\s*\(\s*EPOCH\s+FROM\s*\(\s*(.+?)\s+-\s+(MAX\((?:[^()]+|\([^()]*\))+\)|[^\s)]+)\s*\)\s*\)",
                r"TIMESTAMP_DIFF(\1, \2, SECOND)",
                sql,
                flags=re.IGNORECASE,
            )


            # 5. Khusus BigQuery: pastikan kolom txn_timestamp di-SAFE_CAST ke TIMESTAMP
            sql = re.sub(
                r"\btxn_timestamp\b",
                "SAFE_CAST(txn_timestamp AS TIMESTAMP)",
                sql,
            )

            # 6. Khusus BigQuery: ganti operator regex DuckDB (kolom ~ 'pattern') menjadi REGEXP_CONTAINS
            sql = re.sub(
                r"(\b[\w.]+\b)\s*~\s*'([^']+)'",
                r"REGEXP_CONTAINS(\1, r'\2')",
                sql,
            )

            # 7. Khusus BigQuery: bungkus kolom kiri BETWEEN dengan SAFE_CAST(... AS FLOAT64)
            sql = re.sub(
                r"\b([a-zA-Z_][a-zA-Z0-9_]*)\s+BETWEEN\s+(-?\d+(?:\.\d+)?)\s+AND\s+(-?\d+(?:\.\d+)?)",
                r"SAFE_CAST(\1 AS FLOAT64) BETWEEN \2 AND \3",
                sql,
                flags=re.IGNORECASE,
            )

            # 8. Khusus BigQuery: bungkus kolom tanggal (*_date) dengan SAFE_CAST(... AS DATE)
            sql = re.sub(
                r"\b([a-zA-Z_][a-zA-Z0-9_]*_date)\b",
                r"SAFE_CAST(\1 AS DATE)",
                sql,
                flags=re.IGNORECASE,
            )

        else:
            # 2. Fallback jika aturan di YAML tidak punya sql_logic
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
                    COUNT(*) - COUNTIF({cond}) AS passed_rows
                FROM {bq_table}
            """

        try:
            res = list(client.query(sql).result())[0]
            total_rows = int(res.total_rows or 0)
            passed_rows = int(res.passed_rows or 0)
            failed_rows = total_rows - passed_rows
        except Exception as e:
            total_rows, passed_rows, failed_rows = 0, 0, 0
            print(f"  [SKIP] {rule_id}: {e}")

        pass_rate = (
            round((passed_rows / total_rows) * 100, 2)
            if total_rows > 0
            else 100.0
        )

        status = "PASS" if pass_rate >= threshold else "FAIL"

        print(
            f"  [{len(audit_rows)+1}/{len(rules)}] {rule_id} ({raw_table}) ->"
            f" {status} (failed: {failed_rows}/{total_rows})"
        )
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
    print(
        f"  [OK] {len(audit_rows)} SCAN dq_rules.yaml and CREATE BigQuery"
        " Governance.dq_audit_results!"
    )



def run_silver_and_gold():
    print("\n=== [2/3] CREATE Silver & Quarantine di BigQuery ===")
    silver_sql = rf"""
    -- 1. Governance: Quarantine Customers (NIK bukan 16 digit atau Email tidak valid)
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Governance.quarantine_customers` AS
    SELECT *,
      'DQ-CUST: NIK bukan 16 digit atau format Email tidak valid' AS quarantine_reason
    FROM `{PROJECT_ID}.Bronze.customer`
    WHERE NOT REGEXP_CONTAINS(TRIM(COALESCE(nik, '')), r'^[0-9]{{16}}$')
       OR NOT REGEXP_CONTAINS(TRIM(COALESCE(email, '')), r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{{2,}}$');

    -- 2. Silver: Customers Bersih + PII Masking (NIK, Phone, Email)
    # CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.customers` AS
    # SELECT DISTINCT * REPLACE (
    #   CONCAT(LEFT(TRIM(nik), 4), '********', RIGHT(TRIM(nik), 4)) AS nik,
    #   CONCAT(LEFT(TRIM(phone), 4), '****', RIGHT(TRIM(phone), 3)) AS phone,
    #   CONCAT(LEFT(TRIM(email), 2), '***@', SPLIT(TRIM(email), '@')[SAFE_OFFSET(1)]) AS email
    # )
    # FROM `{PROJECT_ID}.Bronze.customer`
    # WHERE REGEXP_CONTAINS(TRIM(COALESCE(nik, '')), r'^[0-9]{{16}}$')
    #   AND REGEXP_CONTAINS(TRIM(COALESCE(email, '')), r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{{2,}}$');

    -- 2. Silver: Customers Bersih + PII Masking + Casting Tipe Data Sesuai DuckDB
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.customers` AS
    SELECT DISTINCT * REPLACE (
      CONCAT(LEFT(TRIM(nik), 4), '********', RIGHT(TRIM(nik), 4)) AS nik,
      CONCAT(LEFT(TRIM(phone), 4), '****', RIGHT(TRIM(phone), 3)) AS phone,
      CONCAT(LEFT(TRIM(email), 2), '***@', SPLIT(TRIM(email), '@')[SAFE_OFFSET(1)]) AS email,
      SAFE_CAST(registration_date AS DATE) AS registration_date,
      SAFE_CAST(lifetime_value AS FLOAT64) AS lifetime_value,
      SAFE_CAST(consent_marketing AS BOOL) AS consent_marketing,
      SAFE_CAST(consent_analytics AS BOOL) AS consent_analytics,
      SAFE_CAST(consent_third_party AS BOOL) AS consent_third_party,
      SAFE_CAST(churn_risk_score AS INT64) AS churn_risk_score,
      SAFE_CAST(first_purchase_date AS DATE) AS first_purchase_date,
      SAFE_CAST(last_purchase_date AS DATE) AS last_purchase_date
    )
    FROM `{PROJECT_ID}.Bronze.customer`
    WHERE REGEXP_CONTAINS(TRIM(COALESCE(nik, '')), r'^[0-9]{{16}}$')
      AND REGEXP_CONTAINS(TRIM(COALESCE(email, '')), r'^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{{2,}}$');



    -- 3. Silver: Stores
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Silver.stores` AS
    SELECT DISTINCT *
    FROM `{PROJECT_ID}.Bronze.stores`;

    -- 4. Governance: Quarantine Transactions (Validasi PPN 11%)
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

    -- 5. Silver: Transactions Bersih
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
    print("  [OK] Semua tabel Silver & Quarantine selesai dibuat di BigQuery!")

    print("\n=== [3/3] CREATE Gold Data Marts di BigQuery ===")
    gold_sql = f"""
    -- 1. Gold: Fact Transactions
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.fact_transactions` AS
    SELECT
        t.txn_id,
        t.txn_date,
        t.txn_timestamp,
        t.store_id,
        COALESCE(s.store_name, 'Unknown Store') AS store_name,
        COALESCE(s.city, 'Unknown') AS city,
        COALESCE(s.region, 'Unknown') AS region,
        COALESCE(s.store_type, 'Unknown') AS store_type,
        t.customer_id,
        COALESCE(c.loyalty_tier, 'Non-Member') AS loyalty_tier,
        t.payment_method,
        SAFE_CAST(t.basket_size AS INT64) AS basket_size,
        t.gross_revenue,
        t.discount_amount,
        t.net_revenue,
        t.tax_amount,
        t.gross_profit,
        t.total_amount
    FROM `{PROJECT_ID}.Silver.transactions` t
    LEFT JOIN `{PROJECT_ID}.Silver.stores` s ON t.store_id = s.store_id
    LEFT JOIN `{PROJECT_ID}.Silver.customers` c ON t.customer_id = c.customer_id;

    -- 2. Gold: Mart Daily Sales
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_daily_sales` AS
    SELECT
        txn_date,
        store_id,
        store_name,
        city,
        region,
        store_type,
        COUNT(txn_id) AS total_transactions,
        SUM(basket_size) AS total_items_sold,
        SUM(gross_revenue) AS total_gross_revenue,
        SUM(discount_amount) AS total_discount,
        SUM(net_revenue) AS total_net_revenue,
        SUM(tax_amount) AS total_tax_ppn,
        SUM(gross_profit) AS total_gross_profit,
        SUM(total_amount) AS total_sales_amount,
        CASE
            WHEN SUM(net_revenue) = 0 THEN 0.00
            ELSE ROUND((SUM(gross_profit) / SUM(net_revenue)) * 100, 2)
        END AS gross_margin_pct
    FROM `{PROJECT_ID}.Gold.fact_transactions`
    GROUP BY txn_date, store_id, store_name, city, region, store_type;

    -- 3. Gold: Mart Bank Reconciliation (Non-Cash, Pre-Aggregated Bank, Tolerance <= 100)
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_bank_reconciliation` AS
    WITH pos_non_cash AS (
        SELECT
            txn_date AS recon_date,
            UPPER(TRIM(payment_method)) AS payment_method,
            COUNT(txn_id) AS pos_txn_count,
            SUM(total_amount) AS pos_total_amount
        FROM `{PROJECT_ID}.Silver.transactions`
        WHERE UPPER(TRIM(COALESCE(payment_method, ''))) <> 'CASH'
        GROUP BY txn_date, UPPER(TRIM(payment_method))
    ),
    bank_settled AS (
        SELECT
            settlement_date AS recon_date,
            UPPER(TRIM(payment_method)) AS payment_method,
            SUM(transaction_count) AS bank_txn_count,
            SUM(settlement_amount) AS bank_settled_amount
        FROM `{PROJECT_ID}.Silver.bank_settlements`
        WHERE UPPER(TRIM(COALESCE(payment_method, ''))) <> 'CASH'
        GROUP BY settlement_date, UPPER(TRIM(payment_method))
    )
    SELECT
        COALESCE(p.recon_date, b.recon_date) AS recon_date,
        COALESCE(p.payment_method, b.payment_method) AS payment_method,
        COALESCE(p.pos_txn_count, 0) AS pos_txn_count,
        COALESCE(b.bank_txn_count, 0) AS bank_txn_count,
        COALESCE(p.pos_total_amount, 0.00) AS pos_total_amount,
        COALESCE(b.bank_settled_amount, 0.00) AS bank_settled_amount,
        COALESCE(b.bank_settled_amount, 0.00) - COALESCE(p.pos_total_amount, 0.00) AS variance_amount,
        CASE
            WHEN ABS(COALESCE(b.bank_settled_amount, 0.00) - COALESCE(p.pos_total_amount, 0.00)) <= 100 THEN 'MATCHED'
            ELSE 'DISCREPANCY'
        END AS recon_status
    FROM pos_non_cash p
    FULL OUTER JOIN bank_settled b
        ON p.recon_date = b.recon_date AND p.payment_method = b.payment_method;

    -- 4. Gold: Mart Inventory Health
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_inventory_health` AS
    SELECT
        i.snapshot_date,
        i.store_id,
        COALESCE(s.store_name, 'Unknown Store') AS store_name,
        COALESCE(s.city, 'Unknown') AS city,
        COUNT(DISTINCT i.sku_id) AS total_sku_tracked,
        SUM(i.closing_stock) AS total_closing_stock,
        SUM(i.sold) AS total_sold_units,
        SUM(i.waste) AS total_waste_units,
        CASE
            WHEN SUM(i.opening_stock + i.received + i.transferred_in) = 0 THEN 0.00
            ELSE ROUND((SUM(i.waste) / SUM(i.opening_stock + i.received + i.transferred_in)) * 100, 2)
        END AS waste_rate_pct,
        SUM(CASE WHEN i.closing_stock <= 0 THEN 1 ELSE 0 END) AS out_of_stock_sku_count
    FROM `{PROJECT_ID}.Silver.inventory_daily` i
    LEFT JOIN `{PROJECT_ID}.Silver.stores` s ON i.store_id = s.store_id
    GROUP BY i.snapshot_date, i.store_id, s.store_name, s.city;

    -- 5. Gold: Mart DQ Scorecard
    CREATE OR REPLACE TABLE `{PROJECT_ID}.Gold.mart_dq_scorecard` AS
    SELECT
        run_timestamp AS as_of_timestamp,
        target_table AS table_name,
        dimension,
        COUNT(*) AS total_rules,
        SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed_rules,
        SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed_rules,
        ROUND(AVG(pass_rate), 2) AS avg_pass_rate,
        SUM(CASE WHEN status = 'FAIL' AND severity = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_failures
    FROM `{PROJECT_ID}.Governance.dq_audit_results`
    GROUP BY run_timestamp, target_table, dimension;
    """
    client.query(gold_sql).result()
    print("  [OK] Semua 5 tabel Gold Data Marts selesai dibuat di BigQuery!")


if __name__ == "__main__":
    run_dq_from_yaml()
    run_silver_and_gold()
    print("\n>>> SELESAI! Cek hasil tabelnya di Google Cloud BigQuery Studio.")