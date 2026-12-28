CREATE SCHEMA IF NOT EXISTS gold;

-- 1. Tabel  Transaksi Lengkap (core trx)
CREATE OR REPLACE TABLE gold.fact_transactions AS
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
    t.basket_size,
    t.gross_revenue,
    t.discount_amount,
    t.net_revenue,
    t.tax_amount,
    t.gross_profit,
    t.total_amount
FROM silver.transactions t
LEFT JOIN silver.stores s ON t.store_id = s.store_id
LEFT JOIN silver.customers c ON t.customer_id = c.customer_id;

-- 2. transaksi harian toko full(Executive & Tax Dashboard)
CREATE OR REPLACE TABLE gold.mart_daily_sales AS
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
FROM gold.fact_transactions
GROUP BY txn_date, store_id, store_name, city, region, store_type;

-- 3. Data Mart Rekonsiliasi Kasir vs Settlement Bank 
CREATE OR REPLACE TABLE gold.mart_bank_reconciliation AS
WITH pos_non_cash AS (
    SELECT
        txn_date AS recon_date,
        UPPER(TRIM(payment_method)) AS payment_method,
        COUNT(txn_id) AS pos_txn_count,
        SUM(total_amount) AS pos_total_amount
    FROM silver.transactions
    WHERE UPPER(TRIM(COALESCE(payment_method, ''))) <> 'CASH'
    GROUP BY txn_date, UPPER(TRIM(payment_method))
),
bank_settled AS (
    SELECT
        settlement_date AS recon_date,
        UPPER(TRIM(payment_method)) AS payment_method,
        SUM(transaction_count) AS bank_txn_count,
        SUM(settlement_amount) AS bank_settled_amount
    FROM silver.bank_settlements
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
    COALESCE(b.bank_settled_amount, 0.00) - COALESCE(p.pos_total_amount, 0.00) AS variance_amount, -- cek selisih bank recon dengan data masuk
    CASE
        WHEN ABS(COALESCE(b.bank_settled_amount, 0.00) - COALESCE(p.pos_total_amount, 0.00)) <= 100 THEN 'MATCHED'
        ELSE 'DISCREPANCY'
    END AS recon_status
FROM pos_non_cash p
FULL OUTER JOIN bank_settled b
    ON p.recon_date = b.recon_date AND p.payment_method = b.payment_method;

-- 4. stock
CREATE OR REPLACE TABLE gold.mart_inventory_health AS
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
FROM silver.inventory_daily i
LEFT JOIN silver.stores s ON i.store_id = s.store_id

GROUP BY i.snapshot_date, i.store_id, s.store_name, s.city;

-- 5. score card . governance
CREATE OR REPLACE TABLE gold.mart_dq_scorecard AS
SELECT
    as_of_timestamp,
    table_name,
    dimension,
    COUNT(*) AS total_rules,
    SUM(CASE WHEN status = 'PASS' THEN 1 ELSE 0 END) AS passed_rules,
    SUM(CASE WHEN status = 'FAIL' THEN 1 ELSE 0 END) AS failed_rules,
    ROUND(AVG(pass_rate), 2) AS avg_pass_rate,
    SUM(CASE WHEN status = 'FAIL' AND severity = 'CRITICAL' THEN 1 ELSE 0 END) AS critical_failures
FROM governance.dq_audit_results
WHERE run_id = (
    SELECT run_id FROM governance.dq_audit_results ORDER BY executed_at DESC LIMIT 1
)
GROUP BY as_of_timestamp, table_name, dimension;
