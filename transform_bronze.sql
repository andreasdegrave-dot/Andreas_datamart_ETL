CREATE SCHEMA IF NOT EXISTS bronze;

-- 1. Tabel Transaksi
CREATE OR REPLACE VIEW bronze.transactions AS
SELECT * REPLACE (
    TRY_CAST(txn_timestamp AS TIMESTAMP) AS txn_timestamp,
    TRY_CAST(txn_date AS DATE) AS txn_date,
    TRY_CAST(total_amount AS DECIMAL(18,2)) AS total_amount,
    TRY_CAST(gross_revenue AS DECIMAL(18,2)) AS gross_revenue,
    TRY_CAST(discount_amount AS DECIMAL(18,2)) AS discount_amount,
    TRY_CAST(net_revenue AS DECIMAL(18,2)) AS net_revenue,
    TRY_CAST(cogs AS DECIMAL(18,2)) AS cogs,
    TRY_CAST(gross_profit AS DECIMAL(18,2)) AS gross_profit,
    TRY_CAST(tax_amount AS DECIMAL(18,2)) AS tax_amount,
    TRY_CAST(basket_size AS BIGINT) AS basket_size
)
FROM read_csv('megamart_dataset/transactions.csv', all_varchar=true, header=true);

-- 2. Tabel Pelanggan
CREATE OR REPLACE VIEW bronze.customers AS
SELECT * REPLACE (
    TRY_CAST(registration_date AS DATE) AS registration_date,
    TRY_CAST(lifetime_value AS DECIMAL(18,2)) AS lifetime_value,
    TRY_CAST(consent_marketing AS BOOLEAN) AS consent_marketing,
    TRY_CAST(consent_analytics AS BOOLEAN) AS consent_analytics,
    TRY_CAST(consent_third_party AS BOOLEAN) AS consent_third_party,
    TRY_CAST(churn_risk_score AS DECIMAL(5,2)) AS churn_risk_score,
    TRY_CAST(first_purchase_date AS DATE) AS first_purchase_date,
    TRY_CAST(last_purchase_date AS DATE) AS last_purchase_date
)
FROM read_csv('megamart_dataset/customers.csv', all_varchar=true, header=true);

-- 3. Tabel Stok Harian
CREATE OR REPLACE VIEW bronze.inventory_daily AS
SELECT * REPLACE (
    TRY_CAST(snapshot_date AS DATE) AS snapshot_date,
    TRY_CAST(opening_stock AS BIGINT) AS opening_stock,
    TRY_CAST(received AS BIGINT) AS received,
    TRY_CAST(sold AS BIGINT) AS sold,
    TRY_CAST(transferred_in AS BIGINT) AS transferred_in,
    TRY_CAST(transferred_out AS BIGINT) AS transferred_out,
    TRY_CAST(waste AS DECIMAL(10,3)) AS waste,
    TRY_CAST(closing_stock AS DECIMAL(10,3)) AS closing_stock
)
FROM read_csv('megamart_dataset/inventory_daily.csv', all_varchar=true, header=true);

-- 4. Tabel Master Toko
CREATE OR REPLACE VIEW bronze.stores AS
SELECT * REPLACE (
    TRY_CAST(opening_date AS DATE) AS opening_date,
    TRY_CAST(store_size_sqm AS BIGINT) AS store_size_sqm,
    TRY_CAST(monthly_rent AS DECIMAL(18,2)) AS monthly_rent
)
FROM read_csv('megamart_dataset/stores.csv', all_varchar=true, header=true);

-- 5. Tabel Settlement Bank
CREATE OR REPLACE VIEW bronze.bank_settlements AS
SELECT * REPLACE (
    TRY_CAST(settlement_date AS DATE) AS settlement_date,
    TRY_CAST(settlement_amount AS DECIMAL(18,2)) AS settlement_amount,
    TRY_CAST(transaction_count AS BIGINT) AS transaction_count
)
FROM read_csv('megamart_dataset/bank_settlements.csv', all_varchar=true, header=true);
