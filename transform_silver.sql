CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS governance;

-- 1. CUSTOMERS -> silver.customers
-- 1. Tampung pelanggan dengan NIK (bukan 16 digit) atau Email tidak valid ke Quarantine
CREATE OR REPLACE TABLE governance.quarantine_customers AS
SELECT *,
    'DQ-CUST: NIK atau Email tidak valid' AS quarantine_reason
FROM bronze.customers
WHERE NOT regexp_matches(TRIM(COALESCE(nik, '')), '^[0-9]{16}$')
   OR NOT regexp_matches(TRIM(COALESCE(email, '')), '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$');

-- 2. Simpan pelanggan bersih ke Silver + Sensor PII (NIK & Phone)
-- 1. Isolasi data pelanggan dengan NIK (bukan 16 digit) atau Email tidak valid ke Quarantine
CREATE OR REPLACE TABLE governance.quarantine_customers AS
SELECT *,
    'DQ-CUST: NIK bukan 16 digit atau format Email tidak valid' AS quarantine_reason
FROM bronze.customers
WHERE NOT regexp_matches(TRIM(COALESCE(nik, '')), '^[0-9]{16}$')
   OR NOT regexp_matches(TRIM(COALESCE(email, '')), '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$');

-- 2. Simpan pelanggan bersih ke Silver + PII Masking (NIK, Phone, Email) untuk kepatuhan privasi data
CREATE OR REPLACE TABLE silver.customers AS
SELECT DISTINCT * REPLACE (
    LEFT(TRIM(nik), 4) || '********' || RIGHT(TRIM(nik), 4) AS nik,
    LEFT(TRIM(phone), 4) || '****' || RIGHT(TRIM(phone), 3) AS phone,
    LEFT(TRIM(email), 2) || '***@' || SPLIT_PART(TRIM(email), '@', 2) AS email
)
FROM bronze.customers
WHERE regexp_matches(TRIM(COALESCE(nik, '')), '^[0-9]{16}$')
  AND regexp_matches(TRIM(COALESCE(email, '')), '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$');

-- 2. STORES -> silver.stores
CREATE OR REPLACE TABLE silver.stores AS
SELECT DISTINCT *
FROM bronze.stores;

-- 3. TRANSACTIONS -> Pisahkan valid ke silver, bermasalah ke quarantine
-- 3. TRANSACTIONS -> Loloskan hanya yang selisih pajaknya <= 1 (134.869 baris)
CREATE OR REPLACE TABLE silver.transactions AS
SELECT DISTINCT *
FROM bronze.transactions
WHERE ABS(
    TRY_CAST(tax_amount AS DECIMAL(18,2)) - 
    ((TRY_CAST(total_amount AS DECIMAL(18,2)) - COALESCE(TRY_CAST(discount_amount AS DECIMAL(18,2)), 0)) * 0.11)
) <= 1;

-- Pindahkan 2.176 baris yang salah hitung pajak ke Quarantine
CREATE OR REPLACE TABLE governance.quarantine_transactions AS
SELECT 
    *,
    ABS(
        TRY_CAST(tax_amount AS DECIMAL(18,2)) - 
        ((TRY_CAST(total_amount AS DECIMAL(18,2)) - COALESCE(TRY_CAST(discount_amount AS DECIMAL(18,2)), 0)) * 0.11)
    ) AS selisih,
    'DQ-TXN-06: Selisih PPN 11% melebihi toleransi 1' AS quarantine_reason
FROM bronze.transactions
WHERE ABS(
    TRY_CAST(tax_amount AS DECIMAL(18,2)) - 
    ((TRY_CAST(total_amount AS DECIMAL(18,2)) - COALESCE(TRY_CAST(discount_amount AS DECIMAL(18,2)), 0)) * 0.11)
) > 1
OR TRY_CAST(tax_amount AS DECIMAL(18,2)) IS NULL;



-- 4. INVENTORY DAILY -> Pisahkan valid ke silver, bermasalah ke quarantine
CREATE OR REPLACE TABLE silver.inventory_daily AS
SELECT DISTINCT *
FROM bronze.inventory_daily
WHERE TRY_CAST(closing_stock AS INTEGER) IS NOT NULL
  AND TRY_CAST(closing_stock AS INTEGER) >= 0;

CREATE OR REPLACE TABLE governance.quarantine_inventory_daily AS
SELECT *, 'DQ-INV-02: closing_stock invalid/null' AS quarantine_reason
FROM bronze.inventory_daily
WHERE TRY_CAST(closing_stock AS INTEGER) IS NULL
   OR TRY_CAST(closing_stock AS INTEGER) < 0;


CREATE OR REPLACE TABLE silver.bank_settlements AS
SELECT DISTINCT *
FROM bronze.bank_settlements
WHERE settlement_amount IS NOT NULL;
