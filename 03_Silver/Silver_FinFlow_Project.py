-- Databricks notebook source
-- Silver Layer

-- COMMAND ----------

-- Inspect bronze: customers record
SELECT *
FROM Finflow_Project_catalog.bronze.customers
LIMIT 20;

-- COMMAND ----------

-- Duplicate check
DESCRIBE Finflow_Project_catalog.bronze.customers;

-- COMMAND ----------

-- (pointed at bronze: silver.customers does not exist yet at this stage)
SELECT
    customer_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.customers
GROUP BY customer_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customers
FROM Finflow_Project_catalog.bronze.customers;

-- COMMAND ----------

-- Create silver schema
CREATE SCHEMA IF NOT EXISTS Finflow_Project_catalog.silver;

-- COMMAND ----------

-- First transformation: select + standardize
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.customers
USING DELTA
AS
SELECT
    customer_id,

    TRIM(first_name) AS first_name,
    TRIM(last_name) AS last_name,

    UPPER(TRIM(gender)) AS gender,

    CAST(date_of_birth AS DATE) AS date_of_birth,

    UPPER(TRIM(city)) AS city,
    UPPER(TRIM(state)) AS state,
    UPPER(TRIM(country)) AS country,

    UPPER(TRIM(kyc_status)) AS kyc_status,
    UPPER(TRIM(risk_rating)) AS risk_rating,
    UPPER(TRIM(customer_segment)) AS customer_segment,

    ingestion_timestamp

FROM Finflow_Project_catalog.bronze.customers;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.silver.customers
LIMIT 20;

-- COMMAND ----------

DESCRIBE Finflow_Project_catalog.silver.customers;

-- COMMAND ----------

-- NULL handling
SELECT
    COUNT(*) AS total_records,

    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
    SUM(CASE WHEN first_name IS NULL THEN 1 ELSE 0 END) AS null_first_name,
    SUM(CASE WHEN last_name IS NULL THEN 1 ELSE 0 END) AS null_last_name,
    SUM(CASE WHEN date_of_birth IS NULL THEN 1 ELSE 0 END) AS null_dob,
    SUM(CASE WHEN gender IS NULL THEN 1 ELSE 0 END) AS null_gender,
    SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS null_city,
    SUM(CASE WHEN kyc_status IS NULL THEN 1 ELSE 0 END) AS null_kyc,
    SUM(CASE WHEN risk_rating IS NULL THEN 1 ELSE 0 END) AS null_risk_rating,
    SUM(CASE WHEN customer_segment IS NULL THEN 1 ELSE 0 END) AS null_segment

FROM Finflow_Project_catalog.silver.customers;

-- COMMAND ----------

-- Duplicate customers
SELECT
    customer_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.customers
GROUP BY customer_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(DISTINCT ingestion_timestamp) AS distinct_ingestion_times
FROM Finflow_Project_catalog.silver.customers
GROUP BY customer_id
HAVING COUNT(*) > 1
ORDER BY distinct_ingestion_times DESC;

-- COMMAND ----------

SELECT
    COUNT(*) AS duplicate_customer_ids,
    SUM(
        CASE
            WHEN first_name_versions = 1
             AND last_name_versions = 1
             AND gender_versions = 1
             AND dob_versions = 1
             AND city_versions = 1
             AND state_versions = 1
             AND country_versions = 1
             AND kyc_versions = 1
             AND risk_versions = 1
             AND segment_versions = 1
            THEN 1
            ELSE 0
        END
    ) AS exact_duplicate_ids,
    SUM(
        CASE
            WHEN first_name_versions > 1
              OR last_name_versions > 1
              OR gender_versions > 1
              OR dob_versions > 1
              OR city_versions > 1
              OR state_versions > 1
              OR country_versions > 1
              OR kyc_versions > 1
              OR risk_versions > 1
              OR segment_versions > 1
            THEN 1
            ELSE 0
        END
    ) AS conflicting_duplicate_ids
FROM (
    SELECT
        customer_id,
        COUNT(*) AS record_count,
        COUNT(DISTINCT first_name) AS first_name_versions,
        COUNT(DISTINCT last_name) AS last_name_versions,
        COUNT(DISTINCT gender) AS gender_versions,
        COUNT(DISTINCT date_of_birth) AS dob_versions,
        COUNT(DISTINCT city) AS city_versions,
        COUNT(DISTINCT state) AS state_versions,
        COUNT(DISTINCT country) AS country_versions,
        COUNT(DISTINCT kyc_status) AS kyc_versions,
        COUNT(DISTINCT risk_rating) AS risk_versions,
        COUNT(DISTINCT customer_segment) AS segment_versions
    FROM Finflow_Project_catalog.silver.customers
    GROUP BY customer_id
    HAVING COUNT(*) > 1
) d;

-- COMMAND ----------

CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.customers
USING DELTA
AS
WITH standardized AS (
    SELECT
        customer_id,
        TRIM(first_name) AS first_name,
        TRIM(last_name) AS last_name,

        CASE
            WHEN UPPER(TRIM(gender)) IN ('M', 'MALE') THEN 'M'
            WHEN UPPER(TRIM(gender)) IN ('F', 'FEMALE') THEN 'F'
            WHEN UPPER(TRIM(gender)) IN ('O', 'OTHER') THEN 'O'
            ELSE UPPER(TRIM(gender))
        END AS gender,

        CAST(date_of_birth AS DATE) AS date_of_birth,
        UPPER(TRIM(city)) AS city,
        UPPER(TRIM(state)) AS state,
        UPPER(TRIM(country)) AS country,
        UPPER(TRIM(kyc_status)) AS kyc_status,
        UPPER(TRIM(risk_rating)) AS risk_rating,
        UPPER(TRIM(customer_segment)) AS customer_segment,
        ingestion_timestamp
    FROM Finflow_Project_catalog.bronze.customers
),

deduplicated AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY
                CASE WHEN country IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN state IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN city IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN kyc_status IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN risk_rating IS NOT NULL THEN 1 ELSE 0 END DESC,
                CASE WHEN customer_segment IS NOT NULL THEN 1 ELSE 0 END DESC
        ) AS rn
    FROM standardized
)

SELECT
    customer_id,
    first_name,
    last_name,
    gender,
    date_of_birth,
    city,
    state,
    country,
    kyc_status,
    risk_rating,
    customer_segment,
    ingestion_timestamp
FROM deduplicated
WHERE rn = 1;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customers,
    COUNT(*) - COUNT(DISTINCT customer_id) AS duplicate_records,
    COUNT(DISTINCT gender) AS gender_categories
FROM Finflow_Project_catalog.silver.customers;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT customer_id) AS unique_customer_ids
FROM Finflow_Project_catalog.silver.customers;

-- COMMAND ----------

-- Business-value validation: KYC values
SELECT
    kyc_status,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.customers
GROUP BY kyc_status
ORDER BY record_count DESC;

-- COMMAND ----------

-- Risk ratings
SELECT
    risk_rating,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.customers
GROUP BY risk_rating
ORDER BY record_count DESC;

-- COMMAND ----------

-- Customer segments
SELECT
    customer_segment,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.customers
GROUP BY customer_segment
ORDER BY record_count DESC;

-- COMMAND ----------

-- Gender
SELECT
    gender,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.customers
GROUP BY gender
ORDER BY record_count DESC;

-- COMMAND ----------

-- Date validation
SELECT
    MIN(date_of_birth) AS earliest_dob,
    MAX(date_of_birth) AS latest_dob,
    COUNT(*) AS total_records,
    SUM(
        CASE
            WHEN date_of_birth > CURRENT_DATE() THEN 1
            ELSE 0
        END
    ) AS future_dob_records
FROM Finflow_Project_catalog.silver.customers;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.silver.customers
LIMIT 10;

-- COMMAND ----------

-- Accounts record
DESCRIBE Finflow_Project_catalog.bronze.accounts;

-- COMMAND ----------

-- Create silver.accounts
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.accounts
USING DELTA
AS
SELECT
    account_id,
    customer_id,
    TRIM(account_type) AS account_type,
    branch_id,
    UPPER(TRIM(currency)) AS currency,
    CAST(opening_date AS DATE) AS opening_date,
    UPPER(TRIM(status)) AS status,
    CAST(credit_limit AS DECIMAL(18,2)) AS credit_limit,
    ingestion_timestamp
FROM Finflow_Project_catalog.bronze.accounts;

-- COMMAND ----------

-- Profile the silver table
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT account_id) AS unique_accounts,

    SUM(CASE WHEN account_id IS NULL THEN 1 ELSE 0 END) AS null_account_id,
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
    SUM(CASE WHEN branch_id IS NULL THEN 1 ELSE 0 END) AS null_branch_id,
    SUM(CASE WHEN account_type IS NULL THEN 1 ELSE 0 END) AS null_account_type,
    SUM(CASE WHEN currency IS NULL THEN 1 ELSE 0 END) AS null_currency,
    SUM(CASE WHEN opening_date IS NULL THEN 1 ELSE 0 END) AS null_opening_date,
    SUM(CASE WHEN status IS NULL THEN 1 ELSE 0 END) AS null_status,
    SUM(CASE WHEN credit_limit IS NULL THEN 1 ELSE 0 END) AS null_credit_limit

FROM Finflow_Project_catalog.silver.accounts;

-- COMMAND ----------

SELECT account_type, COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.accounts
GROUP BY account_type
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT status, COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.accounts
GROUP BY status
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT currency, COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.accounts
GROUP BY currency
ORDER BY record_count DESC;

-- COMMAND ----------

-- Check duplicate account IDs
SELECT
    account_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.accounts
GROUP BY account_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

-- Check impossible dates / credit limits
SELECT
    COUNT(*) AS invalid_records
FROM Finflow_Project_catalog.silver.accounts
WHERE opening_date > CURRENT_DATE()
   OR credit_limit < 0;

-- COMMAND ----------

-- Relationships
SELECT
    a.account_id,
    a.customer_id
FROM Finflow_Project_catalog.silver.accounts a
LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON a.customer_id = c.customer_id
WHERE a.customer_id IS NOT NULL
  AND c.customer_id IS NULL;

-- COMMAND ----------

-- Transactions records
DESCRIBE Finflow_Project_catalog.bronze.transactions;

-- COMMAND ----------

-- Create silver.transactions
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.transactions
USING DELTA
AS
SELECT
    transaction_id,

    COALESCE(
        try_to_timestamp(transaction_timestamp, 'yyyy-MM-dd HH:mm:ss'),
        try_to_timestamp(transaction_timestamp, 'yyyy/MM/dd HH:mm:ss')
    ) AS transaction_timestamp,

    customer_id,
    account_id,
    merchant_id,

    UPPER(TRIM(transaction_type)) AS transaction_type,
    UPPER(TRIM(channel)) AS channel,

    CAST(amount AS DECIMAL(18,2)) AS amount,

    UPPER(TRIM(currency)) AS currency,
    UPPER(TRIM(status)) AS status,
    UPPER(TRIM(source_system)) AS source_system,

    ingestion_timestamp

FROM Finflow_Project_catalog.bronze.transactions;

-- COMMAND ----------

SELECT
    transaction_id,
    transaction_timestamp
FROM Finflow_Project_catalog.silver.transactions
LIMIT 20;

-- COMMAND ----------

-- Profile transactions
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT transaction_id) AS unique_transactions,

    SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) AS null_transaction_id,
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
    SUM(CASE WHEN account_id IS NULL THEN 1 ELSE 0 END) AS null_account_id,
    SUM(CASE WHEN merchant_id IS NULL THEN 1 ELSE 0 END) AS null_merchant_id,
    SUM(CASE WHEN transaction_timestamp IS NULL THEN 1 ELSE 0 END) AS null_timestamp,
    SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END) AS null_amount,
    SUM(CASE WHEN currency IS NULL THEN 1 ELSE 0 END) AS null_currency,
    SUM(CASE WHEN status IS NULL THEN 1 ELSE 0 END) AS null_status

FROM Finflow_Project_catalog.silver.transactions;

-- COMMAND ----------

SELECT
    transaction_type,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.transactions
GROUP BY transaction_type
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT
    channel,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.transactions
GROUP BY channel
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT
    status,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.transactions
GROUP BY status
ORDER BY record_count DESC;

-- COMMAND ----------

-- Financial validation
SELECT
    MIN(amount) AS minimum_amount,
    MAX(amount) AS maximum_amount,
    AVG(amount) AS average_amount,
    SUM(CASE WHEN amount <= 0 THEN 1 ELSE 0 END) AS non_positive_amounts
FROM Finflow_Project_catalog.silver.transactions;

-- COMMAND ----------

-- Duplicate transactions
SELECT
    transaction_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.transactions
GROUP BY transaction_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

-- Referential integrity
SELECT
    t.transaction_id,
    t.account_id
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.accounts a
    ON t.account_id = a.account_id
WHERE t.account_id IS NOT NULL
  AND a.account_id IS NULL;

-- COMMAND ----------

SELECT
    t.transaction_id,
    t.account_id
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.accounts a
    ON t.account_id = a.account_id
WHERE t.account_id IS NOT NULL
  AND a.account_id IS NULL;

-- COMMAND ----------

SELECT
    t.transaction_id,
    t.customer_id
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON t.customer_id = c.customer_id
WHERE t.customer_id IS NOT NULL
  AND c.customer_id IS NULL;

-- COMMAND ----------

-- Merchants record
DESCRIBE Finflow_Project_catalog.bronze.merchants;

-- COMMAND ----------

-- Standardize merchants
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.merchants
USING DELTA
AS
SELECT
    merchant_id,
    TRIM(merchant_name) AS merchant_name,
    UPPER(TRIM(merchant_category)) AS merchant_category,
    UPPER(TRIM(city)) AS city,
    UPPER(TRIM(state)) AS state,
    UPPER(TRIM(country)) AS country,
    UPPER(TRIM(risk_rating)) AS risk_rating,
    ingestion_timestamp
FROM Finflow_Project_catalog.bronze.merchants;

-- COMMAND ----------

-- Profile
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT merchant_id) AS unique_merchants,

    SUM(CASE WHEN merchant_id IS NULL THEN 1 ELSE 0 END) AS null_merchant_id,
    SUM(CASE WHEN merchant_name IS NULL THEN 1 ELSE 0 END) AS null_merchant_name,
    SUM(CASE WHEN merchant_category IS NULL THEN 1 ELSE 0 END) AS null_category,
    SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS null_city,
    SUM(CASE WHEN risk_rating IS NULL THEN 1 ELSE 0 END) AS null_risk_rating

FROM Finflow_Project_catalog.silver.merchants;

-- COMMAND ----------

SELECT
    merchant_category,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.merchants
GROUP BY merchant_category
ORDER BY record_count DESC;

-- COMMAND ----------

SELECT
    merchant_category,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.merchants
GROUP BY merchant_category
ORDER BY record_count DESC;

-- COMMAND ----------

-- Duplicate check
SELECT
    merchant_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.merchants
GROUP BY merchant_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

-- Transaction -> merchant check
SELECT
    t.transaction_id,
    t.merchant_id
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.merchants m
    ON t.merchant_id = m.merchant_id
WHERE t.merchant_id IS NOT NULL
  AND m.merchant_id IS NULL;

-- COMMAND ----------

-- Branches record
DESCRIBE Finflow_Project_catalog.bronze.branches;

-- COMMAND ----------

-- Create the Silver table
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.branches
USING DELTA
AS
SELECT
    branch_id,
    TRIM(branch_name) AS branch_name,
    UPPER(TRIM(city)) AS city,
    UPPER(TRIM(state)) AS state,
    UPPER(TRIM(branch_type)) AS branch_type,
    ingestion_timestamp
FROM Finflow_Project_catalog.bronze.branches;

-- COMMAND ----------

-- Profile it
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT branch_id) AS unique_branches,

    SUM(CASE WHEN branch_id IS NULL THEN 1 ELSE 0 END) AS null_branch_id,
    SUM(CASE WHEN branch_name IS NULL THEN 1 ELSE 0 END) AS null_branch_name,
    SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS null_city,
    SUM(CASE WHEN state IS NULL THEN 1 ELSE 0 END) AS null_state,
    SUM(CASE WHEN branch_type IS NULL THEN 1 ELSE 0 END) AS null_branch_type

FROM Finflow_Project_catalog.silver.branches;

-- COMMAND ----------

-- Check branch types
SELECT
    branch_type,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.branches
GROUP BY branch_type
ORDER BY record_count DESC;

-- COMMAND ----------

-- Check duplicates
SELECT
    branch_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.branches
GROUP BY branch_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

-- Check the account -> branch relationship
SELECT
    a.account_id,
    a.branch_id
FROM Finflow_Project_catalog.silver.accounts a
LEFT JOIN Finflow_Project_catalog.silver.branches b
    ON a.branch_id = b.branch_id
WHERE a.branch_id IS NOT NULL
  AND b.branch_id IS NULL;

-- COMMAND ----------

-- AML alerts: create silver branches
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.branches
USING DELTA
AS
SELECT
    branch_id,
    TRIM(branch_name) AS branch_name,
    UPPER(TRIM(city)) AS city,
    UPPER(TRIM(state)) AS state,
    UPPER(TRIM(branch_type)) AS branch_type,
    ingestion_timestamp
FROM Finflow_Project_catalog.bronze.branches;

-- COMMAND ----------

-- Profile it
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT branch_id) AS unique_branches,
    SUM(CASE WHEN branch_id IS NULL THEN 1 ELSE 0 END) AS null_branch_id,
    SUM(CASE WHEN branch_name IS NULL THEN 1 ELSE 0 END) AS null_branch_name,
    SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END) AS null_city,
    SUM(CASE WHEN state IS NULL THEN 1 ELSE 0 END) AS null_state,
    SUM(CASE WHEN branch_type IS NULL THEN 1 ELSE 0 END) AS null_branch_type
FROM Finflow_Project_catalog.silver.branches;

-- COMMAND ----------

-- Check branch type
SELECT
    branch_type,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.branches
GROUP BY branch_type
ORDER BY record_count DESC;

-- COMMAND ----------

-- Duplicate branches
SELECT
    branch_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.branches
GROUP BY branch_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

-- Account branch relationship
SELECT
    a.account_id,
    a.branch_id
FROM Finflow_Project_catalog.silver.accounts a
LEFT JOIN Finflow_Project_catalog.silver.branches b
    ON a.branch_id = b.branch_id
WHERE a.branch_id IS NOT NULL
  AND b.branch_id IS NULL;

-- COMMAND ----------

-- AML alert record
DESCRIBE Finflow_Project_catalog.bronze.aml_alerts;

-- COMMAND ----------

-- Create silver.aml_alerts
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.aml_alerts
USING DELTA
AS
SELECT
    alert_id,
    transaction_id,
    customer_id,
    CAST(alert_timestamp AS TIMESTAMP) AS alert_timestamp,
    UPPER(TRIM(alert_type)) AS alert_type,
    UPPER(TRIM(severity)) AS severity,
    UPPER(TRIM(case_status)) AS case_status,
    TRIM(investigator) AS investigator,
    ingestion_timestamp
FROM Finflow_Project_catalog.bronze.aml_alerts;

-- COMMAND ----------

-- Profile
SELECT
    COUNT(*) AS total_records,
    COUNT(DISTINCT alert_id) AS unique_alerts,

    SUM(CASE WHEN alert_id IS NULL THEN 1 ELSE 0 END) AS null_alert_id,
    SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) AS null_transaction_id,
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
    SUM(CASE WHEN alert_timestamp IS NULL THEN 1 ELSE 0 END) AS null_alert_timestamp,
    SUM(CASE WHEN alert_type IS NULL THEN 1 ELSE 0 END) AS null_alert_type,
    SUM(CASE WHEN severity IS NULL THEN 1 ELSE 0 END) AS null_severity,
    SUM(CASE WHEN case_status IS NULL THEN 1 ELSE 0 END) AS null_case_status,
    SUM(CASE WHEN investigator IS NULL THEN 1 ELSE 0 END) AS null_investigator

FROM Finflow_Project_catalog.silver.aml_alerts;

-- COMMAND ----------

-- Profile AML categories: alert type
SELECT
    alert_type,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.aml_alerts
GROUP BY alert_type
ORDER BY record_count DESC;

-- COMMAND ----------

-- Severity
SELECT
    severity,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.aml_alerts
GROUP BY severity
ORDER BY record_count DESC;

-- COMMAND ----------

-- Case status
SELECT
    case_status,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.aml_alerts
GROUP BY case_status
ORDER BY record_count DESC;

-- COMMAND ----------

-- Duplicate alert
SELECT
    alert_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.aml_alerts
GROUP BY alert_id
HAVING COUNT(*) > 1
ORDER BY record_count DESC;

-- COMMAND ----------

-- Future alert timestamp
SELECT
    COUNT(*) AS future_alerts
FROM Finflow_Project_catalog.silver.aml_alerts
WHERE alert_timestamp > CURRENT_TIMESTAMP();

-- COMMAND ----------

-- Relationship check: Alert -> Transaction
SELECT
    a.alert_id,
    a.transaction_id
FROM Finflow_Project_catalog.silver.aml_alerts a
LEFT JOIN Finflow_Project_catalog.silver.transactions t
    ON a.transaction_id = t.transaction_id
WHERE a.transaction_id IS NOT NULL
  AND t.transaction_id IS NULL;

-- COMMAND ----------

-- Alert -> Customer
SELECT
    a.alert_id,
    a.customer_id
FROM Finflow_Project_catalog.silver.aml_alerts a
LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON a.customer_id = c.customer_id
WHERE a.customer_id IS NOT NULL
  AND c.customer_id IS NULL;

-- COMMAND ----------

-- Silver sanity check
SELECT 'customers' AS table_name, COUNT(*) AS record_count
FROM Finflow_Project_catalog.silver.customers

UNION ALL

SELECT 'accounts', COUNT(*)
FROM Finflow_Project_catalog.silver.accounts

UNION ALL

SELECT 'transactions', COUNT(*)
FROM Finflow_Project_catalog.silver.transactions

UNION ALL

SELECT 'merchants', COUNT(*)
FROM Finflow_Project_catalog.silver.merchants

UNION ALL

SELECT 'branches', COUNT(*)
FROM Finflow_Project_catalog.silver.branches

UNION ALL

SELECT 'aml_alerts', COUNT(*)
FROM Finflow_Project_catalog.silver.aml_alerts;

-- COMMAND ----------

-- Solving problems such as duplication: we solved the customer duplicate problem earlier,
-- the same approach is applied to the other tables below.

-- ============================================================
-- SILVER READINESS CHECK
-- ============================================================

WITH
customer_check AS (
    SELECT
        'customers' AS table_name,
        COUNT(*) AS total_rows,
        COUNT(DISTINCT customer_id) AS unique_keys,
        SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_keys
    FROM Finflow_Project_catalog.silver.customers
),

account_check AS (
    SELECT
        'accounts',
        COUNT(*),
        COUNT(DISTINCT account_id),
        SUM(CASE WHEN account_id IS NULL THEN 1 ELSE 0 END)
    FROM Finflow_Project_catalog.silver.accounts
),

transaction_check AS (
    SELECT
        'transactions',
        COUNT(*),
        COUNT(DISTINCT transaction_id),
        SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END)
    FROM Finflow_Project_catalog.silver.transactions
),

merchant_check AS (
    SELECT
        'merchants',
        COUNT(*),
        COUNT(DISTINCT merchant_id),
        SUM(CASE WHEN merchant_id IS NULL THEN 1 ELSE 0 END)
    FROM Finflow_Project_catalog.silver.merchants
),

branch_check AS (
    SELECT
        'branches',
        COUNT(*),
        COUNT(DISTINCT branch_id),
        SUM(CASE WHEN branch_id IS NULL THEN 1 ELSE 0 END)
    FROM Finflow_Project_catalog.silver.branches
),

aml_check AS (
    SELECT
        'aml_alerts',
        COUNT(*),
        COUNT(DISTINCT alert_id),
        SUM(CASE WHEN alert_id IS NULL THEN 1 ELSE 0 END)
    FROM Finflow_Project_catalog.silver.aml_alerts
)

SELECT * FROM customer_check
UNION ALL
SELECT * FROM account_check
UNION ALL
SELECT * FROM transaction_check
UNION ALL
SELECT * FROM merchant_check
UNION ALL
SELECT * FROM branch_check
UNION ALL
SELECT * FROM aml_check
ORDER BY table_name;

-- COMMAND ----------

-- ============================================================
-- SILVER REFERENTIAL INTEGRITY CHECK
-- ============================================================

SELECT 'accounts → customers' AS relationship,
       COUNT(*) AS orphan_records
FROM Finflow_Project_catalog.silver.accounts a
LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON a.customer_id = c.customer_id
WHERE a.customer_id IS NOT NULL
  AND c.customer_id IS NULL

UNION ALL

SELECT 'accounts → branches',
       COUNT(*)
FROM Finflow_Project_catalog.silver.accounts a
LEFT JOIN Finflow_Project_catalog.silver.branches b
    ON a.branch_id = b.branch_id
WHERE a.branch_id IS NOT NULL
  AND b.branch_id IS NULL

UNION ALL

SELECT 'transactions → customers',
       COUNT(*)
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON t.customer_id = c.customer_id
WHERE t.customer_id IS NOT NULL
  AND c.customer_id IS NULL

UNION ALL

SELECT 'transactions → accounts',
       COUNT(*)
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.accounts a
    ON t.account_id = a.account_id
WHERE t.account_id IS NOT NULL
  AND a.account_id IS NULL

UNION ALL

SELECT 'transactions → merchants',
       COUNT(*)
FROM Finflow_Project_catalog.silver.transactions t
LEFT JOIN Finflow_Project_catalog.silver.merchants m
    ON t.merchant_id = m.merchant_id
WHERE t.merchant_id IS NOT NULL
  AND m.merchant_id IS NULL

UNION ALL

SELECT 'AML → transactions',
       COUNT(*)
FROM Finflow_Project_catalog.silver.aml_alerts al
LEFT JOIN Finflow_Project_catalog.silver.transactions t
    ON al.transaction_id = t.transaction_id
WHERE al.transaction_id IS NOT NULL
  AND t.transaction_id IS NULL

UNION ALL

SELECT 'AML → customers',
       COUNT(*)
FROM Finflow_Project_catalog.silver.aml_alerts al
LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON al.customer_id = c.customer_id
WHERE al.customer_id IS NOT NULL
  AND c.customer_id IS NULL;

-- COMMAND ----------

-- Bronze
--    ↓
-- Silver transformation
--    ↓
-- QUALITY GATE
--    ↓
-- ❌ Accounts duplicates
-- ❌ Transaction duplicates
-- ❌ Merchant duplicates
-- ❌ Branch duplicates
-- ❌ AML duplicates
-- ❌ 2,513 broken merchant references
--    ↓
-- FIX
--    ↓
-- QUALITY GATE again
--    ↓
-- Silver ✅
--    ↓
-- Gold

-- COMMAND ----------

-- Duplicate-key handling uses a business key, ROW_NUMBER(), and retention of the canonical record.
--
-- PARTITION BY business_key
--         ↓
-- ROW_NUMBER()
--         ↓
-- keep rn = 1

SELECT
    'accounts' AS table_name,
    COUNT(*) AS duplicate_keys,
    SUM(CASE WHEN distinct_versions = 1 THEN 1 ELSE 0 END) AS exact_duplicates,
    SUM(CASE WHEN distinct_versions > 1 THEN 1 ELSE 0 END) AS conflicting_duplicates
FROM (
    SELECT
        account_id,
        COUNT(DISTINCT CONCAT_WS('|',
            customer_id,
            account_type,
            branch_id,
            currency,
            CAST(opening_date AS STRING),
            status,
            CAST(credit_limit AS STRING)
        )) AS distinct_versions
    FROM Finflow_Project_catalog.silver.accounts
    GROUP BY account_id
    HAVING COUNT(*) > 1
)

UNION ALL

SELECT
    'transactions',
    COUNT(*),
    SUM(CASE WHEN distinct_versions = 1 THEN 1 ELSE 0 END),
    SUM(CASE WHEN distinct_versions > 1 THEN 1 ELSE 0 END)
FROM (
    SELECT
        transaction_id,
        COUNT(DISTINCT CONCAT_WS('|',
            customer_id,
            account_id,
            merchant_id,
            CAST(transaction_timestamp AS STRING),
            transaction_type,
            channel,
            CAST(amount AS STRING),
            currency,
            status,
            source_system
        )) AS distinct_versions
    FROM Finflow_Project_catalog.silver.transactions
    GROUP BY transaction_id
    HAVING COUNT(*) > 1
)

UNION ALL

SELECT
    'merchants',
    COUNT(*),
    SUM(CASE WHEN distinct_versions = 1 THEN 1 ELSE 0 END),
    SUM(CASE WHEN distinct_versions > 1 THEN 1 ELSE 0 END)
FROM (
    SELECT
        merchant_id,
        COUNT(DISTINCT CONCAT_WS('|',
            merchant_name,
            merchant_category,
            city,
            state,
            country,
            risk_rating
        )) AS distinct_versions
    FROM Finflow_Project_catalog.silver.merchants
    GROUP BY merchant_id
    HAVING COUNT(*) > 1
)

UNION ALL

SELECT
    'branches',
    COUNT(*),
    SUM(CASE WHEN distinct_versions = 1 THEN 1 ELSE 0 END),
    SUM(CASE WHEN distinct_versions > 1 THEN 1 ELSE 0 END)
FROM (
    SELECT
        branch_id,
        COUNT(DISTINCT CONCAT_WS('|',
            branch_name,
            city,
            state,
            branch_type
        )) AS distinct_versions
    FROM Finflow_Project_catalog.silver.branches
    GROUP BY branch_id
    HAVING COUNT(*) > 1
)

UNION ALL

SELECT
    'aml_alerts',
    COUNT(*),
    SUM(CASE WHEN distinct_versions = 1 THEN 1 ELSE 0 END),
    SUM(CASE WHEN distinct_versions > 1 THEN 1 ELSE 0 END)
FROM (
    SELECT
        alert_id,
        COUNT(DISTINCT CONCAT_WS('|',
            transaction_id,
            customer_id,
            CAST(alert_timestamp AS STRING),
            alert_type,
            severity,
            case_status,
            investigator
        )) AS distinct_versions
    FROM Finflow_Project_catalog.silver.aml_alerts
    GROUP BY alert_id
    HAVING COUNT(*) > 1
)

ORDER BY table_name;

-- COMMAND ----------

-- ============================================================
-- SILVER DEDUPLICATION
-- Keep the most complete record for each business key.
-- Exact duplicates are automatically reduced to one record.
-- ============================================================

-- ACCOUNTS
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.accounts
USING DELTA
AS
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY account_id
            ORDER BY
                (
                    CASE WHEN customer_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN account_type IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN branch_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN currency IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN opening_date IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN status IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN credit_limit IS NOT NULL THEN 1 ELSE 0 END
                ) DESC,
                ingestion_timestamp DESC
        ) AS rn
    FROM Finflow_Project_catalog.silver.accounts
)
SELECT
    account_id,
    customer_id,
    account_type,
    branch_id,
    currency,
    opening_date,
    status,
    credit_limit,
    ingestion_timestamp
FROM ranked
WHERE rn = 1;

-- COMMAND ----------

-- TRANSACTIONS
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.transactions
USING DELTA
AS
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY transaction_id
            ORDER BY
                (
                    CASE WHEN transaction_timestamp IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN customer_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN account_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN merchant_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN transaction_type IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN channel IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN amount IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN currency IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN status IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN source_system IS NOT NULL THEN 1 ELSE 0 END
                ) DESC,
                ingestion_timestamp DESC
        ) AS rn
    FROM Finflow_Project_catalog.silver.transactions
)
SELECT
    transaction_id,
    transaction_timestamp,
    customer_id,
    account_id,
    merchant_id,
    transaction_type,
    channel,
    amount,
    currency,
    status,
    source_system,
    ingestion_timestamp
FROM ranked
WHERE rn = 1;

-- COMMAND ----------

-- MERCHANTS
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.merchants
USING DELTA
AS
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY merchant_id
            ORDER BY
                (
                    CASE WHEN merchant_name IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN merchant_category IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN city IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN state IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN country IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN risk_rating IS NOT NULL THEN 1 ELSE 0 END
                ) DESC,
                ingestion_timestamp DESC
        ) AS rn
    FROM Finflow_Project_catalog.silver.merchants
)
SELECT
    merchant_id,
    merchant_name,
    merchant_category,
    city,
    state,
    country,
    risk_rating,
    ingestion_timestamp
FROM ranked
WHERE rn = 1;

-- COMMAND ----------

-- BRANCHES
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.branches
USING DELTA
AS
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY branch_id
            ORDER BY
                (
                    CASE WHEN branch_name IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN city IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN state IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN branch_type IS NOT NULL THEN 1 ELSE 0 END
                ) DESC,
                ingestion_timestamp DESC
        ) AS rn
    FROM Finflow_Project_catalog.silver.branches
)
SELECT
    branch_id,
    branch_name,
    city,
    state,
    branch_type,
    ingestion_timestamp
FROM ranked
WHERE rn = 1;

-- COMMAND ----------

-- AML ALERTS
CREATE OR REPLACE TABLE Finflow_Project_catalog.silver.aml_alerts
USING DELTA
AS
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY alert_id
            ORDER BY
                (
                    CASE WHEN transaction_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN customer_id IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN alert_timestamp IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN alert_type IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN severity IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN case_status IS NOT NULL THEN 1 ELSE 0 END +
                    CASE WHEN investigator IS NOT NULL THEN 1 ELSE 0 END
                ) DESC,
                ingestion_timestamp DESC
        ) AS rn
    FROM Finflow_Project_catalog.silver.aml_alerts
)
SELECT
    alert_id,
    transaction_id,
    customer_id,
    alert_timestamp,
    alert_type,
    severity,
    case_status,
    investigator,
    ingestion_timestamp
FROM ranked
WHERE rn = 1;

-- COMMAND ----------

SELECT
    'customers' AS table_name,
    COUNT(*) AS total_rows,
    COUNT(DISTINCT customer_id) AS unique_keys
FROM Finflow_Project_catalog.silver.customers

UNION ALL

SELECT
    'accounts',
    COUNT(*),
    COUNT(DISTINCT account_id)
FROM Finflow_Project_catalog.silver.accounts

UNION ALL

SELECT
    'transactions',
    COUNT(*),
    COUNT(DISTINCT transaction_id)
FROM Finflow_Project_catalog.silver.transactions

UNION ALL

SELECT
    'merchants',
    COUNT(*),
    COUNT(DISTINCT merchant_id)
FROM Finflow_Project_catalog.silver.merchants

UNION ALL

SELECT
    'branches',
    COUNT(*),
    COUNT(DISTINCT branch_id)
FROM Finflow_Project_catalog.silver.branches

UNION ALL

SELECT
    'aml_alerts',
    COUNT(*),
    COUNT(DISTINCT alert_id)
FROM Finflow_Project_catalog.silver.aml_alerts

ORDER BY table_name;
