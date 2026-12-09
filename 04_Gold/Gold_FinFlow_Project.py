-- Databricks notebook source
-- Gold Layer

-- COMMAND ----------

-- Create gold schema
CREATE SCHEMA IF NOT EXISTS Finflow_Project_catalog.gold;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.silver.customers
LIMIT 5;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.silver.accounts
LIMIT 5;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.silver.transactions
LIMIT 5;

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(DISTINCT account_id) AS total_accounts,
    COUNT(DISTINCT CASE
        WHEN status = 'ACTIVE' THEN account_id
    END) AS active_accounts
FROM Finflow_Project_catalog.silver.accounts
GROUP BY customer_id
LIMIT 20;

-- COMMAND ----------

SELECT
    customer_id,

    COUNT(DISTINCT transaction_id) AS total_transactions,

    COUNT(DISTINCT CASE
        WHEN status = 'SUCCESS' THEN transaction_id
    END) AS successful_transactions,

    SUM(CASE
        WHEN status = 'SUCCESS' THEN amount
        ELSE 0
    END) AS total_transaction_amount,

    AVG(CASE
        WHEN status = 'SUCCESS' THEN amount
    END) AS average_transaction_amount

FROM Finflow_Project_catalog.silver.transactions
GROUP BY customer_id
LIMIT 20;

-- COMMAND ----------

-- gold.customer_360
-- Grain: one row = one customer (customer_id is unique)
-- Customer information + account metrics + transaction metrics
CREATE OR REPLACE TABLE Finflow_Project_catalog.gold.customer_360
USING DELTA
AS

WITH account_metrics AS (
    SELECT
        customer_id,
        COUNT(DISTINCT account_id) AS total_accounts,
        COUNT(DISTINCT CASE
            WHEN status = 'ACTIVE' THEN account_id
        END) AS active_accounts
    FROM Finflow_Project_catalog.silver.accounts
    GROUP BY customer_id
),

transaction_metrics AS (
    SELECT
        customer_id,
        COUNT(DISTINCT transaction_id) AS total_transactions,

        COUNT(DISTINCT CASE
            WHEN status = 'SUCCESS' THEN transaction_id
        END) AS successful_transactions,

        SUM(CASE
            WHEN status = 'SUCCESS' THEN amount
            ELSE 0
        END) AS total_transaction_amount,

        AVG(CASE
            WHEN status = 'SUCCESS' THEN amount
        END) AS average_transaction_amount

    FROM Finflow_Project_catalog.silver.transactions
    GROUP BY customer_id
)

SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.gender,
    c.date_of_birth,
    c.city,
    c.state,
    c.country,
    c.kyc_status,
    c.risk_rating,
    c.customer_segment,

    COALESCE(am.total_accounts, 0) AS total_accounts,
    COALESCE(am.active_accounts, 0) AS active_accounts,

    COALESCE(tm.total_transactions, 0) AS total_transactions,
    COALESCE(tm.successful_transactions, 0) AS successful_transactions,
    COALESCE(tm.total_transaction_amount, 0) AS total_transaction_amount,
    tm.average_transaction_amount

FROM Finflow_Project_catalog.silver.customers c

LEFT JOIN account_metrics am
    ON c.customer_id = am.customer_id

LEFT JOIN transaction_metrics tm
    ON c.customer_id = tm.customer_id;

-- COMMAND ----------

-- Expected after Silver is corrected: total_rows = 50000, unique_customers = 50000
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT customer_id) AS unique_customers
FROM Finflow_Project_catalog.gold.customer_360;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.gold.customer_360
LIMIT 10;

-- COMMAND ----------

DESCRIBE Finflow_Project_catalog.gold.customer_360;

-- COMMAND ----------

-- Gold Batch 1: Transaction Analytics
-- LEFT JOINs are used so that transactions with missing enrichment data
-- (e.g. the ~2.5K transactions with merchant_id not in the merchant master)
-- are not lost. The is_unmapped_merchant flag makes that issue visible.
CREATE OR REPLACE TABLE Finflow_Project_catalog.gold.transaction_analytics
USING DELTA
AS
SELECT
    t.transaction_id,
    t.transaction_timestamp,

    -- Customer
    t.customer_id,
    CONCAT(c.first_name, ' ', c.last_name) AS customer_name,
    c.customer_segment,
    c.risk_rating AS customer_risk_rating,
    c.city AS customer_city,
    c.state AS customer_state,

    -- Account
    t.account_id,
    a.account_type,
    a.status AS account_status,

    -- Merchant
    t.merchant_id,
    m.merchant_name,
    m.merchant_category,
    m.risk_rating AS merchant_risk_rating,

    -- Transaction
    t.transaction_type,
    t.channel,
    t.amount,
    t.currency,
    t.status AS transaction_status,
    t.source_system,

    -- Business flags
    CASE
        WHEN t.status = 'SUCCESS' THEN 1
        ELSE 0
    END AS is_successful,

    CASE
        WHEN t.amount < 0 THEN 1
        ELSE 0
    END AS is_negative_amount,

    CASE
        WHEN m.merchant_id IS NULL
             AND t.merchant_id IS NOT NULL
        THEN 1
        ELSE 0
    END AS is_unmapped_merchant

FROM Finflow_Project_catalog.silver.transactions t

LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON t.customer_id = c.customer_id

LEFT JOIN Finflow_Project_catalog.silver.accounts a
    ON t.account_id = a.account_id

LEFT JOIN Finflow_Project_catalog.silver.merchants m
    ON t.merchant_id = m.merchant_id;

-- COMMAND ----------

-- 1. Row count and transaction grain
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT transaction_id) AS unique_transactions
FROM Finflow_Project_catalog.gold.transaction_analytics;

-- COMMAND ----------

-- 2. Transaction status distribution
SELECT
    transaction_status,
    COUNT(*) AS transaction_count,
    SUM(amount) AS total_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY transaction_status
ORDER BY transaction_count DESC;

-- COMMAND ----------

-- 3. Unmapped merchants
SELECT
    is_unmapped_merchant,
    COUNT(*) AS transaction_count
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY is_unmapped_merchant;

-- COMMAND ----------

-- 4. Inspect the final Gold data
SELECT *
FROM Finflow_Project_catalog.gold.transaction_analytics
LIMIT 10;

-- COMMAND ----------

-- gold.aml_risk and gold.account_analytics
--
-- gold.aml_risk: grain = 1 row per AML alert
--   (alerts connected to transactions and customers)
-- gold.account_analytics: grain = 1 row per account
--   (account-level transaction behavior)

-- COMMAND ----------

-- Create gold.aml_risk
CREATE OR REPLACE TABLE Finflow_Project_catalog.gold.aml_risk
USING DELTA
AS
SELECT
    al.alert_id,
    al.alert_timestamp,
    al.alert_type,
    al.severity,
    al.case_status,
    al.investigator,

    -- Customer
    al.customer_id,
    CONCAT(c.first_name, ' ', c.last_name) AS customer_name,
    c.customer_segment,
    c.risk_rating AS customer_risk_rating,
    c.kyc_status,
    c.city,
    c.state,

    -- Transaction
    al.transaction_id,
    t.transaction_timestamp,
    t.amount AS transaction_amount,
    t.currency,
    t.transaction_type,
    t.channel,
    t.status AS transaction_status,

    -- Account
    t.account_id,
    a.account_type,
    a.status AS account_status,

    -- Merchant
    t.merchant_id,
    m.merchant_name,
    m.merchant_category,
    m.risk_rating AS merchant_risk_rating,

    -- Business indicators
    CASE
        WHEN al.severity IN ('HIGH', 'CRITICAL') THEN 1
        ELSE 0
    END AS is_high_priority,

    CASE
        WHEN c.risk_rating IN ('HIGH', 'CRITICAL')
             OR m.risk_rating IN ('HIGH', 'CRITICAL')
        THEN 1
        ELSE 0
    END AS involves_high_risk_party

FROM Finflow_Project_catalog.silver.aml_alerts al

LEFT JOIN Finflow_Project_catalog.silver.transactions t
    ON al.transaction_id = t.transaction_id

LEFT JOIN Finflow_Project_catalog.silver.customers c
    ON al.customer_id = c.customer_id

LEFT JOIN Finflow_Project_catalog.silver.accounts a
    ON t.account_id = a.account_id

LEFT JOIN Finflow_Project_catalog.silver.merchants m
    ON t.merchant_id = m.merchant_id;

-- COMMAND ----------

-- Create gold.account_analytics
CREATE OR REPLACE TABLE Finflow_Project_catalog.gold.account_analytics
USING DELTA
AS
WITH transaction_metrics AS (
    SELECT
        account_id,

        COUNT(DISTINCT transaction_id) AS total_transactions,

        COUNT(DISTINCT CASE
            WHEN status = 'SUCCESS'
            THEN transaction_id
        END) AS successful_transactions,

        COUNT(DISTINCT CASE
            WHEN status = 'FAILED'
            THEN transaction_id
        END) AS failed_transactions,

        COUNT(DISTINCT CASE
            WHEN status = 'REVERSED'
            THEN transaction_id
        END) AS reversed_transactions,

        COUNT(DISTINCT CASE
            WHEN status = 'PENDING'
            THEN transaction_id
        END) AS pending_transactions,

        SUM(CASE
            WHEN status = 'SUCCESS'
            THEN amount
            ELSE 0
        END) AS successful_transaction_amount,

        AVG(CASE
            WHEN status = 'SUCCESS'
            THEN amount
        END) AS average_successful_transaction_amount,

        MAX(transaction_timestamp) AS last_transaction_timestamp

    FROM Finflow_Project_catalog.silver.transactions
    GROUP BY account_id
)

SELECT
    a.account_id,
    a.customer_id,
    a.account_type,
    a.branch_id,
    a.currency,
    a.opening_date,
    a.status AS account_status,
    a.credit_limit,

    COALESCE(tm.total_transactions, 0) AS total_transactions,
    COALESCE(tm.successful_transactions, 0) AS successful_transactions,
    COALESCE(tm.failed_transactions, 0) AS failed_transactions,
    COALESCE(tm.reversed_transactions, 0) AS reversed_transactions,
    COALESCE(tm.pending_transactions, 0) AS pending_transactions,
    COALESCE(tm.successful_transaction_amount, 0) AS successful_transaction_amount,
    tm.average_successful_transaction_amount,
    tm.last_transaction_timestamp

FROM Finflow_Project_catalog.silver.accounts a

LEFT JOIN transaction_metrics tm
    ON a.account_id = tm.account_id;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT alert_id) AS unique_alerts
FROM Finflow_Project_catalog.gold.aml_risk;

-- COMMAND ----------

SELECT
    severity,
    case_status,
    COUNT(*) AS alert_count
FROM Finflow_Project_catalog.gold.aml_risk
GROUP BY severity, case_status
ORDER BY severity, case_status;

-- COMMAND ----------

SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT account_id) AS unique_accounts
FROM Finflow_Project_catalog.gold.account_analytics;

-- COMMAND ----------

SELECT
    account_status,
    COUNT(*) AS account_count,
    SUM(successful_transaction_amount) AS transaction_value
FROM Finflow_Project_catalog.gold.account_analytics
GROUP BY account_status;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.gold.aml_risk
LIMIT 10;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.gold.account_analytics
LIMIT 10;

-- COMMAND ----------

-- Note: some aml_risk rows have case_status = NULL (98 alerts: CRITICAL 4, HIGH 16, MEDIUM 36, LOW 42).
-- These are preserved as-is, not guessed. UNASSIGNED investigators are also present.

-- COMMAND ----------

-- Gold Batch 3: Branch Performance
CREATE OR REPLACE TABLE Finflow_Project_catalog.gold.branch_performance
USING DELTA
AS
WITH account_metrics AS (
    SELECT
        branch_id,

        COUNT(DISTINCT account_id) AS total_accounts,

        COUNT(DISTINCT CASE
            WHEN status = 'ACTIVE'
            THEN account_id
        END) AS active_accounts,

        COUNT(DISTINCT CASE
            WHEN status = 'CLOSED'
            THEN account_id
        END) AS closed_accounts

    FROM Finflow_Project_catalog.silver.accounts
    GROUP BY branch_id
),

transaction_metrics AS (
    SELECT
        a.branch_id,

        COUNT(DISTINCT t.transaction_id) AS total_transactions,

        COUNT(DISTINCT CASE
            WHEN t.status = 'SUCCESS'
            THEN t.transaction_id
        END) AS successful_transactions,

        SUM(CASE
            WHEN t.status = 'SUCCESS'
            THEN t.amount
            ELSE 0
        END) AS successful_transaction_amount,

        AVG(CASE
            WHEN t.status = 'SUCCESS'
            THEN t.amount
        END) AS average_successful_transaction_amount

    FROM Finflow_Project_catalog.silver.transactions t

    INNER JOIN Finflow_Project_catalog.silver.accounts a
        ON t.account_id = a.account_id

    GROUP BY a.branch_id
)

SELECT
    b.branch_id,
    b.branch_name,
    b.city,
    b.state,
    b.branch_type,

    COALESCE(am.total_accounts, 0) AS total_accounts,
    COALESCE(am.active_accounts, 0) AS active_accounts,
    COALESCE(am.closed_accounts, 0) AS closed_accounts,

    COALESCE(tm.total_transactions, 0) AS total_transactions,
    COALESCE(tm.successful_transactions, 0) AS successful_transactions,
    COALESCE(tm.successful_transaction_amount, 0) AS successful_transaction_amount,
    tm.average_successful_transaction_amount

FROM Finflow_Project_catalog.silver.branches b

LEFT JOIN account_metrics am
    ON b.branch_id = am.branch_id

LEFT JOIN transaction_metrics tm
    ON b.branch_id = tm.branch_id;

-- COMMAND ----------

-- Branch grain
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT branch_id) AS unique_branches
FROM Finflow_Project_catalog.gold.branch_performance;

-- COMMAND ----------

-- Branch performance
SELECT
    branch_id,
    branch_name,
    city,
    state,
    total_accounts,
    active_accounts,
    total_transactions,
    successful_transactions,
    successful_transaction_amount
FROM Finflow_Project_catalog.gold.branch_performance
ORDER BY successful_transaction_amount DESC
LIMIT 10;

-- COMMAND ----------

-- Check for accidental multiplication
SELECT
    COUNT(*) AS total_rows,
    COUNT(DISTINCT branch_id) AS unique_branches
FROM Finflow_Project_catalog.gold.branch_performance
WHERE branch_id IS NOT NULL;

-- COMMAND ----------

-- Inspect the table
SELECT *
FROM Finflow_Project_catalog.gold.branch_performance
LIMIT 10;

-- COMMAND ----------

-- SOURCE FILES
--      ↓
-- LEVEL 0
--      ↓
-- BRONZE
--   ├── customers
--   ├── accounts
--   ├── transactions
--   ├── merchants
--   ├── branches
--   ├── aml_alerts
--   └── data_quality_profile
--      ↓
-- SILVER
--   ├── cleaned & standardized
--   ├── deduplicated
--   ├── validated
--   └── relationship checks
--      ↓
-- GOLD
--   ├── customer_360          50K customers
--   ├── transaction_analytics 1M transactions
--   ├── aml_risk              20K alerts
--   ├── account_analytics     75K accounts
--   └── branch_performance    500 branches

-- COMMAND ----------

-- Grain + uniqueness audit
SELECT 'customer_360' AS table_name,
       COUNT(*) AS total_rows,
       COUNT(DISTINCT customer_id) AS unique_keys
FROM Finflow_Project_catalog.gold.customer_360

UNION ALL

SELECT 'transaction_analytics',
       COUNT(*),
       COUNT(DISTINCT transaction_id)
FROM Finflow_Project_catalog.gold.transaction_analytics

UNION ALL

SELECT 'aml_risk',
       COUNT(*),
       COUNT(DISTINCT alert_id)
FROM Finflow_Project_catalog.gold.aml_risk

UNION ALL

SELECT 'account_analytics',
       COUNT(*),
       COUNT(DISTINCT account_id)
FROM Finflow_Project_catalog.gold.account_analytics

UNION ALL

SELECT 'branch_performance',
       COUNT(*),
       COUNT(DISTINCT branch_id)
FROM Finflow_Project_catalog.gold.branch_performance;

-- COMMAND ----------

-- Important NULL audit
-- (columns 3-5 hold the null counts of the key fields listed for each table)

-- CUSTOMER 360
SELECT
    'customer_360' AS table_name,
    COUNT(*) AS total_rows,
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) AS null_customer_id,
    SUM(CASE WHEN customer_segment IS NULL THEN 1 ELSE 0 END) AS null_segment,
    SUM(CASE WHEN risk_rating IS NULL THEN 1 ELSE 0 END) AS null_risk_rating
FROM Finflow_Project_catalog.gold.customer_360

UNION ALL

-- TRANSACTION ANALYTICS
SELECT
    'transaction_analytics',
    COUNT(*),
    SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN account_id IS NULL THEN 1 ELSE 0 END)
FROM Finflow_Project_catalog.gold.transaction_analytics

UNION ALL

-- AML RISK
SELECT
    'aml_risk',
    COUNT(*),
    SUM(CASE WHEN alert_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END)
FROM Finflow_Project_catalog.gold.aml_risk

UNION ALL

-- ACCOUNT ANALYTICS
SELECT
    'account_analytics',
    COUNT(*),
    SUM(CASE WHEN account_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN branch_id IS NULL THEN 1 ELSE 0 END)
FROM Finflow_Project_catalog.gold.account_analytics

UNION ALL

-- BRANCH PERFORMANCE
SELECT
    'branch_performance',
    COUNT(*),
    SUM(CASE WHEN branch_id IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN city IS NULL THEN 1 ELSE 0 END),
    SUM(CASE WHEN state IS NULL THEN 1 ELSE 0 END)
FROM Finflow_Project_catalog.gold.branch_performance;

-- COMMAND ----------

-- Business metric sanity check
-- (NULL amounts and negative amounts are kept as-is: NULL is not 0)
SELECT
    COUNT(*) AS total_transactions,

    SUM(CASE
        WHEN transaction_status = 'SUCCESS'
        THEN 1 ELSE 0
    END) AS successful_transactions,

    SUM(CASE
        WHEN transaction_status = 'FAILED'
        THEN 1 ELSE 0
    END) AS failed_transactions,

    SUM(CASE
        WHEN transaction_status = 'PENDING'
        THEN 1 ELSE 0
    END) AS pending_transactions,

    SUM(CASE
        WHEN transaction_status = 'REVERSED'
        THEN 1 ELSE 0
    END) AS reversed_transactions,

    SUM(CASE
        WHEN amount IS NULL
        THEN 1 ELSE 0
    END) AS null_amounts,

    SUM(CASE
        WHEN amount < 0
        THEN 1 ELSE 0
    END) AS negative_amounts

FROM Finflow_Project_catalog.gold.transaction_analytics;

-- COMMAND ----------

-- Relationship audit
SELECT
    'transactions_without_customer' AS check_name,
    COUNT(*) AS issue_count
FROM Finflow_Project_catalog.gold.transaction_analytics
WHERE customer_id IS NULL

UNION ALL

SELECT
    'transactions_without_account',
    COUNT(*)
FROM Finflow_Project_catalog.gold.transaction_analytics
WHERE account_id IS NULL

UNION ALL

SELECT
    'transactions_with_unmapped_merchant',
    COUNT(*)
FROM Finflow_Project_catalog.gold.transaction_analytics
WHERE is_unmapped_merchant = 1

UNION ALL

SELECT
    'aml_alerts_without_transaction',
    COUNT(*)
FROM Finflow_Project_catalog.gold.aml_risk
WHERE transaction_id IS NULL

UNION ALL

SELECT
    'aml_alerts_without_customer',
    COUNT(*)
FROM Finflow_Project_catalog.gold.aml_risk
WHERE customer_id IS NULL;

-- COMMAND ----------

-- Gold table health summary
SELECT
    'Customers' AS metric,
    COUNT(*) AS value
FROM Finflow_Project_catalog.gold.customer_360

UNION ALL

SELECT
    'Transactions',
    COUNT(*)
FROM Finflow_Project_catalog.gold.transaction_analytics

UNION ALL

SELECT
    'AML Alerts',
    COUNT(*)
FROM Finflow_Project_catalog.gold.aml_risk

UNION ALL

SELECT
    'Accounts',
    COUNT(*)
FROM Finflow_Project_catalog.gold.account_analytics

UNION ALL

SELECT
    'Branches',
    COUNT(*)
FROM Finflow_Project_catalog.gold.branch_performance;

-- COMMAND ----------

-- Gold audit summary
--
-- | Gold table            | Grain         | Key uniqueness |
-- | --------------------- | ------------- | -------------- |
-- | customer_360          | 1 customer    | 50K / 50K      |
-- | transaction_analytics | 1 transaction | 1M / 1M        |
-- | aml_risk              | 1 alert       | 20K / 20K      |
-- | account_analytics     | 1 account     | 75K / 75K      |
-- | branch_performance    | 1 branch      | 500 / 500      |
--
-- Known data-quality conditions to monitor (preserved, not dropped or guessed):
--   * ~2.5K transactions with unmapped merchant_id (kept via LEFT JOIN, flagged by is_unmapped_merchant)
--   * ~2.5K NULL transaction amounts (NULL is not 0)
--   * 245 negative transaction amounts (may be reversals/refunds/adjustments)
--   * account_analytics has no customer_segment column; the audit's "298 segment NULLs" should
--     be checked with the DESCRIBE below

-- COMMAND ----------

DESCRIBE Finflow_Project_catalog.gold.account_analytics;
