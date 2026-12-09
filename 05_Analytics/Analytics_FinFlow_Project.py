-- Databricks notebook source
-- Analytics Layer

-- COMMAND ----------

DESCRIBE Finflow_Project_catalog.gold.account_analytics;

-- COMMAND ----------

DESCRIBE Finflow_Project_catalog.bronze.transactions;

-- COMMAND ----------

SELECT
    ingestion_timestamp,
    COUNT(*) AS row_count
FROM Finflow_Project_catalog.bronze.transactions
GROUP BY ingestion_timestamp
ORDER BY ingestion_timestamp;

-- COMMAND ----------

-- 01_Customer_Transaction_Analytics
-- =========================================================
-- 1. CUSTOMER SEGMENT ANALYSIS
-- =========================================================

SELECT
    customer_segment,
    COUNT(*) AS customer_count,
    SUM(total_accounts) AS total_accounts,
    SUM(total_transactions) AS total_transactions,
    SUM(total_transaction_amount) AS total_transaction_amount,
    AVG(average_transaction_amount) AS avg_transaction_amount
FROM Finflow_Project_catalog.gold.customer_360
GROUP BY customer_segment
ORDER BY total_transaction_amount DESC;

-- COMMAND ----------

-- =========================================================
-- 2. CUSTOMER RISK ANALYSIS
-- =========================================================

SELECT
    risk_rating,
    COUNT(*) AS customer_count,
    SUM(total_transactions) AS total_transactions,
    SUM(total_transaction_amount) AS total_transaction_amount,
    AVG(average_transaction_amount) AS avg_transaction_amount
FROM Finflow_Project_catalog.gold.customer_360
GROUP BY risk_rating
ORDER BY total_transaction_amount DESC;

-- COMMAND ----------

-- =========================================================
-- 3. TRANSACTION STATUS ANALYSIS
-- =========================================================

SELECT
    transaction_status,
    COUNT(*) AS transaction_count,
    SUM(amount) AS total_amount,
    AVG(amount) AS average_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY transaction_status
ORDER BY transaction_count DESC;

-- COMMAND ----------

-- =========================================================
-- 4. TRANSACTION CHANNEL ANALYSIS
-- =========================================================

SELECT
    channel,
    COUNT(*) AS transaction_count,
    SUM(CASE
        WHEN transaction_status = 'SUCCESS' THEN amount
        ELSE 0
    END) AS successful_transaction_amount,
    AVG(CASE
        WHEN transaction_status = 'SUCCESS' THEN amount
    END) AS average_successful_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY channel
ORDER BY transaction_count DESC;

-- COMMAND ----------

-- =========================================================
-- 5. TRANSACTION TYPE ANALYSIS
-- =========================================================

SELECT
    transaction_type,
    COUNT(*) AS transaction_count,
    SUM(CASE
        WHEN transaction_status = 'SUCCESS' THEN amount
        ELSE 0
    END) AS successful_amount,
    AVG(CASE
        WHEN transaction_status = 'SUCCESS' THEN amount
    END) AS average_successful_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY transaction_type
ORDER BY successful_amount DESC;

-- COMMAND ----------

-- Branch + AML + Time Analysis
-- Note: transactions with missing/unparseable timestamps fall into a NULL month bucket.
-- They are a data-quality finding and are not assigned to any month.

-- =========================================================
-- 6. BRANCH PERFORMANCE
-- =========================================================

SELECT
    branch_id,
    branch_name,
    city,
    state,
    total_accounts,
    active_accounts,
    total_transactions,
    successful_transactions,
    successful_transaction_amount,
    average_successful_transaction_amount
FROM Finflow_Project_catalog.gold.branch_performance
ORDER BY successful_transaction_amount DESC
LIMIT 20;

-- COMMAND ----------

-- =========================================================
-- 7. AML ALERT SEVERITY
-- =========================================================

SELECT
    severity,
    COUNT(*) AS alert_count,
    SUM(is_high_priority) AS high_priority_alerts,
    SUM(involves_high_risk_party) AS high_risk_party_alerts
FROM Finflow_Project_catalog.gold.aml_risk
GROUP BY severity
ORDER BY
    CASE severity
        WHEN 'CRITICAL' THEN 1
        WHEN 'HIGH' THEN 2
        WHEN 'MEDIUM' THEN 3
        WHEN 'LOW' THEN 4
        ELSE 5
    END;

-- COMMAND ----------

-- =========================================================
-- 8. AML CASE STATUS
-- =========================================================

SELECT
    case_status,
    COUNT(*) AS alert_count
FROM Finflow_Project_catalog.gold.aml_risk
GROUP BY case_status
ORDER BY alert_count DESC;

-- COMMAND ----------

-- =========================================================
-- 9. HIGH-RISK CUSTOMERS WITH AML ALERTS
-- =========================================================

SELECT
    customer_id,
    customer_name,
    customer_risk_rating,
    COUNT(*) AS alert_count,
    SUM(transaction_amount) AS flagged_transaction_amount
FROM Finflow_Project_catalog.gold.aml_risk
WHERE customer_risk_rating IN ('HIGH', 'CRITICAL')
GROUP BY
    customer_id,
    customer_name,
    customer_risk_rating
ORDER BY alert_count DESC
LIMIT 20;

-- COMMAND ----------

-- =========================================================
-- 10. MONTHLY TRANSACTION TREND
-- =========================================================

SELECT
    DATE_TRUNC('month', transaction_timestamp) AS transaction_month,
    COUNT(*) AS transaction_count,
    SUM(CASE
        WHEN transaction_status = 'SUCCESS' THEN amount
        ELSE 0
    END) AS successful_transaction_amount,
    AVG(CASE
        WHEN transaction_status = 'SUCCESS' THEN amount
    END) AS average_successful_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY DATE_TRUNC('month', transaction_timestamp)
ORDER BY transaction_month;

-- COMMAND ----------

-- Business & Risk Analytics
-- 11. TRANSACTION SUCCESS RATE
SELECT
    COUNT(*) AS total_transactions,
    SUM(CASE WHEN transaction_status = 'SUCCESS' THEN 1 ELSE 0 END) AS successful_transactions,
    ROUND(
        100.0 * SUM(CASE WHEN transaction_status = 'SUCCESS' THEN 1 ELSE 0 END)
        / COUNT(*),
        2
    ) AS success_rate_pct
FROM Finflow_Project_catalog.gold.transaction_analytics;

-- COMMAND ----------

-- 12. TOP CUSTOMERS BY TRANSACTION VALUE
SELECT
    customer_id,
    CONCAT_WS(' ', first_name, last_name) AS customer_name,
    customer_segment,
    risk_rating AS customer_risk_rating,
    total_transactions,
    total_transaction_amount,
    average_transaction_amount
FROM Finflow_Project_catalog.gold.customer_360
ORDER BY total_transaction_amount DESC
LIMIT 20;

-- COMMAND ----------

-- 13. MERCHANT CATEGORY ANALYSIS

SELECT
    merchant_category,
    COUNT(*) AS transaction_count,
    SUM(
        CASE
            WHEN transaction_status = 'SUCCESS' THEN amount
            ELSE 0
        END
    ) AS successful_transaction_amount,
    AVG(
        CASE
            WHEN transaction_status = 'SUCCESS' THEN amount
        END
    ) AS average_successful_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
WHERE merchant_category IS NOT NULL
GROUP BY merchant_category
ORDER BY successful_transaction_amount DESC;

-- COMMAND ----------

-- 14. FINANCIAL RISK ANALYSIS
-- NULL amounts are not treated as 0, and negative amounts are not deleted
-- (they may be refunds, reversals or adjustments depending on business rules).

SELECT
    transaction_status,
    COUNT(*) AS transaction_count,
    SUM(CASE WHEN amount < 0 THEN 1 ELSE 0 END)
        AS negative_amount_transactions,
    SUM(CASE WHEN amount IS NULL THEN 1 ELSE 0 END)
        AS null_amount_transactions,
    SUM(CASE WHEN is_unmapped_merchant = 1 THEN 1 ELSE 0 END)
        AS unmapped_merchant_transactions
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY transaction_status
ORDER BY transaction_count DESC;

-- COMMAND ----------

-- 15. UNMAPPED MERCHANT IMPACT
-- Transactions are kept via LEFT JOIN to merchants and flagged with is_unmapped_merchant.

SELECT
    is_unmapped_merchant,
    COUNT(*) AS transaction_count,
    SUM(amount) AS total_transaction_amount,
    SUM(
        CASE
            WHEN transaction_status = 'SUCCESS' THEN amount
            ELSE 0
        END
    ) AS successful_transaction_amount
FROM Finflow_Project_catalog.gold.transaction_analytics
GROUP BY is_unmapped_merchant
ORDER BY is_unmapped_merchant;

-- COMMAND ----------

-- FinFlow pipeline
-- SOURCE FILES
--      ↓
-- LEVEL 0
--      ↓
-- BRONZE      Raw + ingestion metadata + profiling
--      ↓
-- SILVER      Cleaning + standardization + deduplication
--      ↓
-- GOLD        Business-ready dimensional/analytical datasets
--      ↓
-- ANALYTICS   Business questions + KPIs + risk analysis
--      ↓
-- ENGINEERING Incremental processing + MERGE + Jobs + monitoring
