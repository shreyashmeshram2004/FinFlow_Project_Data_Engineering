-- Databricks notebook source
-- Engineering Layer

-- COMMAND ----------

-- ============================================================
-- TOPIC 1: INCREMENTAL PROCESSING
-- Process only newly arrived data instead of reprocessing everything.
-- The production Bronze table is left unchanged; the pattern is demonstrated
-- with a separate controlled table (a simulated new batch).
-- ============================================================

SELECT
    ingestion_timestamp,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions
GROUP BY ingestion_timestamp
ORDER BY ingestion_timestamp;

-- COMMAND ----------

SELECT
    source_system,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions
GROUP BY source_system
ORDER BY record_count DESC;

-- COMMAND ----------

-- Step 1: Create a new incoming batch
-- (engineering demonstration only; sampled IDs are not genuinely new transactions)
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.transactions_incremental_demo
USING DELTA
AS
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
    current_timestamp() AS ingestion_timestamp,
    'BATCH_002' AS batch_id
FROM Finflow_Project_catalog.bronze.transactions
LIMIT 1000;

-- COMMAND ----------

SELECT
    batch_id,
    ingestion_timestamp,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo
GROUP BY batch_id, ingestion_timestamp;

-- COMMAND ----------

-- Step 1: Identify the latest batch
SELECT
    batch_id,
    ingestion_timestamp,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo
GROUP BY batch_id, ingestion_timestamp
ORDER BY ingestion_timestamp DESC;

-- COMMAND ----------

-- Step 2: Create a processing control table
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.processed_batches
USING DELTA
AS
SELECT
    'BATCH_001' AS batch_id,
    current_timestamp() AS processed_at;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.processed_batches;

-- COMMAND ----------

-- Step 3: Detect unprocessed batches
SELECT
    d.batch_id,
    d.ingestion_timestamp,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo d
LEFT JOIN Finflow_Project_catalog.bronze.processed_batches p
    ON d.batch_id = p.batch_id
WHERE p.batch_id IS NULL
GROUP BY
    d.batch_id,
    d.ingestion_timestamp
ORDER BY
    d.ingestion_timestamp;

-- COMMAND ----------

-- Step 4: Process only the new batch
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.new_transactions_to_process
USING DELTA
AS
SELECT d.*
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo d
LEFT JOIN Finflow_Project_catalog.bronze.processed_batches p
    ON d.batch_id = p.batch_id
WHERE p.batch_id IS NULL;

-- COMMAND ----------

SELECT
    batch_id,
    COUNT(*) AS records_to_process
FROM Finflow_Project_catalog.bronze.new_transactions_to_process
GROUP BY batch_id;

-- COMMAND ----------

-- Mark BATCH_002 as processed
INSERT INTO Finflow_Project_catalog.bronze.processed_batches
SELECT
    'BATCH_002' AS batch_id,
    current_timestamp() AS processed_at;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.processed_batches
ORDER BY processed_at;

-- COMMAND ----------

-- Idempotency test: run the same detection query from Step 3 again
SELECT
    d.batch_id,
    d.ingestion_timestamp,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo d
LEFT JOIN Finflow_Project_catalog.bronze.processed_batches p
    ON d.batch_id = p.batch_id
WHERE p.batch_id IS NULL
GROUP BY
    d.batch_id,
    d.ingestion_timestamp
ORDER BY
    d.ingestion_timestamp;

-- COMMAND ----------

SELECT
    d.batch_id,
    d.ingestion_timestamp,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo d
LEFT JOIN Finflow_Project_catalog.bronze.processed_batches p
    ON d.batch_id = p.batch_id
WHERE p.batch_id IS NULL
GROUP BY
    d.batch_id,
    d.ingestion_timestamp
ORDER BY
    d.ingestion_timestamp;

-- COMMAND ----------

CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.new_transactions_to_process
USING DELTA
AS
SELECT d.*
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo d
LEFT JOIN Finflow_Project_catalog.bronze.processed_batches p
    ON d.batch_id = p.batch_id
WHERE p.batch_id IS NULL;

-- COMMAND ----------

SELECT
    batch_id,
    COUNT(*) AS records_to_process
FROM Finflow_Project_catalog.bronze.new_transactions_to_process
GROUP BY batch_id;

-- COMMAND ----------

INSERT INTO Finflow_Project_catalog.bronze.processed_batches
SELECT
    'BATCH_002' AS batch_id,
    current_timestamp() AS processed_at;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.processed_batches
ORDER BY processed_at;

-- COMMAND ----------

-- Remove duplicate batch rows from the control table
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.processed_batches
USING DELTA
AS
SELECT
    batch_id,
    MAX(processed_at) AS processed_at
FROM Finflow_Project_catalog.bronze.processed_batches
GROUP BY batch_id;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.processed_batches
ORDER BY processed_at;

-- COMMAND ----------

-- Final idempotency check: no unprocessed batches should remain
SELECT
    d.batch_id,
    COUNT(*) AS records_to_process
FROM Finflow_Project_catalog.bronze.transactions_incremental_demo d
LEFT JOIN Finflow_Project_catalog.bronze.processed_batches p
    ON d.batch_id = p.batch_id
WHERE p.batch_id IS NULL
GROUP BY d.batch_id;

-- COMMAND ----------

-- Incremental lifecycle:
-- New batch arrives -> detect unprocessed batch -> process only that batch
-- -> record processing state -> next run -> already processed -> SKIP
--
-- Incremental Processing: which data should I process?
-- MERGE: how should I insert/update that data in the target?

-- COMMAND ----------

-- ============================================================
-- TOPIC 2: MERGE / UPSERT
-- ============================================================

-- Step 1: Create a small target table
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.merge_customer_demo
USING DELTA
AS
SELECT
    customer_id,
    first_name,
    last_name,
    city,
    state,
    kyc_status,
    risk_rating
FROM Finflow_Project_catalog.silver.customers
LIMIT 5;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.merge_customer_demo;

-- COMMAND ----------

-- Step 2: Create incoming data
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.merge_customer_incoming
USING DELTA
AS

SELECT
    'C0000001' AS customer_id,
    'Pooja' AS first_name,
    'Mehta' AS last_name,
    'MUMBAI' AS city,
    'MAHARASHTRA' AS state,
    'VERIFIED' AS kyc_status,
    'HIGH' AS risk_rating

UNION ALL

SELECT
    'C0000006',
    'Rahul',
    'Sharma',
    'PUNE',
    'MAHARASHTRA',
    'VERIFIED',
    'MEDIUM';

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.merge_customer_incoming;

-- COMMAND ----------

-- Step 3: Perform the MERGE
MERGE INTO Finflow_Project_catalog.bronze.merge_customer_demo AS target
USING Finflow_Project_catalog.bronze.merge_customer_incoming AS source
ON target.customer_id = source.customer_id

WHEN MATCHED THEN
    UPDATE SET
        target.first_name = source.first_name,
        target.last_name = source.last_name,
        target.city = source.city,
        target.state = source.state,
        target.kyc_status = source.kyc_status,
        target.risk_rating = source.risk_rating

WHEN NOT MATCHED THEN
    INSERT (
        customer_id,
        first_name,
        last_name,
        city,
        state,
        kyc_status,
        risk_rating
    )
    VALUES (
        source.customer_id,
        source.first_name,
        source.last_name,
        source.city,
        source.state,
        source.kyc_status,
        source.risk_rating
    );

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.merge_customer_demo
ORDER BY customer_id;

-- COMMAND ----------

-- Step 4: Production test: run the same MERGE again (idempotent, no duplicates)
MERGE INTO Finflow_Project_catalog.bronze.merge_customer_demo AS target
USING Finflow_Project_catalog.bronze.merge_customer_incoming AS source
ON target.customer_id = source.customer_id

WHEN MATCHED THEN
    UPDATE SET
        target.first_name = source.first_name,
        target.last_name = source.last_name,
        target.city = source.city,
        target.state = source.state,
        target.kyc_status = source.kyc_status,
        target.risk_rating = source.risk_rating

WHEN NOT MATCHED THEN
    INSERT (
        customer_id,
        first_name,
        last_name,
        city,
        state,
        kyc_status,
        risk_rating
    )
    VALUES (
        source.customer_id,
        source.first_name,
        source.last_name,
        source.city,
        source.state,
        source.kyc_status,
        source.risk_rating
    );

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.merge_customer_demo
GROUP BY customer_id
ORDER BY customer_id;

-- COMMAND ----------

-- Step 5: What if the source has duplicate keys?
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.merge_duplicate_source
USING DELTA
AS

SELECT
    'C0000007' AS customer_id,
    'Rahul' AS first_name,
    'Sharma' AS last_name,
    'PUNE' AS city,
    'MAHARASHTRA' AS state,
    'VERIFIED' AS kyc_status,
    'LOW' AS risk_rating,
    TIMESTAMP('2026-09-18 18:00:00') AS update_timestamp

UNION ALL

SELECT
    'C0000007',
    'Rahul',
    'Sharma',
    'MUMBAI',
    'MAHARASHTRA',
    'VERIFIED',
    'HIGH',
    TIMESTAMP('2026-09-18 18:10:00');

-- COMMAND ----------

SELECT
    customer_id,
    COUNT(*) AS record_count
FROM Finflow_Project_catalog.bronze.merge_duplicate_source
GROUP BY customer_id
HAVING COUNT(*) > 1;

-- COMMAND ----------

-- Step 6: Keep only the latest record per customer
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.merge_duplicate_source_clean
USING DELTA
AS
SELECT
    customer_id,
    first_name,
    last_name,
    city,
    state,
    kyc_status,
    risk_rating,
    update_timestamp
FROM (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY customer_id
            ORDER BY update_timestamp DESC
        ) AS rn
    FROM Finflow_Project_catalog.bronze.merge_duplicate_source
)
WHERE rn = 1;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.merge_duplicate_source_clean;

-- COMMAND ----------

-- Step 8: MERGE the deduplicated source
MERGE INTO Finflow_Project_catalog.bronze.merge_customer_demo AS target
USING Finflow_Project_catalog.bronze.merge_duplicate_source_clean AS source
ON target.customer_id = source.customer_id

WHEN MATCHED THEN
    UPDATE SET
        target.first_name = source.first_name,
        target.last_name = source.last_name,
        target.city = source.city,
        target.state = source.state,
        target.kyc_status = source.kyc_status,
        target.risk_rating = source.risk_rating

WHEN NOT MATCHED THEN
    INSERT (
        customer_id,
        first_name,
        last_name,
        city,
        state,
        kyc_status,
        risk_rating
    )
    VALUES (
        source.customer_id,
        source.first_name,
        source.last_name,
        source.city,
        source.state,
        source.kyc_status,
        source.risk_rating
    );

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.merge_customer_demo
WHERE customer_id = 'C0000007';

-- COMMAND ----------

-- ============================================================
-- TOPIC 3: DATA QUALITY GATES
-- Rules for silver.transactions:
--   Critical (pipeline must fail): transaction_id NULL = 0, customer_id NULL = 0,
--     account_id NULL = 0, invalid status = 0, duplicate transaction_id = 0
--   Warning: NULL amount > 0 (flagged, does not fail the pipeline)
-- ============================================================

-- Step 1: Quality gate metrics
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.transaction_quality_gate
USING DELTA
AS
SELECT
    current_timestamp() AS check_timestamp,

    COUNT(*) AS total_records,

    SUM(CASE
        WHEN transaction_id IS NULL THEN 1
        ELSE 0
    END) AS null_transaction_id,

    SUM(CASE
        WHEN customer_id IS NULL THEN 1
        ELSE 0
    END) AS null_customer_id,

    SUM(CASE
        WHEN account_id IS NULL THEN 1
        ELSE 0
    END) AS null_account_id,

    SUM(CASE
        WHEN status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')
             OR status IS NULL
        THEN 1
        ELSE 0
    END) AS invalid_status,

    SUM(CASE
        WHEN amount IS NULL THEN 1
        ELSE 0
    END) AS null_amount,

    COUNT(*) -
    COUNT(DISTINCT transaction_id) AS duplicate_transaction_ids

FROM Finflow_Project_catalog.silver.transactions;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.transaction_quality_gate;

-- COMMAND ----------

-- Step 3: Define PASS / FAIL
SELECT
    check_timestamp,
    total_records,
    null_transaction_id,
    null_customer_id,
    null_account_id,
    invalid_status,
    null_amount,
    duplicate_transaction_ids,

    CASE
        WHEN null_transaction_id = 0
         AND null_customer_id = 0
         AND null_account_id = 0
         AND invalid_status = 0
         AND duplicate_transaction_ids = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS gate_status,

    CASE
        WHEN null_amount = 0
        THEN 'PASS'
        ELSE 'WARNING'
    END AS amount_quality_status

FROM Finflow_Project_catalog.bronze.transaction_quality_gate;

-- COMMAND ----------

-- Step 4: Create a failing test case
-- Step 4A: Recreate the test table
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.transaction_quality_test
USING DELTA
AS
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
    source_system
FROM Finflow_Project_catalog.silver.transactions
LIMIT 1000;

-- COMMAND ----------

-- Add a deliberately bad record
INSERT INTO Finflow_Project_catalog.bronze.transaction_quality_test
VALUES (
    NULL,
    NULL,
    'C0000001',
    'A0000001',
    NULL,
    'CARD_PURCHASE',
    'MOBILE',
    500.00,
    'INR',
    'INVALID_STATUS',
    'TEST_SYSTEM'
);

-- COMMAND ----------

SELECT COUNT(*) AS total_records
FROM Finflow_Project_catalog.bronze.transaction_quality_test;

-- COMMAND ----------

-- Step 4B: Run the quality gate on the test table
SELECT
    COUNT(*) AS total_records,

    SUM(
        CASE
            WHEN transaction_id IS NULL THEN 1
            ELSE 0
        END
    ) AS null_transaction_id,

    SUM(
        CASE
            WHEN customer_id IS NULL THEN 1
            ELSE 0
        END
    ) AS null_customer_id,

    SUM(
        CASE
            WHEN account_id IS NULL THEN 1
            ELSE 0
        END
    ) AS null_account_id,

    SUM(
        CASE
            WHEN status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')
                 OR status IS NULL
            THEN 1
            ELSE 0
        END
    ) AS invalid_status,

    SUM(
        CASE
            WHEN amount IS NULL THEN 1
            ELSE 0
        END
    ) AS null_amount

FROM Finflow_Project_catalog.bronze.transaction_quality_test;

-- COMMAND ----------

-- Step 4C: Convert the checks into PASS/FAIL
SELECT
    CASE
        WHEN SUM(CASE WHEN transaction_id IS NULL THEN 1 ELSE 0 END) = 0
         AND SUM(CASE WHEN customer_id IS NULL THEN 1 ELSE 0 END) = 0
         AND SUM(CASE WHEN account_id IS NULL THEN 1 ELSE 0 END) = 0
         AND SUM(
                CASE
                    WHEN status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')
                         OR status IS NULL
                    THEN 1
                    ELSE 0
                END
             ) = 0
        THEN 'PASS'
        ELSE 'FAIL'
    END AS gate_status
FROM Finflow_Project_catalog.bronze.transaction_quality_test;

-- COMMAND ----------

-- Step 5: Separate valid and invalid records
-- 5A. Create a quarantine table (bad data is isolated with a rejection reason and timestamp)
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.transaction_quarantine
USING DELTA
AS
SELECT
    *,
    CASE
        WHEN transaction_id IS NULL THEN 'NULL_TRANSACTION_ID'
        WHEN customer_id IS NULL THEN 'NULL_CUSTOMER_ID'
        WHEN account_id IS NULL THEN 'NULL_ACCOUNT_ID'
        WHEN status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')
             OR status IS NULL
            THEN 'INVALID_STATUS'
        ELSE 'UNKNOWN'
    END AS rejection_reason,
    current_timestamp() AS quarantined_at
FROM Finflow_Project_catalog.bronze.transaction_quality_test
WHERE transaction_id IS NULL
   OR customer_id IS NULL
   OR account_id IS NULL
   OR status NOT IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED')
   OR status IS NULL;

-- COMMAND ----------

SELECT *
FROM Finflow_Project_catalog.bronze.transaction_quarantine;

-- COMMAND ----------

-- Step 5B: Create the valid dataset
CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.transaction_quality_passed
USING DELTA
AS
SELECT *
FROM Finflow_Project_catalog.bronze.transaction_quality_test
WHERE transaction_id IS NOT NULL
  AND customer_id IS NOT NULL
  AND account_id IS NOT NULL
  AND status IN ('SUCCESS', 'FAILED', 'PENDING', 'REVERSED');

-- COMMAND ----------

SELECT COUNT(*) AS passed_records
FROM Finflow_Project_catalog.bronze.transaction_quality_passed;
