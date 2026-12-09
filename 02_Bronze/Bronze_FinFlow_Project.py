-- FinFlow Project: Bronze Layer (Layers 0, 1 and 2)
-- Cleaned from the uploaded Databricks notebook export.
-- Execute in Databricks SQL with the source CSV files present in the Volume path.

BRONZE LAYER
-- Bronze layer 0 and Layer 1 and layer 2

LAYER 0

CREATE CATALOG IF NOT EXISTS Finflow_Project_catalog;
USE CATALOG Finflow_Project_catalog;

CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE VOLUME IF NOT EXISTS bronze.raw_files;

SELECT *
FROM read_files(
  '/Volumes/Finflow_Project_catalog/bronze/raw_files/customers_source.csv',
  format => 'csv',
  header => true
)
LIMIT 10;

SELECT *
FROM read_files(
  '/Volumes/Finflow_Project_catalog/bronze/raw_files/customers_source.csv',
  format => 'csv',
  header => true
)
LIMIT 0;

SELECT COUNT(*) AS customer_count
FROM read_files(
  '/Volumes/Finflow_Project_catalog/bronze/raw_files/customers_source.csv',
  format => 'csv',
  header => true
);

SELECT *
FROM read_files(
  '/Volumes/Finflow_Project_catalog/bronze/raw_files/customers_source.csv',
  format => 'csv',
  header => true
)
WHERE kyc_status IS NULL
LIMIT 20;

LAYER 1 -

USE CATALOG Finflow_Project_catalog;
USE SCHEMA bronze;

SELECT current_catalog(), current_schema();

CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.customers
USING DELTA
AS
SELECT
    *,
    current_timestamp() AS ingestion_timestamp
FROM read_files(
    '/Volumes/Finflow_Project_catalog/bronze/raw_files/customers_source.csv',
    format => 'csv',
    header => true
);

SELECT *
FROM Finflow_Project_catalog.bronze.customers
LIMIT 10;

SELECT COUNT(*) AS total_rows
FROM Finflow_Project_catalog.bronze.customers;

DESCRIBE TABLE Finflow_Project_catalog.bronze.customers;

DESCRIBE DETAIL Finflow_Project_catalog.bronze.customers;

CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.accounts
USING DELTA
AS
SELECT
    *,
    current_timestamp() AS ingestion_timestamp
FROM read_files(
    '/Volumes/Finflow_Project_catalog/bronze/raw_files/accounts_source.csv',
    format => 'csv',
    header => true
);

SELECT COUNT(*) AS total_rows
FROM Finflow_Project_catalog.bronze.accounts;

CREATE OR REPLACE TABLE Finflow_Project_catalog.bronze.merchants
