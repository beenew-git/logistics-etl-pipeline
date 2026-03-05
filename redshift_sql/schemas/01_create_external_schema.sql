-- ============================================================
-- Create External Schema for Redshift Spectrum
-- Links to Glue Data Catalog gold database
-- ============================================================

CREATE EXTERNAL SCHEMA IF NOT EXISTS gold_spectrum
FROM DATA CATALOG
DATABASE 'logistics_gold_db'
IAM_ROLE 'arn:aws:iam::ACCOUNT_ID:role/logistics-redshift-spectrum-role-ENVIRONMENT'
CREATE EXTERNAL DATABASE IF NOT EXISTS;
