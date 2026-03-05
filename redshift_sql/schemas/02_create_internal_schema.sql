-- ============================================================
-- Create Internal Schemas for Materialized Tables
-- ============================================================

CREATE SCHEMA IF NOT EXISTS logistics_gold;
CREATE SCHEMA IF NOT EXISTS logistics_staging;

-- Grant usage to analytics users
-- GRANT USAGE ON SCHEMA logistics_gold TO GROUP analytics_users;
-- GRANT SELECT ON ALL TABLES IN SCHEMA logistics_gold TO GROUP analytics_users;
-- GRANT USAGE ON SCHEMA gold_spectrum TO GROUP analytics_users;
-- GRANT SELECT ON ALL TABLES IN SCHEMA gold_spectrum TO GROUP analytics_users;
