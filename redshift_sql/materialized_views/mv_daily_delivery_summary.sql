-- ============================================================
-- Materialized Table: Daily Delivery Summary
-- Optimized for Tableau with DISTKEY and SORTKEY
-- Refresh after each Gold ETL run
-- ============================================================

CREATE TABLE IF NOT EXISTS logistics_gold.daily_delivery_summary (
    report_date             DATE         NOT NULL,
    warehouse_id            BIGINT       NOT NULL,
    warehouse_name          VARCHAR(200),
    city                    VARCHAR(100),
    state                   VARCHAR(50),
    country                 VARCHAR(10),
    total_orders            BIGINT,
    total_shipments         BIGINT,
    shipments_delivered     BIGINT,
    on_time_delivery_rate   DECIMAL(5,2),
    avg_delivery_days       DECIMAL(6,2),
    total_shipping_cost     DECIMAL(14,2),
    total_order_value       DECIMAL(14,2)
)
DISTSTYLE KEY
DISTKEY (warehouse_id)
SORTKEY (report_date, warehouse_id);

-- Initial load from Spectrum
INSERT INTO logistics_gold.daily_delivery_summary
SELECT
    report_date,
    warehouse_id,
    warehouse_name,
    city,
    state,
    country,
    total_orders,
    total_shipments,
    shipments_delivered,
    on_time_delivery_rate,
    avg_delivery_days,
    total_shipping_cost,
    total_order_value
FROM gold_spectrum.delivery_performance
WHERE report_date >= DATEADD(month, -6, CURRENT_DATE);
