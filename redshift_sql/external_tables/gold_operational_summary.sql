-- ============================================================
-- External Table: Operational Summary (Gold Layer)
-- ============================================================

CREATE EXTERNAL TABLE IF NOT EXISTS gold_spectrum.operational_summary (
    report_date                 DATE,
    total_orders                BIGINT,
    total_order_value           DECIMAL(14,2),
    total_shipments_created     BIGINT,
    total_shipments_delivered   BIGINT,
    overall_on_time_rate        DECIMAL(5,2),
    avg_delivery_time_days      DECIMAL(6,2),
    total_shipping_cost         DECIMAL(14,2),
    cost_per_delivery           DECIMAL(10,2),
    active_vehicles             INT,
    vehicles_in_maintenance     INT,
    total_distance_covered_km   DECIMAL(12,2),
    total_fuel_consumed         DECIMAL(10,2),
    avg_fuel_efficiency         DECIMAL(6,2),
    warehouses_with_stockouts   INT,
    total_stockout_products     INT,
    total_inventory_value       DECIMAL(16,2),
    _processed_timestamp        TIMESTAMP
)
PARTITIONED BY (year VARCHAR(4), month VARCHAR(2))
STORED AS PARQUET
LOCATION 's3://logistics-datalake-ACCOUNT_ID-REGION/gold/operational_summary/';
