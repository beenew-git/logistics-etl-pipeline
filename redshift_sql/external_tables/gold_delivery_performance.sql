-- ============================================================
-- External Table: Delivery Performance (Gold Layer)
-- Note: Usually auto-created by Glue Crawler. Use this for manual setup.
-- ============================================================

CREATE EXTERNAL TABLE IF NOT EXISTS gold_spectrum.delivery_performance (
    report_date             DATE,
    warehouse_id            BIGINT,
    warehouse_name          VARCHAR(200),
    city                    VARCHAR(100),
    state                   VARCHAR(50),
    country                 VARCHAR(10),
    total_orders            BIGINT,
    total_shipments         BIGINT,
    shipments_delivered     BIGINT,
    shipments_in_transit    BIGINT,
    shipments_failed        BIGINT,
    avg_delivery_days       DECIMAL(6,2),
    p95_delivery_days       DECIMAL(6,2),
    on_time_delivery_rate   DECIMAL(5,2),
    late_delivery_count     BIGINT,
    total_shipping_cost     DECIMAL(14,2),
    avg_shipping_cost       DECIMAL(10,2),
    total_order_value       DECIMAL(14,2),
    avg_order_value         DECIMAL(10,2),
    _processed_timestamp    TIMESTAMP
)
PARTITIONED BY (year VARCHAR(4), month VARCHAR(2))
STORED AS PARQUET
LOCATION 's3://logistics-datalake-ACCOUNT_ID-REGION/gold/delivery_performance/';

-- After creating, add partitions (or let Glue Crawler handle it):
-- ALTER TABLE gold_spectrum.delivery_performance
-- ADD IF NOT EXISTS PARTITION (year='2026', month='03')
-- LOCATION 's3://logistics-datalake-ACCOUNT_ID-REGION/gold/delivery_performance/year=2026/month=03/';
