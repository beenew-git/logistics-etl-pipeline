-- ============================================================
-- External Table: Inventory Analytics (Gold Layer)
-- ============================================================

CREATE EXTERNAL TABLE IF NOT EXISTS gold_spectrum.inventory_analytics (
    snapshot_date               DATE,
    warehouse_id                BIGINT,
    warehouse_name              VARCHAR(200),
    warehouse_type              VARCHAR(50),
    product_id                  BIGINT,
    quantity_on_hand            INT,
    quantity_reserved           INT,
    quantity_available          INT,
    reorder_point               INT,
    is_below_reorder            BOOLEAN,
    stockout_flag               BOOLEAN,
    days_of_supply              DECIMAL(6,1),
    inbound_qty_today           INT,
    outbound_qty_today          INT,
    net_movement                INT,
    inventory_value             DECIMAL(14,2),
    _processed_timestamp        TIMESTAMP
)
PARTITIONED BY (year VARCHAR(4), month VARCHAR(2))
STORED AS PARQUET
LOCATION 's3://logistics-datalake-ACCOUNT_ID-REGION/gold/inventory_analytics/';
