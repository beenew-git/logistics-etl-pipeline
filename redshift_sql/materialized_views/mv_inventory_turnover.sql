-- ============================================================
-- Materialized Table: Inventory Turnover
-- ============================================================

CREATE TABLE IF NOT EXISTS logistics_gold.inventory_turnover (
    snapshot_date           DATE         NOT NULL,
    warehouse_id            BIGINT       NOT NULL,
    warehouse_name          VARCHAR(200),
    warehouse_type          VARCHAR(50),
    product_id              BIGINT       NOT NULL,
    quantity_on_hand        INT,
    quantity_available      INT,
    is_below_reorder        BOOLEAN,
    stockout_flag           BOOLEAN,
    days_of_supply          DECIMAL(6,1),
    inventory_value         DECIMAL(14,2),
    inbound_qty_today       INT,
    outbound_qty_today      INT
)
DISTSTYLE KEY
DISTKEY (warehouse_id)
SORTKEY (snapshot_date, product_id);

-- Initial load
INSERT INTO logistics_gold.inventory_turnover
SELECT
    snapshot_date,
    warehouse_id,
    warehouse_name,
    warehouse_type,
    product_id,
    quantity_on_hand,
    quantity_available,
    is_below_reorder,
    stockout_flag,
    days_of_supply,
    inventory_value,
    inbound_qty_today,
    outbound_qty_today
FROM gold_spectrum.inventory_analytics
WHERE snapshot_date >= DATEADD(month, -3, CURRENT_DATE);
