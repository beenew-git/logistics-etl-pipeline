-- ============================================================
-- Stored Procedure: Data Quality Report
-- Generates a summary of data quality across Gold tables
-- ============================================================

CREATE OR REPLACE PROCEDURE logistics_gold.run_data_quality_report()
AS $$
DECLARE
    delivery_count BIGINT;
    inventory_count BIGINT;
    fleet_count BIGINT;
    summary_count BIGINT;
    null_warehouse_count BIGINT;
    zero_orders_count BIGINT;
    stockout_count BIGINT;
BEGIN
    -- Row counts
    SELECT COUNT(*) INTO delivery_count
    FROM gold_spectrum.delivery_performance;

    SELECT COUNT(*) INTO inventory_count
    FROM gold_spectrum.inventory_analytics;

    SELECT COUNT(*) INTO fleet_count
    FROM gold_spectrum.fleet_utilization;

    SELECT COUNT(*) INTO summary_count
    FROM gold_spectrum.operational_summary;

    RAISE INFO 'Gold Table Row Counts:';
    RAISE INFO '  delivery_performance: %', delivery_count;
    RAISE INFO '  inventory_analytics: %', inventory_count;
    RAISE INFO '  fleet_utilization: %', fleet_count;
    RAISE INFO '  operational_summary: %', summary_count;

    -- Data quality checks
    SELECT COUNT(*) INTO null_warehouse_count
    FROM gold_spectrum.delivery_performance
    WHERE warehouse_name IS NULL;

    SELECT COUNT(*) INTO zero_orders_count
    FROM gold_spectrum.delivery_performance
    WHERE total_orders = 0;

    SELECT COUNT(*) INTO stockout_count
    FROM gold_spectrum.inventory_analytics
    WHERE stockout_flag = true;

    RAISE INFO 'Data Quality Checks:';
    RAISE INFO '  Delivery records with NULL warehouse: %', null_warehouse_count;
    RAISE INFO '  Delivery records with 0 orders: %', zero_orders_count;
    RAISE INFO '  Inventory products in stockout: %', stockout_count;

    -- Check for data freshness
    RAISE INFO 'Data Freshness:';

    -- Latest delivery date
    RAISE INFO '  Check latest dates in each Gold table via direct query';
END;
$$ LANGUAGE plpgsql;
