-- ============================================================
-- Stored Procedure: Refresh all materialized Gold tables
-- Run after each ETL pipeline completion
-- ============================================================

CREATE OR REPLACE PROCEDURE logistics_gold.refresh_all_gold_tables()
AS $$
BEGIN
    -- Refresh Delivery Summary (last 6 months)
    TRUNCATE TABLE logistics_gold.daily_delivery_summary;
    INSERT INTO logistics_gold.daily_delivery_summary
    SELECT
        report_date, warehouse_id, warehouse_name, city, state, country,
        total_orders, total_shipments, shipments_delivered,
        on_time_delivery_rate, avg_delivery_days,
        total_shipping_cost, total_order_value
    FROM gold_spectrum.delivery_performance
    WHERE report_date >= DATEADD(month, -6, CURRENT_DATE);

    RAISE INFO 'Refreshed daily_delivery_summary';

    -- Refresh Inventory Turnover (last 3 months)
    TRUNCATE TABLE logistics_gold.inventory_turnover;
    INSERT INTO logistics_gold.inventory_turnover
    SELECT
        snapshot_date, warehouse_id, warehouse_name, warehouse_type,
        product_id, quantity_on_hand, quantity_available,
        is_below_reorder, stockout_flag, days_of_supply,
        inventory_value, inbound_qty_today, outbound_qty_today
    FROM gold_spectrum.inventory_analytics
    WHERE snapshot_date >= DATEADD(month, -3, CURRENT_DATE);

    RAISE INFO 'Refreshed inventory_turnover';

    -- Refresh Fleet Efficiency (last 3 months)
    TRUNCATE TABLE logistics_gold.fleet_efficiency;
    INSERT INTO logistics_gold.fleet_efficiency
    SELECT
        report_date, vehicle_id, vehicle_type, license_plate,
        driver_id, driver_name, total_routes_completed,
        total_distance_km, fuel_efficiency_km_per_l,
        on_time_departure_pct, on_time_arrival_pct,
        maintenance_due_flag
    FROM gold_spectrum.fleet_utilization
    WHERE report_date >= DATEADD(month, -3, CURRENT_DATE);

    RAISE INFO 'Refreshed fleet_efficiency';

    -- Analyze tables for query optimizer
    ANALYZE logistics_gold.daily_delivery_summary;
    ANALYZE logistics_gold.inventory_turnover;
    ANALYZE logistics_gold.fleet_efficiency;

    RAISE INFO 'All Gold tables refreshed successfully';
END;
$$ LANGUAGE plpgsql;
