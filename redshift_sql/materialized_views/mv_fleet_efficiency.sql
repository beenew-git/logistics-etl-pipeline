-- ============================================================
-- Materialized Table: Fleet Efficiency
-- ============================================================

CREATE TABLE IF NOT EXISTS logistics_gold.fleet_efficiency (
    report_date                     DATE         NOT NULL,
    vehicle_id                      BIGINT       NOT NULL,
    vehicle_type                    VARCHAR(30),
    license_plate                   VARCHAR(20),
    driver_id                       BIGINT,
    driver_name                     VARCHAR(200),
    total_routes_completed          INT,
    total_distance_km               DECIMAL(10,2),
    fuel_efficiency_km_per_l        DECIMAL(6,2),
    on_time_departure_pct           DECIMAL(5,2),
    on_time_arrival_pct             DECIMAL(5,2),
    maintenance_due_flag            BOOLEAN
)
DISTSTYLE KEY
DISTKEY (vehicle_id)
SORTKEY (report_date, vehicle_id);

-- Initial load
INSERT INTO logistics_gold.fleet_efficiency
SELECT
    report_date,
    vehicle_id,
    vehicle_type,
    license_plate,
    driver_id,
    driver_name,
    total_routes_completed,
    total_distance_km,
    fuel_efficiency_km_per_l,
    on_time_departure_pct,
    on_time_arrival_pct,
    maintenance_due_flag
FROM gold_spectrum.fleet_utilization
WHERE report_date >= DATEADD(month, -3, CURRENT_DATE);
