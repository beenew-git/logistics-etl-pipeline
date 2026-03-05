-- ============================================================
-- External Table: Fleet Utilization (Gold Layer)
-- ============================================================

CREATE EXTERNAL TABLE IF NOT EXISTS gold_spectrum.fleet_utilization (
    report_date                     DATE,
    vehicle_id                      BIGINT,
    vehicle_type                    VARCHAR(30),
    license_plate                   VARCHAR(20),
    driver_id                       BIGINT,
    driver_name                     VARCHAR(200),
    total_routes_completed          INT,
    total_distance_km               DECIMAL(10,2),
    total_fuel_consumed             DECIMAL(8,2),
    fuel_efficiency_km_per_l        DECIMAL(6,2),
    total_stops                     INT,
    avg_stops_per_route             DECIMAL(4,1),
    planned_vs_actual_departure_min DECIMAL(8,1),
    planned_vs_actual_arrival_min   DECIMAL(8,1),
    on_time_departure_pct           DECIMAL(5,2),
    on_time_arrival_pct             DECIMAL(5,2),
    vehicle_status                  VARCHAR(20),
    maintenance_due_flag            BOOLEAN,
    next_maintenance                DATE,
    _processed_timestamp            TIMESTAMP
)
PARTITIONED BY (year VARCHAR(4), month VARCHAR(2))
STORED AS PARQUET
LOCATION 's3://logistics-datalake-ACCOUNT_ID-REGION/gold/fleet_utilization/';
