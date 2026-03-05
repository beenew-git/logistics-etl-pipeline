"""
Silver-to-Gold ETL: Fleet Utilization
Joins vehicles + routes + drivers for daily fleet performance KPIs.
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, count, sum as _sum, avg, when, lit, abs as _abs,
    year, month, lpad, current_timestamp, date_format,
    unix_timestamp, date_add, current_date
)
from pyspark.sql.types import DecimalType, DateType, IntegerType

from utils import (
    init_glue_job, write_parquet_partitioned,
    publish_cloudwatch_metrics
)
from config import ON_TIME_THRESHOLD_MINUTES, MAINTENANCE_WARNING_DAYS

logger = logging.getLogger("logistics-etl")

args, spark, glueContext, job = init_glue_job([
    "silver_path", "gold_path", "datalake_bucket"
])

try:
    silver_path = args["silver_path"]
    gold_path = args["gold_path"]

    # ============================================================
    # Read Silver Tables
    # ============================================================

    vehicles_df = spark.read.parquet(f"{silver_path}/vehicles/")
    routes_df = spark.read.parquet(f"{silver_path}/routes/")
    drivers_df = spark.read.parquet(f"{silver_path}/drivers/")

    # ============================================================
    # Join Routes with Vehicles and Drivers
    # ============================================================

    routes_enriched = routes_df.alias("r").join(
        vehicles_df.alias("v"),
        col("r.vehicle_id") == col("v.vehicle_id"),
        "left"
    ).join(
        drivers_df.alias("d"),
        col("r.driver_id") == col("d.driver_id"),
        "left"
    ).select(
        col("r.route_id"),
        col("r.vehicle_id"),
        col("r.driver_id"),
        col("r.planned_departure"),
        col("r.actual_departure"),
        col("r.planned_arrival"),
        col("r.actual_arrival"),
        col("r.distance_km"),
        col("r.fuel_consumed"),
        col("r.route_status"),
        col("r.num_stops"),
        col("v.vehicle_type"),
        col("v.license_plate"),
        col("v.current_status").alias("vehicle_status"),
        col("v.next_maintenance"),
        col("d.driver_name"),
    )

    # ============================================================
    # Calculate Route-Level Metrics
    # ============================================================

    routes_with_metrics = routes_enriched \
        .withColumn(
            "report_date",
            date_format(col("planned_departure"), "yyyy-MM-dd").cast(DateType())
        ) \
        .withColumn(
            "departure_delay_min",
            when(
                col("actual_departure").isNotNull() & col("planned_departure").isNotNull(),
                (
                    (unix_timestamp("actual_departure") - unix_timestamp("planned_departure")) / 60
                ).cast(DecimalType(8, 1))
            )
        ) \
        .withColumn(
            "arrival_delay_min",
            when(
                col("actual_arrival").isNotNull() & col("planned_arrival").isNotNull(),
                (
                    (unix_timestamp("actual_arrival") - unix_timestamp("planned_arrival")) / 60
                ).cast(DecimalType(8, 1))
            )
        ) \
        .withColumn(
            "is_on_time_departure",
            when(
                _abs(col("departure_delay_min")) <= ON_TIME_THRESHOLD_MINUTES,
                lit(1)
            ).otherwise(lit(0))
        ) \
        .withColumn(
            "is_on_time_arrival",
            when(
                _abs(col("arrival_delay_min")) <= ON_TIME_THRESHOLD_MINUTES,
                lit(1)
            ).otherwise(lit(0))
        ) \
        .withColumn(
            "is_completed",
            when(col("route_status") == "COMPLETED", lit(1)).otherwise(lit(0))
        )

    # ============================================================
    # Aggregate by report_date, vehicle, driver
    # ============================================================

    gold_fleet = routes_with_metrics.groupBy(
        "report_date",
        "vehicle_id",
        "vehicle_type",
        "license_plate",
        "driver_id",
        "driver_name",
        "vehicle_status",
        "next_maintenance"
    ).agg(
        _sum("is_completed").cast(IntegerType())
            .alias("total_routes_completed"),
        _sum("distance_km").cast(DecimalType(10, 2))
            .alias("total_distance_km"),
        _sum("fuel_consumed").cast(DecimalType(8, 2))
            .alias("total_fuel_consumed"),
        _sum("num_stops").cast(IntegerType())
            .alias("total_stops"),
        avg("num_stops").cast(DecimalType(4, 1))
            .alias("avg_stops_per_route"),
        avg("departure_delay_min").cast(DecimalType(8, 1))
            .alias("planned_vs_actual_departure_min"),
        avg("arrival_delay_min").cast(DecimalType(8, 1))
            .alias("planned_vs_actual_arrival_min"),
        (
            _sum("is_on_time_departure") /
            count(when(col("actual_departure").isNotNull(), True)) * 100
        ).cast(DecimalType(5, 2)).alias("on_time_departure_pct"),
        (
            _sum("is_on_time_arrival") /
            count(when(col("actual_arrival").isNotNull(), True)) * 100
        ).cast(DecimalType(5, 2)).alias("on_time_arrival_pct"),
    )

    # ============================================================
    # Compute Derived Metrics
    # ============================================================

    gold_fleet = gold_fleet \
        .withColumn(
            "fuel_efficiency_km_per_l",
            when(
                col("total_fuel_consumed") > 0,
                (col("total_distance_km") / col("total_fuel_consumed"))
                    .cast(DecimalType(6, 2))
            ).otherwise(lit(None))
        ) \
        .withColumn(
            "maintenance_due_flag",
            when(
                col("next_maintenance").isNotNull() &
                (col("next_maintenance") <= date_add(col("report_date"), MAINTENANCE_WARNING_DAYS)),
                lit(True)
            ).otherwise(lit(False))
        ) \
        .withColumn("_processed_timestamp", current_timestamp())

    # Add partition columns
    gold_fleet = gold_fleet \
        .withColumn("year", year(col("report_date")).cast("string")) \
        .withColumn("month", lpad(month(col("report_date")).cast("string"), 2, "0"))

    # ============================================================
    # Write Gold Output
    # ============================================================

    write_parquet_partitioned(
        gold_fleet,
        f"{gold_path}/fleet_utilization/",
        ["year", "month"]
    )

    output_count = gold_fleet.count()

    publish_cloudwatch_metrics(args["JOB_NAME"], {
        "RecordsProcessed": output_count,
        "RecordsOutput": output_count,
    })

    logger.info(json.dumps({
        "event": "JOB_COMPLETE",
        "job_name": args["JOB_NAME"],
        "output_records": output_count
    }))

    job.commit()

except Exception as e:
    logger.error(json.dumps({
        "event": "JOB_FAILURE",
        "job_name": args["JOB_NAME"],
        "error": str(e),
        "traceback": traceback.format_exc()
    }))
    raise
