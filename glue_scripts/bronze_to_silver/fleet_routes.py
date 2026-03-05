"""
Bronze-to-Silver ETL: Vehicles, Routes & Drivers
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, to_timestamp, to_date, trim, upper, lower, year, month,
    dayofmonth, lpad, current_timestamp, when, lit
)
from pyspark.sql.types import LongType, IntegerType, DecimalType

from utils import (
    init_glue_job, generate_batch_id, write_parquet_partitioned,
    publish_cloudwatch_metrics, write_dq_report
)
from data_quality import (
    check_not_null, check_enum_values, check_value_range,
    deduplicate, add_dq_flags, standardize_string,
    standardize_email, validate_email_format
)
from config import (
    VALID_VEHICLE_TYPES, VALID_FUEL_TYPES, VALID_VEHICLE_STATUSES,
    VALID_ROUTE_STATUSES, VALID_EMPLOYMENT_STATUSES
)

logger = logging.getLogger("logistics-etl")

args, spark, glueContext, job = init_glue_job([
    "source_database", "source_table_vehicles", "source_table_routes",
    "source_table_drivers",
    "target_path_vehicles", "target_path_routes", "target_path_drivers",
    "rejected_path", "datalake_bucket"
])

batch_id = generate_batch_id()

try:
    # ============================================================
    # VEHICLES: Bronze -> Silver
    # ============================================================

    logger.info("Starting Vehicles Bronze-to-Silver transformation")

    veh_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_vehicles"]
    )
    veh_df = veh_dyf.toDF()
    veh_input_count = veh_df.count()

    veh_typed = veh_df.select(
        col("vehicle_id").cast(LongType()).alias("vehicle_id"),
        upper(trim(col("vehicle_type"))).alias("vehicle_type"),
        upper(trim(col("license_plate"))).alias("license_plate"),
        trim(col("make")).alias("make"),
        trim(col("model")).alias("model"),
        col("year").cast(IntegerType()).alias("year_manufactured"),
        col("capacity_kg").cast(DecimalType(8, 2)).alias("capacity_kg"),
        upper(trim(col("fuel_type"))).alias("fuel_type"),
        upper(trim(col("current_status"))).alias("current_status"),
        to_date(col("last_maintenance"), "yyyy-MM-dd").alias("last_maintenance"),
        to_date(col("next_maintenance"), "yyyy-MM-dd").alias("next_maintenance"),
        col("assigned_driver_id").cast(LongType()).alias("assigned_driver_id"),
        trim(col("gps_tracker_id")).alias("gps_tracker_id"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    veh_valid, veh_null_rej = check_not_null(veh_typed, ["vehicle_id", "license_plate"])
    veh_valid, veh_type_rej = check_enum_values(veh_valid, "vehicle_type", VALID_VEHICLE_TYPES)
    veh_valid, veh_fuel_rej = check_enum_values(veh_valid, "fuel_type", VALID_FUEL_TYPES)
    veh_valid, veh_status_rej = check_enum_values(veh_valid, "current_status", VALID_VEHICLE_STATUSES)
    veh_valid, veh_year_rej = check_value_range(veh_valid, "year_manufactured", min_val=1990, max_val=2030)
    veh_valid, veh_cap_rej = check_value_range(veh_valid, "capacity_kg", min_val=0)

    all_veh_rejected = veh_null_rej
    for r in [veh_type_rej, veh_fuel_rej, veh_status_rej, veh_year_rej, veh_cap_rej]:
        if r.count() > 0:
            all_veh_rejected = all_veh_rejected.unionByName(r, allowMissingColumns=True)

    veh_deduped = deduplicate(veh_valid, ["vehicle_id"], "_ingestion_timestamp")

    veh_final = veh_deduped \
        .withColumn("year", year(col("_ingestion_timestamp")).cast("string")) \
        .withColumn("month", lpad(month(col("_ingestion_timestamp")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("_ingestion_timestamp")).cast("string"), 2, "0"))

    write_parquet_partitioned(veh_final, args["target_path_vehicles"], ["year", "month", "day"])

    veh_rejected_count = all_veh_rejected.count()
    if veh_rejected_count > 0:
        write_parquet_partitioned(all_veh_rejected, args["rejected_path"] + "vehicles/", [], mode="append")

    veh_output_count = veh_deduped.count()

    # ============================================================
    # ROUTES: Bronze -> Silver
    # ============================================================

    logger.info("Starting Routes Bronze-to-Silver transformation")

    rt_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_routes"]
    )
    rt_df = rt_dyf.toDF()
    rt_input_count = rt_df.count()

    rt_typed = rt_df.select(
        col("route_id").cast(LongType()).alias("route_id"),
        col("vehicle_id").cast(LongType()).alias("vehicle_id"),
        col("driver_id").cast(LongType()).alias("driver_id"),
        trim(col("origin_location")).alias("origin_location"),
        trim(col("destination_location")).alias("destination_location"),
        to_timestamp(col("planned_departure"), "yyyy-MM-dd HH:mm:ss").alias("planned_departure"),
        to_timestamp(col("actual_departure"), "yyyy-MM-dd HH:mm:ss").alias("actual_departure"),
        to_timestamp(col("planned_arrival"), "yyyy-MM-dd HH:mm:ss").alias("planned_arrival"),
        to_timestamp(col("actual_arrival"), "yyyy-MM-dd HH:mm:ss").alias("actual_arrival"),
        col("distance_km").cast(DecimalType(10, 2)).alias("distance_km"),
        col("fuel_consumed").cast(DecimalType(8, 2)).alias("fuel_consumed"),
        upper(trim(col("route_status"))).alias("route_status"),
        col("num_stops").cast(IntegerType()).alias("num_stops"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    rt_valid, rt_null_rej = check_not_null(
        rt_typed, ["route_id", "vehicle_id", "driver_id", "origin_location",
                    "destination_location", "planned_departure"]
    )
    rt_valid, rt_status_rej = check_enum_values(rt_valid, "route_status", VALID_ROUTE_STATUSES)
    rt_valid, rt_dist_rej = check_value_range(rt_valid, "distance_km", min_val=0)
    rt_valid, rt_fuel_rej = check_value_range(rt_valid, "fuel_consumed", min_val=0)

    all_rt_rejected = rt_null_rej
    for r in [rt_status_rej, rt_dist_rej, rt_fuel_rej]:
        if r.count() > 0:
            all_rt_rejected = all_rt_rejected.unionByName(r, allowMissingColumns=True)

    rt_deduped = deduplicate(rt_valid, ["route_id"], "_ingestion_timestamp")

    rt_final = rt_deduped \
        .withColumn("year", year(col("planned_departure")).cast("string")) \
        .withColumn("month", lpad(month(col("planned_departure")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("planned_departure")).cast("string"), 2, "0"))

    write_parquet_partitioned(rt_final, args["target_path_routes"], ["year", "month", "day"])

    rt_rejected_count = all_rt_rejected.count()
    if rt_rejected_count > 0:
        write_parquet_partitioned(all_rt_rejected, args["rejected_path"] + "routes/", [], mode="append")

    rt_output_count = rt_deduped.count()

    # ============================================================
    # DRIVERS: Bronze -> Silver
    # ============================================================

    logger.info("Starting Drivers Bronze-to-Silver transformation")

    drv_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_drivers"]
    )
    drv_df = drv_dyf.toDF()
    drv_input_count = drv_df.count()

    drv_typed = drv_df.select(
        col("driver_id").cast(LongType()).alias("driver_id"),
        trim(col("driver_name")).alias("driver_name"),
        trim(col("license_number")).alias("license_number"),
        to_date(col("license_expiry"), "yyyy-MM-dd").alias("license_expiry"),
        trim(col("phone")).alias("phone"),
        lower(trim(col("email"))).alias("email"),
        to_date(col("hire_date"), "yyyy-MM-dd").alias("hire_date"),
        upper(trim(col("employment_status"))).alias("employment_status"),
        trim(col("certifications")).alias("certifications"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    drv_valid, drv_null_rej = check_not_null(
        drv_typed, ["driver_id", "driver_name", "license_number"]
    )
    drv_valid, drv_status_rej = check_enum_values(
        drv_valid, "employment_status", VALID_EMPLOYMENT_STATUSES
    )

    all_drv_rejected = drv_null_rej
    if drv_status_rej.count() > 0:
        all_drv_rejected = all_drv_rejected.unionByName(drv_status_rej, allowMissingColumns=True)

    drv_deduped = deduplicate(drv_valid, ["driver_id"], "_ingestion_timestamp")

    drv_final = drv_deduped \
        .withColumn("year", year(col("_ingestion_timestamp")).cast("string")) \
        .withColumn("month", lpad(month(col("_ingestion_timestamp")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("_ingestion_timestamp")).cast("string"), 2, "0"))

    write_parquet_partitioned(drv_final, args["target_path_drivers"], ["year", "month", "day"])

    drv_rejected_count = all_drv_rejected.count()
    if drv_rejected_count > 0:
        write_parquet_partitioned(all_drv_rejected, args["rejected_path"] + "drivers/", [], mode="append")

    drv_output_count = drv_deduped.count()

    # ============================================================
    # Commit
    # ============================================================
    job.commit()

    logger.info(json.dumps({
        "event": "JOB_COMPLETE",
        "job_name": args["JOB_NAME"],
        "vehicles": {"in": veh_input_count, "out": veh_output_count},
        "routes": {"in": rt_input_count, "out": rt_output_count},
        "drivers": {"in": drv_input_count, "out": drv_output_count},
    }))

except Exception as e:
    logger.error(json.dumps({
        "event": "JOB_FAILURE",
        "job_name": args["JOB_NAME"],
        "error": str(e),
        "traceback": traceback.format_exc()
    }))
    raise
