"""
Bronze-to-Silver ETL: Inventory, Warehouses & Inventory Movements
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, to_timestamp, to_date, trim, upper, year, month, dayofmonth,
    lpad, current_timestamp, when, lit
)
from pyspark.sql.types import LongType, IntegerType, DecimalType, BooleanType

from utils import (
    init_glue_job, generate_batch_id, write_parquet_partitioned,
    publish_cloudwatch_metrics, write_dq_report
)
from data_quality import (
    check_not_null, check_enum_values, check_value_range,
    deduplicate, add_dq_flags, standardize_string, parse_boolean
)
from config import VALID_MOVEMENT_TYPES, VALID_WAREHOUSE_TYPES

logger = logging.getLogger("logistics-etl")

args, spark, glueContext, job = init_glue_job([
    "source_database", "source_table_inventory", "source_table_warehouses",
    "source_table_inventory_movements",
    "target_path_inventory", "target_path_warehouses",
    "target_path_inventory_movements", "rejected_path", "datalake_bucket"
])

batch_id = generate_batch_id()

try:
    # ============================================================
    # INVENTORY: Bronze -> Silver
    # ============================================================

    logger.info("Starting Inventory Bronze-to-Silver transformation")

    inv_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_inventory"]
    )
    inv_df = inv_dyf.toDF()
    inv_input_count = inv_df.count()

    # Schema enforcement
    inv_typed = inv_df.select(
        col("inventory_id").cast(LongType()).alias("inventory_id"),
        col("product_id").cast(LongType()).alias("product_id"),
        col("warehouse_id").cast(LongType()).alias("warehouse_id"),
        col("quantity_on_hand").cast(IntegerType()).alias("quantity_on_hand"),
        col("quantity_reserved").cast(IntegerType()).alias("quantity_reserved"),
        col("quantity_available").cast(IntegerType()).alias("quantity_available"),
        col("reorder_point").cast(IntegerType()).alias("reorder_point"),
        col("reorder_quantity").cast(IntegerType()).alias("reorder_quantity"),
        col("unit_cost").cast(DecimalType(10, 2)).alias("unit_cost"),
        to_date(col("last_counted_date"), "yyyy-MM-dd").alias("last_counted_date"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    # Recompute quantity_available if missing
    inv_typed = inv_typed.withColumn(
        "quantity_available",
        when(col("quantity_available").isNull(),
             col("quantity_on_hand") - col("quantity_reserved"))
        .otherwise(col("quantity_available"))
    )

    # Data quality checks
    inv_valid, inv_null_rej = check_not_null(
        inv_typed, ["inventory_id", "product_id", "warehouse_id"]
    )
    inv_valid, inv_qty_rej = check_value_range(inv_valid, "quantity_on_hand", min_val=0)
    inv_valid, inv_cost_rej = check_value_range(inv_valid, "unit_cost", min_val=0)

    all_inv_rejected = inv_null_rej
    for r in [inv_qty_rej, inv_cost_rej]:
        if r.count() > 0:
            all_inv_rejected = all_inv_rejected.unionByName(r, allowMissingColumns=True)

    all_inv_rejected = add_dq_flags(all_inv_rejected, [
        (col("inventory_id").isNull(), "NULL_INVENTORY_ID"),
        (col("quantity_on_hand") < 0, "NEGATIVE_QTY"),
        (col("unit_cost") < 0, "NEGATIVE_COST"),
    ])

    # Deduplicate by composite key
    inv_deduped = deduplicate(
        inv_valid,
        ["inventory_id", "product_id", "warehouse_id"],
        "_ingestion_timestamp"
    )

    # Partition by ingestion date
    inv_final = inv_deduped \
        .withColumn("year", year(col("_ingestion_timestamp")).cast("string")) \
        .withColumn("month", lpad(month(col("_ingestion_timestamp")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("_ingestion_timestamp")).cast("string"), 2, "0"))

    write_parquet_partitioned(inv_final, args["target_path_inventory"], ["year", "month", "day"])

    inv_rejected_count = all_inv_rejected.count()
    if inv_rejected_count > 0:
        write_parquet_partitioned(all_inv_rejected, args["rejected_path"] + "inventory/", [], mode="append")

    inv_output_count = inv_deduped.count()
    publish_cloudwatch_metrics(args["JOB_NAME"], {
        "InventoryProcessed": inv_input_count,
        "InventoryOutput": inv_output_count,
        "InventoryRejected": inv_rejected_count,
    })
    write_dq_report(f"s3://{args['datalake_bucket']}", "inventory", {
        "input_records": inv_input_count,
        "valid_records": inv_output_count,
        "rejected_records": inv_rejected_count,
    })

    # ============================================================
    # WAREHOUSES: Bronze -> Silver
    # ============================================================

    logger.info("Starting Warehouses Bronze-to-Silver transformation")

    wh_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_warehouses"]
    )
    wh_df = wh_dyf.toDF()
    wh_input_count = wh_df.count()

    wh_typed = wh_df.select(
        col("warehouse_id").cast(LongType()).alias("warehouse_id"),
        trim(col("warehouse_name")).alias("warehouse_name"),
        trim(col("address")).alias("address"),
        trim(col("city")).alias("city"),
        upper(trim(col("state"))).alias("state"),
        upper(trim(col("country"))).alias("country"),
        trim(col("postal_code")).alias("postal_code"),
        col("capacity_sqft").cast(IntegerType()).alias("capacity_sqft"),
        upper(trim(col("warehouse_type"))).alias("warehouse_type"),
        trim(col("manager_name")).alias("manager_name"),
        trim(col("phone")).alias("phone"),
        col("is_active"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    wh_typed = parse_boolean(wh_typed, "is_active")

    wh_valid, wh_null_rej = check_not_null(wh_typed, ["warehouse_id", "warehouse_name"])
    wh_valid, wh_type_rej = check_enum_values(wh_valid, "warehouse_type", VALID_WAREHOUSE_TYPES)
    wh_valid, wh_cap_rej = check_value_range(wh_valid, "capacity_sqft", min_val=0)

    all_wh_rejected = wh_null_rej
    for r in [wh_type_rej, wh_cap_rej]:
        if r.count() > 0:
            all_wh_rejected = all_wh_rejected.unionByName(r, allowMissingColumns=True)

    wh_deduped = deduplicate(wh_valid, ["warehouse_id"], "_ingestion_timestamp")

    wh_final = wh_deduped \
        .withColumn("year", year(col("_ingestion_timestamp")).cast("string")) \
        .withColumn("month", lpad(month(col("_ingestion_timestamp")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("_ingestion_timestamp")).cast("string"), 2, "0"))

    write_parquet_partitioned(wh_final, args["target_path_warehouses"], ["year", "month", "day"])

    wh_rejected_count = all_wh_rejected.count()
    if wh_rejected_count > 0:
        write_parquet_partitioned(all_wh_rejected, args["rejected_path"] + "warehouses/", [], mode="append")

    wh_output_count = wh_deduped.count()

    # ============================================================
    # INVENTORY MOVEMENTS: Bronze -> Silver
    # ============================================================

    logger.info("Starting Inventory Movements Bronze-to-Silver transformation")

    im_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_inventory_movements"]
    )
    im_df = im_dyf.toDF()
    im_input_count = im_df.count()

    im_typed = im_df.select(
        col("movement_id").cast(LongType()).alias("movement_id"),
        col("product_id").cast(LongType()).alias("product_id"),
        col("warehouse_id").cast(LongType()).alias("warehouse_id"),
        upper(trim(col("movement_type"))).alias("movement_type"),
        col("quantity").cast(IntegerType()).alias("quantity"),
        trim(col("reference_id")).alias("reference_id"),
        to_timestamp(col("movement_date"), "yyyy-MM-dd HH:mm:ss").alias("movement_date"),
        trim(col("performed_by")).alias("performed_by"),
        col("notes"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    im_valid, im_null_rej = check_not_null(
        im_typed, ["movement_id", "product_id", "warehouse_id", "movement_date"]
    )
    im_valid, im_type_rej = check_enum_values(im_valid, "movement_type", VALID_MOVEMENT_TYPES)

    all_im_rejected = im_null_rej
    if im_type_rej.count() > 0:
        all_im_rejected = all_im_rejected.unionByName(im_type_rej, allowMissingColumns=True)

    im_deduped = deduplicate(im_valid, ["movement_id"], "_ingestion_timestamp")

    im_final = im_deduped \
        .withColumn("year", year(col("movement_date")).cast("string")) \
        .withColumn("month", lpad(month(col("movement_date")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("movement_date")).cast("string"), 2, "0"))

    write_parquet_partitioned(im_final, args["target_path_inventory_movements"], ["year", "month", "day"])

    im_rejected_count = all_im_rejected.count()
    if im_rejected_count > 0:
        write_parquet_partitioned(all_im_rejected, args["rejected_path"] + "inventory_movements/", [], mode="append")

    im_output_count = im_deduped.count()

    # ============================================================
    # Commit
    # ============================================================
    job.commit()

    logger.info(json.dumps({
        "event": "JOB_COMPLETE",
        "job_name": args["JOB_NAME"],
        "inventory": {"in": inv_input_count, "out": inv_output_count},
        "warehouses": {"in": wh_input_count, "out": wh_output_count},
        "movements": {"in": im_input_count, "out": im_output_count},
    }))

except Exception as e:
    logger.error(json.dumps({
        "event": "JOB_FAILURE",
        "job_name": args["JOB_NAME"],
        "error": str(e),
        "traceback": traceback.format_exc()
    }))
    raise
