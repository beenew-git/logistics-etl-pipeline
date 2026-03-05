"""
Bronze-to-Silver ETL: Orders & Shipments
Reads raw CSV data from Bronze, applies schema enforcement, data quality checks,
deduplication, and writes cleaned Parquet to Silver layer.
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, to_timestamp, trim, upper, year, month, dayofmonth,
    lpad, current_timestamp, when, lit, datediff
)
from pyspark.sql.types import LongType, DecimalType, BooleanType

from utils import (
    init_glue_job, generate_batch_id, write_parquet_partitioned,
    publish_cloudwatch_metrics, send_sns_alert, write_dq_report
)
from data_quality import (
    check_not_null, check_enum_values, check_value_range,
    deduplicate, add_dq_flags, standardize_string, parse_boolean
)
from config import (
    VALID_ORDER_STATUSES, VALID_CURRENCIES,
    VALID_PAYMENT_METHODS, VALID_DELIVERY_STATUSES
)

logger = logging.getLogger("logistics-etl")

# ============================================================
# Initialize Job
# ============================================================

args, spark, glueContext, job = init_glue_job([
    "source_database", "source_table_orders", "source_table_shipments",
    "target_path_orders", "target_path_shipments", "rejected_path",
    "datalake_bucket"
])

batch_id = generate_batch_id()

try:
    # ============================================================
    # ORDERS: Bronze -> Silver
    # ============================================================

    logger.info("Starting Orders Bronze-to-Silver transformation")

    # Read Bronze orders
    orders_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_orders"]
    )
    orders_df = orders_dyf.toDF()
    orders_input_count = orders_df.count()

    # Schema enforcement: cast to target types
    orders_typed = orders_df.select(
        col("order_id").cast(LongType()).alias("order_id"),
        col("customer_id").cast(LongType()).alias("customer_id"),
        to_timestamp(col("order_date"), "yyyy-MM-dd HH:mm:ss").alias("order_date"),
        upper(trim(col("order_status"))).alias("order_status"),
        col("total_amount").cast(DecimalType(12, 2)).alias("total_amount"),
        upper(trim(col("currency"))).alias("currency"),
        trim(col("shipping_address")).alias("shipping_address"),
        trim(col("billing_address")).alias("billing_address"),
        upper(trim(col("payment_method"))).alias("payment_method"),
        col("notes"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    # Data quality checks
    # 1. Not-null checks on required fields
    orders_valid, orders_null_rejected = check_not_null(
        orders_typed, ["order_id", "customer_id", "order_date"]
    )

    # 2. Enum validation: order_status
    orders_valid, orders_status_rejected = check_enum_values(
        orders_valid, "order_status", VALID_ORDER_STATUSES
    )

    # 3. Enum validation: currency
    orders_valid, orders_currency_rejected = check_enum_values(
        orders_valid, "currency", VALID_CURRENCIES
    )

    # 4. Range validation: total_amount >= 0
    orders_valid, orders_amount_rejected = check_value_range(
        orders_valid, "total_amount", min_val=0
    )

    # Combine rejected records
    all_orders_rejected = orders_null_rejected
    for rejected in [orders_status_rejected, orders_currency_rejected, orders_amount_rejected]:
        if rejected.count() > 0:
            all_orders_rejected = all_orders_rejected.unionByName(
                rejected, allowMissingColumns=True
            )

    # Add DQ flags to rejected records
    all_orders_rejected = add_dq_flags(all_orders_rejected, [
        (col("order_id").isNull(), "NULL_ORDER_ID"),
        (col("customer_id").isNull(), "NULL_CUSTOMER_ID"),
        (col("order_date").isNull(), "INVALID_ORDER_DATE"),
        (~col("order_status").isin(VALID_ORDER_STATUSES), "INVALID_STATUS"),
        (~col("currency").isin(VALID_CURRENCIES), "INVALID_CURRENCY"),
        (col("total_amount") < 0, "NEGATIVE_AMOUNT"),
    ])

    # Deduplication: keep latest record per order_id
    orders_deduped = deduplicate(orders_valid, ["order_id"], "_ingestion_timestamp")

    # Add partition columns derived from order_date
    orders_final = orders_deduped \
        .withColumn("year", year(col("order_date")).cast("string")) \
        .withColumn("month", lpad(month(col("order_date")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("order_date")).cast("string"), 2, "0"))

    # Write Silver orders
    write_parquet_partitioned(
        orders_final,
        args["target_path_orders"],
        ["year", "month", "day"]
    )

    # Write rejected orders
    orders_rejected_count = all_orders_rejected.count()
    if orders_rejected_count > 0:
        write_parquet_partitioned(
            all_orders_rejected,
            args["rejected_path"] + "orders/",
            [],
            mode="append"
        )

    orders_output_count = orders_deduped.count()

    # Publish metrics
    publish_cloudwatch_metrics(args["JOB_NAME"], {
        "RecordsProcessed": orders_input_count,
        "RecordsOutput": orders_output_count,
        "RecordsRejected": orders_rejected_count,
    })

    # Write DQ report
    write_dq_report(f"s3://{args['datalake_bucket']}", "orders", {
        "input_records": orders_input_count,
        "valid_records": orders_output_count,
        "rejected_records": orders_rejected_count,
        "rejection_rate": round(orders_rejected_count / max(orders_input_count, 1), 4),
    })

    logger.info(json.dumps({
        "event": "ORDERS_COMPLETE",
        "input": orders_input_count,
        "output": orders_output_count,
        "rejected": orders_rejected_count
    }))

    # ============================================================
    # SHIPMENTS: Bronze -> Silver
    # ============================================================

    logger.info("Starting Shipments Bronze-to-Silver transformation")

    shipments_dyf = glueContext.create_dynamic_frame.from_catalog(
        database=args["source_database"],
        table_name=args["source_table_shipments"]
    )
    shipments_df = shipments_dyf.toDF()
    shipments_input_count = shipments_df.count()

    # Schema enforcement
    shipments_typed = shipments_df.select(
        col("shipment_id").cast(LongType()).alias("shipment_id"),
        col("order_id").cast(LongType()).alias("order_id"),
        col("carrier_id").cast(LongType()).alias("carrier_id"),
        trim(col("tracking_number")).alias("tracking_number"),
        to_timestamp(col("ship_date"), "yyyy-MM-dd HH:mm:ss").alias("ship_date"),
        to_timestamp(col("estimated_delivery"), "yyyy-MM-dd HH:mm:ss").alias("estimated_delivery"),
        to_timestamp(col("actual_delivery"), "yyyy-MM-dd HH:mm:ss").alias("actual_delivery"),
        upper(trim(col("delivery_status"))).alias("delivery_status"),
        col("origin_warehouse_id").cast(LongType()).alias("origin_warehouse_id"),
        trim(col("destination_address")).alias("destination_address"),
        col("weight_kg").cast(DecimalType(8, 2)).alias("weight_kg"),
        trim(col("dimensions")).alias("dimensions"),
        col("shipping_cost").cast(DecimalType(10, 2)).alias("shipping_cost"),
        col("signature_required"),
        col("_source_file"),
        to_timestamp(col("_ingestion_timestamp")).alias("_ingestion_timestamp"),
        col("_batch_id"),
        current_timestamp().alias("_processed_timestamp")
    )

    # Parse boolean for signature_required
    shipments_typed = parse_boolean(shipments_typed, "signature_required")

    # Data quality checks
    shipments_valid, ship_null_rejected = check_not_null(
        shipments_typed, ["shipment_id", "order_id", "tracking_number"]
    )

    shipments_valid, ship_status_rejected = check_enum_values(
        shipments_valid, "delivery_status", VALID_DELIVERY_STATUSES
    )

    shipments_valid, ship_weight_rejected = check_value_range(
        shipments_valid, "weight_kg", min_val=0
    )

    shipments_valid, ship_cost_rejected = check_value_range(
        shipments_valid, "shipping_cost", min_val=0
    )

    # Combine rejected
    all_ship_rejected = ship_null_rejected
    for rejected in [ship_status_rejected, ship_weight_rejected, ship_cost_rejected]:
        if rejected.count() > 0:
            all_ship_rejected = all_ship_rejected.unionByName(
                rejected, allowMissingColumns=True
            )

    all_ship_rejected = add_dq_flags(all_ship_rejected, [
        (col("shipment_id").isNull(), "NULL_SHIPMENT_ID"),
        (col("order_id").isNull(), "NULL_ORDER_ID"),
        (col("tracking_number").isNull(), "NULL_TRACKING"),
        (~col("delivery_status").isin(VALID_DELIVERY_STATUSES), "INVALID_STATUS"),
        (col("weight_kg") < 0, "NEGATIVE_WEIGHT"),
        (col("shipping_cost") < 0, "NEGATIVE_COST"),
    ])

    # Deduplication
    shipments_deduped = deduplicate(shipments_valid, ["shipment_id"], "_ingestion_timestamp")

    # Partition columns derived from ship_date
    shipments_final = shipments_deduped \
        .withColumn("year", year(col("ship_date")).cast("string")) \
        .withColumn("month", lpad(month(col("ship_date")).cast("string"), 2, "0")) \
        .withColumn("day", lpad(dayofmonth(col("ship_date")).cast("string"), 2, "0"))

    # Write Silver shipments
    write_parquet_partitioned(
        shipments_final,
        args["target_path_shipments"],
        ["year", "month", "day"]
    )

    # Write rejected shipments
    ship_rejected_count = all_ship_rejected.count()
    if ship_rejected_count > 0:
        write_parquet_partitioned(
            all_ship_rejected,
            args["rejected_path"] + "shipments/",
            [],
            mode="append"
        )

    shipments_output_count = shipments_deduped.count()

    publish_cloudwatch_metrics(args["JOB_NAME"], {
        "ShipmentsProcessed": shipments_input_count,
        "ShipmentsOutput": shipments_output_count,
        "ShipmentsRejected": ship_rejected_count,
    })

    write_dq_report(f"s3://{args['datalake_bucket']}", "shipments", {
        "input_records": shipments_input_count,
        "valid_records": shipments_output_count,
        "rejected_records": ship_rejected_count,
        "rejection_rate": round(ship_rejected_count / max(shipments_input_count, 1), 4),
    })

    logger.info(json.dumps({
        "event": "SHIPMENTS_COMPLETE",
        "input": shipments_input_count,
        "output": shipments_output_count,
        "rejected": ship_rejected_count
    }))

    # ============================================================
    # Commit Job
    # ============================================================
    job.commit()

    logger.info(json.dumps({
        "event": "JOB_COMPLETE",
        "job_name": args["JOB_NAME"],
        "batch_id": batch_id
    }))

except Exception as e:
    error_msg = traceback.format_exc()
    logger.error(json.dumps({
        "event": "JOB_FAILURE",
        "job_name": args["JOB_NAME"],
        "error": str(e),
        "traceback": error_msg
    }))
    raise
