"""
Silver-to-Gold ETL: Delivery Performance
Joins orders + shipments + warehouses to produce daily delivery KPIs.
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, count, countDistinct, sum as _sum, avg, when, lit,
    datediff, date_format, year, month, lpad, current_timestamp,
    percentile_approx
)
from pyspark.sql.types import DecimalType, DateType

from utils import (
    init_glue_job, write_parquet_partitioned,
    publish_cloudwatch_metrics
)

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

    orders_df = spark.read.parquet(f"{silver_path}/orders/")
    shipments_df = spark.read.parquet(f"{silver_path}/shipments/")
    warehouses_df = spark.read.parquet(f"{silver_path}/warehouses/")

    # ============================================================
    # Join Shipments with Orders
    # ============================================================

    shipment_orders = shipments_df.alias("s").join(
        orders_df.alias("o"),
        col("s.order_id") == col("o.order_id"),
        "left"
    ).select(
        col("s.shipment_id"),
        col("s.order_id"),
        col("s.carrier_id"),
        col("s.ship_date"),
        col("s.estimated_delivery"),
        col("s.actual_delivery"),
        col("s.delivery_status"),
        col("s.origin_warehouse_id"),
        col("s.weight_kg"),
        col("s.shipping_cost"),
        col("o.total_amount"),
        col("o.order_date")
    )

    # ============================================================
    # Calculate Delivery Metrics
    # ============================================================

    delivery_metrics = shipment_orders.withColumn(
        "delivery_days",
        datediff(col("actual_delivery"), col("ship_date"))
    ).withColumn(
        "is_on_time",
        when(
            col("actual_delivery").isNotNull() &
            col("estimated_delivery").isNotNull() &
            (col("actual_delivery") <= col("estimated_delivery")),
            lit(1)
        ).otherwise(lit(0))
    ).withColumn(
        "is_late",
        when(
            col("actual_delivery").isNotNull() &
            col("estimated_delivery").isNotNull() &
            (col("actual_delivery") > col("estimated_delivery")),
            lit(1)
        ).otherwise(lit(0))
    ).withColumn(
        "report_date",
        date_format(col("ship_date"), "yyyy-MM-dd").cast(DateType())
    )

    # ============================================================
    # Aggregate by report_date and warehouse
    # ============================================================

    gold_delivery = delivery_metrics.groupBy(
        "report_date",
        col("origin_warehouse_id").alias("warehouse_id")
    ).agg(
        countDistinct("order_id").alias("total_orders"),
        count("shipment_id").alias("total_shipments"),
        _sum(when(col("delivery_status") == "DELIVERED", 1).otherwise(0))
            .alias("shipments_delivered"),
        _sum(when(col("delivery_status") == "IN_TRANSIT", 1).otherwise(0))
            .alias("shipments_in_transit"),
        _sum(when(col("delivery_status") == "FAILED", 1).otherwise(0))
            .alias("shipments_failed"),
        avg("delivery_days").cast(DecimalType(6, 2))
            .alias("avg_delivery_days"),
        percentile_approx("delivery_days", 0.95).cast(DecimalType(6, 2))
            .alias("p95_delivery_days"),
        (
            _sum("is_on_time") /
            count(when(col("actual_delivery").isNotNull(), True)) * 100
        ).cast(DecimalType(5, 2)).alias("on_time_delivery_rate"),
        _sum("is_late").alias("late_delivery_count"),
        _sum("shipping_cost").cast(DecimalType(14, 2))
            .alias("total_shipping_cost"),
        avg("shipping_cost").cast(DecimalType(10, 2))
            .alias("avg_shipping_cost"),
        _sum("total_amount").cast(DecimalType(14, 2))
            .alias("total_order_value"),
        avg("total_amount").cast(DecimalType(10, 2))
            .alias("avg_order_value"),
    )

    # ============================================================
    # Join with Warehouse Dimension
    # ============================================================

    warehouse_dim = warehouses_df.select(
        col("warehouse_id"),
        col("warehouse_name"),
        col("city"),
        col("state"),
        col("country")
    ).dropDuplicates(["warehouse_id"])

    gold_delivery_final = gold_delivery.join(
        warehouse_dim, "warehouse_id", "left"
    )

    # ============================================================
    # Add Metadata and Partition Columns
    # ============================================================

    gold_delivery_final = gold_delivery_final \
        .withColumn("_processed_timestamp", current_timestamp()) \
        .withColumn("year", year(col("report_date")).cast("string")) \
        .withColumn("month", lpad(month(col("report_date")).cast("string"), 2, "0"))

    # ============================================================
    # Write Gold Output
    # ============================================================

    write_parquet_partitioned(
        gold_delivery_final,
        f"{gold_path}/delivery_performance/",
        ["year", "month"]
    )

    output_count = gold_delivery_final.count()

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
