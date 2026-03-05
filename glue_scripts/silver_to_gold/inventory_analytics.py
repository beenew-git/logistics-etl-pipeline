"""
Silver-to-Gold ETL: Inventory Analytics
Joins inventory + warehouses + inventory_movements for daily inventory snapshots.
"""

import sys
import traceback
import json
import logging

from pyspark.sql.functions import (
    col, count, sum as _sum, avg, when, lit, max as _max,
    year, month, lpad, current_timestamp, current_date,
    datediff, date_sub, expr
)
from pyspark.sql.types import DecimalType, IntegerType
from pyspark.sql.window import Window

from utils import (
    init_glue_job, write_parquet_partitioned,
    publish_cloudwatch_metrics
)
from config import DAYS_OF_SUPPLY_LOOKBACK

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

    inventory_df = spark.read.parquet(f"{silver_path}/inventory/")
    warehouses_df = spark.read.parquet(f"{silver_path}/warehouses/")
    movements_df = spark.read.parquet(f"{silver_path}/inventory_movements/")

    # ============================================================
    # Latest Inventory Snapshot per (product, warehouse)
    # ============================================================

    # Get the most recent inventory record per product+warehouse
    window_latest = Window.partitionBy("product_id", "warehouse_id") \
        .orderBy(col("_ingestion_timestamp").desc())

    from pyspark.sql.functions import row_number
    latest_inventory = inventory_df \
        .withColumn("_rn", row_number().over(window_latest)) \
        .filter(col("_rn") == 1) \
        .drop("_rn")

    # ============================================================
    # Daily Movement Aggregation
    # ============================================================

    # Today's movements
    today_movements = movements_df.groupBy(
        "product_id", "warehouse_id"
    ).agg(
        _sum(when(col("movement_type") == "INBOUND", col("quantity")).otherwise(0))
            .cast(IntegerType()).alias("inbound_qty_today"),
        _sum(when(col("movement_type") == "OUTBOUND", col("quantity")).otherwise(0))
            .cast(IntegerType()).alias("outbound_qty_today"),
    )

    today_movements = today_movements.withColumn(
        "net_movement",
        (col("inbound_qty_today") - col("outbound_qty_today")).cast(IntegerType())
    )

    # Average daily outbound over lookback period (for days-of-supply calc)
    avg_daily_outbound = movements_df \
        .filter(col("movement_type") == "OUTBOUND") \
        .groupBy("product_id", "warehouse_id") \
        .agg(
            (
                _sum(col("quantity")) /
                lit(DAYS_OF_SUPPLY_LOOKBACK)
            ).cast(DecimalType(10, 2)).alias("avg_daily_outbound")
        )

    # ============================================================
    # Join Inventory with Movements and Warehouse
    # ============================================================

    inv_with_movements = latest_inventory.join(
        today_movements,
        ["product_id", "warehouse_id"],
        "left"
    ).join(
        avg_daily_outbound,
        ["product_id", "warehouse_id"],
        "left"
    )

    # Fill nulls for products with no movements
    inv_with_movements = inv_with_movements \
        .fillna(0, ["inbound_qty_today", "outbound_qty_today", "net_movement"]) \
        .fillna(0, ["avg_daily_outbound"])

    # Warehouse dimension
    warehouse_dim = warehouses_df.select(
        col("warehouse_id"),
        col("warehouse_name"),
        col("warehouse_type"),
        col("capacity_sqft")
    ).dropDuplicates(["warehouse_id"])

    gold_inventory = inv_with_movements.join(
        warehouse_dim, "warehouse_id", "left"
    )

    # ============================================================
    # Compute Derived Metrics
    # ============================================================

    gold_inventory = gold_inventory \
        .withColumn("snapshot_date", current_date()) \
        .withColumn(
            "is_below_reorder",
            when(col("quantity_available") < col("reorder_point"), lit(True))
            .otherwise(lit(False))
        ) \
        .withColumn(
            "stockout_flag",
            when(col("quantity_available") <= 0, lit(True))
            .otherwise(lit(False))
        ) \
        .withColumn(
            "days_of_supply",
            when(
                col("avg_daily_outbound") > 0,
                (col("quantity_available") / col("avg_daily_outbound"))
                    .cast(DecimalType(6, 1))
            ).otherwise(lit(None))
        ) \
        .withColumn(
            "inventory_value",
            (col("quantity_on_hand") * col("unit_cost")).cast(DecimalType(14, 2))
        )

    # ============================================================
    # Select Final Columns
    # ============================================================

    gold_final = gold_inventory.select(
        "snapshot_date",
        "warehouse_id",
        "warehouse_name",
        "warehouse_type",
        "product_id",
        "quantity_on_hand",
        "quantity_reserved",
        "quantity_available",
        "reorder_point",
        "is_below_reorder",
        "stockout_flag",
        "days_of_supply",
        "inbound_qty_today",
        "outbound_qty_today",
        "net_movement",
        "inventory_value",
        current_timestamp().alias("_processed_timestamp")
    )

    # Add partition columns
    gold_final = gold_final \
        .withColumn("year", year(col("snapshot_date")).cast("string")) \
        .withColumn("month", lpad(month(col("snapshot_date")).cast("string"), 2, "0"))

    # ============================================================
    # Write Gold Output
    # ============================================================

    write_parquet_partitioned(
        gold_final,
        f"{gold_path}/inventory_analytics/",
        ["year", "month"]
    )

    output_count = gold_final.count()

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
