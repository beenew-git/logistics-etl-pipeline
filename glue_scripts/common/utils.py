"""
Shared utility functions for Logistics ETL Glue jobs.
"""

import sys
import json
import uuid
import logging
import time
from datetime import datetime

import boto3
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions

logger = logging.getLogger("logistics-etl")
logger.setLevel(logging.INFO)

CLOUDWATCH_NAMESPACE = "LogisticsETL"


def init_glue_job(args_list):
    """
    Initialize a Glue job with SparkSession, GlueContext, and Job.

    Args:
        args_list: List of expected job argument names (in addition to JOB_NAME).

    Returns:
        Tuple of (args, spark, glueContext, job)
    """
    from pyspark.context import SparkContext

    args = getResolvedOptions(sys.argv, ["JOB_NAME"] + args_list)

    sc = SparkContext()
    glueContext = GlueContext(sc)
    spark = glueContext.spark_session

    # Enable dynamic partition overwrite for idempotent writes
    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    job = Job(glueContext)
    job.init(args["JOB_NAME"], args)

    logger.info(json.dumps({
        "event": "JOB_START",
        "job_name": args["JOB_NAME"],
        "timestamp": datetime.utcnow().isoformat(),
        "args": {k: v for k, v in args.items() if k != "JOB_NAME"}
    }))

    return args, spark, glueContext, job


def generate_batch_id():
    """Generate a unique batch ID for this ETL run."""
    return str(uuid.uuid4())


def add_metadata_columns(df, batch_id=None):
    """
    Add ETL metadata columns to a DataFrame.

    Adds:
      - _processed_timestamp: current UTC timestamp
      - _batch_id: unique identifier for this processing run
    """
    if batch_id is None:
        batch_id = generate_batch_id()

    return df \
        .withColumn("_processed_timestamp", current_timestamp()) \
        .withColumn("_batch_id", lit(batch_id))


def write_parquet_partitioned(df, output_path, partition_cols, mode="overwrite"):
    """
    Write a DataFrame as Snappy-compressed Parquet with Hive-style partitioning.

    Args:
        df: Spark DataFrame to write
        output_path: S3 path to write to
        partition_cols: List of column names to partition by
        mode: Write mode (overwrite, append)
    """
    df.write \
        .mode(mode) \
        .partitionBy(*partition_cols) \
        .option("compression", "snappy") \
        .parquet(output_path)

    logger.info(json.dumps({
        "event": "WRITE_COMPLETE",
        "output_path": output_path,
        "partition_cols": partition_cols,
        "mode": mode
    }))


def publish_cloudwatch_metrics(job_name, metrics_dict):
    """
    Publish custom CloudWatch metrics for the ETL job.

    Args:
        job_name: Name of the Glue job
        metrics_dict: Dict of metric_name -> value
    """
    try:
        cw_client = boto3.client("cloudwatch")
        metric_data = []
        for metric_name, value in metrics_dict.items():
            metric_data.append({
                "MetricName": metric_name,
                "Dimensions": [
                    {"Name": "JobName", "Value": job_name}
                ],
                "Value": value,
                "Unit": "Count",
                "Timestamp": datetime.utcnow()
            })

        cw_client.put_metric_data(
            Namespace=CLOUDWATCH_NAMESPACE,
            MetricData=metric_data
        )

        logger.info(json.dumps({
            "event": "METRICS_PUBLISHED",
            "job_name": job_name,
            "metrics": metrics_dict
        }))
    except Exception as e:
        logger.warning(f"Failed to publish CloudWatch metrics: {e}")


def send_sns_alert(topic_arn, subject, message):
    """Send an SNS notification."""
    try:
        sns_client = boto3.client("sns")
        sns_client.publish(
            TopicArn=topic_arn,
            Subject=subject[:100],  # SNS subject limit
            Message=message
        )
    except Exception as e:
        logger.warning(f"Failed to send SNS alert: {e}")


def write_dq_report(s3_path, table_name, report_data):
    """
    Write a data quality report as JSON to S3.

    Args:
        s3_path: S3 path prefix for DQ reports
        table_name: Name of the table being processed
        report_data: Dict containing DQ metrics
    """
    try:
        s3_client = boto3.client("s3")
        now = datetime.utcnow()
        key_suffix = f"metadata/dq_reports/{table_name}/year={now.year}/month={now.month:02d}/day={now.day:02d}/dq_summary.json"

        # Parse bucket and prefix from s3_path
        parts = s3_path.replace("s3://", "").split("/", 1)
        bucket = parts[0]
        key = key_suffix

        report_data["timestamp"] = now.isoformat()
        report_data["table"] = table_name

        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(report_data, indent=2, default=str),
            ContentType="application/json"
        )

        logger.info(json.dumps({
            "event": "DQ_REPORT_WRITTEN",
            "table": table_name,
            "s3_key": f"s3://{bucket}/{key}"
        }))
    except Exception as e:
        logger.warning(f"Failed to write DQ report: {e}")
