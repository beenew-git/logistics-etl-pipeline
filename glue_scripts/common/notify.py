"""
Glue Python Shell job for sending ETL pipeline completion notifications.
"""

import sys
import json
from datetime import datetime

import boto3
from awsglue.utils import getResolvedOptions

args = getResolvedOptions(sys.argv, ["JOB_NAME", "sns_topic_arn"])

sns_client = boto3.client("sns")

message = {
    "pipeline": "logistics-etl",
    "status": "COMPLETED",
    "timestamp": datetime.utcnow().isoformat(),
    "message": "All ETL stages completed successfully. Gold data is ready for Tableau consumption."
}

sns_client.publish(
    TopicArn=args["sns_topic_arn"],
    Subject="Logistics ETL Pipeline - Completed Successfully",
    Message=json.dumps(message, indent=2)
)

print(f"Notification sent to {args['sns_topic_arn']}")
