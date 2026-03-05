#!/bin/bash
# ============================================================
# Upload Glue scripts to S3 scripts bucket
# ============================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Load environment variables
if [ -f "$PROJECT_ROOT/.env" ]; then
    export $(grep -v '^#' "$PROJECT_ROOT/.env" | xargs)
fi

AWS_REGION="${AWS_REGION:-us-east-1}"
AWS_ACCOUNT_ID="${AWS_ACCOUNT_ID:-$(aws sts get-caller-identity --query Account --output text)}"
SCRIPTS_BUCKET="logistics-glue-scripts-${AWS_ACCOUNT_ID}-${AWS_REGION}"

echo "Uploading Glue scripts to s3://$SCRIPTS_BUCKET/glue_scripts/"

# Sync all Glue scripts
aws s3 sync \
    "$PROJECT_ROOT/glue_scripts/" \
    "s3://$SCRIPTS_BUCKET/glue_scripts/" \
    --region "$AWS_REGION" \
    --delete \
    --exclude "__pycache__/*" \
    --exclude "*.pyc"

echo "Upload complete. Files in S3:"
aws s3 ls "s3://$SCRIPTS_BUCKET/glue_scripts/" --recursive --region "$AWS_REGION"
