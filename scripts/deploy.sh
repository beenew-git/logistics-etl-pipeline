#!/bin/bash
# ============================================================
# Logistics ETL Pipeline - Deployment Script
# ============================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Load environment variables
if [ -f "$PROJECT_ROOT/.env" ]; then
    export $(grep -v '^#' "$PROJECT_ROOT/.env" | xargs)
fi

AWS_REGION="${AWS_REGION:-us-east-1}"
ENVIRONMENT="${ENVIRONMENT:-dev}"

echo "=========================================="
echo "Deploying Logistics ETL Pipeline"
echo "Environment: $ENVIRONMENT"
echo "Region: $AWS_REGION"
echo "=========================================="

# Step 1: Upload Glue scripts to S3
echo ""
echo "[Step 1/4] Uploading Glue scripts to S3..."
bash "$SCRIPT_DIR/upload_glue_scripts.sh"

# Step 2: Deploy Terraform infrastructure
echo ""
echo "[Step 2/4] Deploying Terraform infrastructure..."
cd "$PROJECT_ROOT/terraform"

terraform init
terraform validate
terraform plan -out=tfplan
terraform apply tfplan
rm -f tfplan

# Capture outputs
DATALAKE_BUCKET=$(terraform output -raw datalake_bucket)
REDSHIFT_ENDPOINT=$(terraform output -raw redshift_endpoint)

echo "Data Lake Bucket: $DATALAKE_BUCKET"
echo "Redshift Endpoint: $REDSHIFT_ENDPOINT"

# Step 3: Run Redshift DDL
echo ""
echo "[Step 3/4] Setting up Redshift schemas..."
echo "NOTE: Run the following SQL files manually against Redshift:"
echo "  1. redshift_sql/schemas/01_create_external_schema.sql"
echo "  2. redshift_sql/schemas/02_create_internal_schema.sql"
echo "  3. redshift_sql/external_tables/*.sql"
echo "  4. redshift_sql/materialized_views/*.sql"
echo "  5. redshift_sql/stored_procedures/*.sql"

# Step 4: Verify deployment
echo ""
echo "[Step 4/4] Verifying deployment..."
echo "Checking S3 buckets..."
aws s3 ls "s3://$DATALAKE_BUCKET/" --region "$AWS_REGION" > /dev/null && echo "  Data lake bucket: OK"

echo "Checking Glue databases..."
aws glue get-database --name logistics_bronze_db --region "$AWS_REGION" > /dev/null 2>&1 && echo "  Bronze DB: OK"
aws glue get-database --name logistics_silver_db --region "$AWS_REGION" > /dev/null 2>&1 && echo "  Silver DB: OK"
aws glue get-database --name logistics_gold_db --region "$AWS_REGION" > /dev/null 2>&1 && echo "  Gold DB: OK"

echo "Checking Glue workflow..."
aws glue get-workflow --name logistics-etl-workflow --region "$AWS_REGION" > /dev/null 2>&1 && echo "  Workflow: OK"

echo ""
echo "=========================================="
echo "Deployment complete!"
echo "=========================================="
echo ""
echo "Next steps:"
echo "  1. Run Redshift DDL scripts (see Step 3 above)"
echo "  2. Upload sample data: python scripts/generate_sample_data.py"
echo "  3. Test workflow: aws glue start-workflow-run --name logistics-etl-workflow"
echo "  4. Connect Tableau to Redshift at: $REDSHIFT_ENDPOINT"
