#!/bin/bash
# ============================================================
# Execute Redshift DDL scripts in order
# Requires: psql or AWS CLI with redshift-data
# ============================================================

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "$SCRIPT_DIR")"

# Configuration - update these
REDSHIFT_CLUSTER_ID="${REDSHIFT_CLUSTER_ID:-logistics-dw-dev}"
REDSHIFT_DATABASE="${REDSHIFT_DATABASE:-logistics_dw}"
REDSHIFT_USER="${REDSHIFT_USER:-admin}"
AWS_REGION="${AWS_REGION:-us-east-1}"

SQL_DIR="$PROJECT_ROOT/redshift_sql"

echo "=========================================="
echo "Running Redshift DDL Scripts"
echo "Cluster: $REDSHIFT_CLUSTER_ID"
echo "Database: $REDSHIFT_DATABASE"
echo "=========================================="

# Function to execute SQL via redshift-data API
run_sql_file() {
    local file="$1"
    local desc="$2"
    echo ""
    echo "Running: $desc ($file)"

    STMT_ID=$(aws redshift-data execute-statement \
        --cluster-identifier "$REDSHIFT_CLUSTER_ID" \
        --database "$REDSHIFT_DATABASE" \
        --db-user "$REDSHIFT_USER" \
        --sql "$(cat "$file")" \
        --region "$AWS_REGION" \
        --query 'Id' --output text)

    echo "  Statement ID: $STMT_ID"

    # Wait for completion
    while true; do
        STATUS=$(aws redshift-data describe-statement \
            --id "$STMT_ID" \
            --region "$AWS_REGION" \
            --query 'Status' --output text)

        if [ "$STATUS" = "FINISHED" ]; then
            echo "  Status: FINISHED"
            break
        elif [ "$STATUS" = "FAILED" ]; then
            ERROR=$(aws redshift-data describe-statement \
                --id "$STMT_ID" \
                --region "$AWS_REGION" \
                --query 'Error' --output text)
            echo "  Status: FAILED - $ERROR"
            return 1
        else
            echo "  Status: $STATUS (waiting...)"
            sleep 5
        fi
    done
}

# Execute in order
run_sql_file "$SQL_DIR/schemas/01_create_external_schema.sql" "Create External Schema (Spectrum)"
run_sql_file "$SQL_DIR/schemas/02_create_internal_schema.sql" "Create Internal Schemas"

for f in "$SQL_DIR/external_tables/"*.sql; do
    run_sql_file "$f" "External Table: $(basename "$f" .sql)"
done

for f in "$SQL_DIR/materialized_views/"*.sql; do
    run_sql_file "$f" "Materialized View: $(basename "$f" .sql)"
done

for f in "$SQL_DIR/stored_procedures/"*.sql; do
    run_sql_file "$f" "Stored Procedure: $(basename "$f" .sql)"
done

echo ""
echo "=========================================="
echo "All DDL scripts executed successfully!"
echo "=========================================="
