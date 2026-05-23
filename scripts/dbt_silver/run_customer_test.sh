#!/bin/bash
# scripts/test_dbt.sh
set -e # Exit immediately if dbt test returns a non-zero status code

echo "=== Starting dbt Tests ==="

# Execute dbt test pointing only to the customers silver model
dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev --select customers

echo "=== dbt Tests Completed Successfully ==="