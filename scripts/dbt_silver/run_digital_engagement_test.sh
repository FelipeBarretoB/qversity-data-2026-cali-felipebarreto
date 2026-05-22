#!/bin/bash
# scripts/run_dbt.sh
set -e # Exit immediately if dbt returns a non-zero status code

echo "=== Starting dbt Transformations ==="

# Execute dbt test pointing only to the digital_engagement model file
dbt test --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev --select digital_engagement

echo "=== dbt Transformations Completed Successfully ==="
