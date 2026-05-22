#!/bin/bash
# scripts/run_dbt.sh
set -e # Exit immediately if dbt returns a non-zero status code

echo "=== Starting dbt Transformations ==="

dbt seed --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev
# Execute dbt run pointing only to the transactions model file
dbt run --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev --select transactions

echo "=== dbt Transformations Completed Successfully ==="
