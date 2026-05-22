#!/bin/bash
# scripts/run_dbt.sh
set -e # Exit immediately if dbt returns a non-zero status code

echo "=== Starting dbt deps installation ==="

dbt deps --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt

echo "=== dbt deps installation Completed Successfully ==="