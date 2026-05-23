#!/bin/bash
# scripts/run_dbt.sh
set -e # Exit immediately if dbt returns a non-zero status code

echo "=== Starting dbt load seed ==="

dbt seed --project-dir /opt/airflow/dbt --profiles-dir /opt/airflow/dbt --target dev

echo "=== dbt seed Completed Successfully ==="