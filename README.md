# Qversity Data Stack - Cali

Data pipeline with PostgreSQL, Apache Airflow, PySpark, and dbt.

## Architecture

```
S3 (fintech_banking_dataset.json)
  ↓
[Airflow DAG: qversity_dag]
  ├─ Task 1: download_data (desde S3)
  ├─ Task 2: save_raw_json (validation, deduplication)
  ├─ Task 3: upload_to_bronze (PostgreSQL JSONB)
  └─ Task 4: flatten_to_silver (PySpark)
      ↓
  [PostgreSQL]
  ├─ bronze.raw_fintech_data (JSONB crudo, ~5,100 registros)
  ├─ silver.customers (nivel 1, ~5,100)
  ├─ silver.accounts (nivel 2A, ~15,000)
  ├─ silver.transactions (nivel 2B, ~75,000)
  ├─ silver.loans (nivel 2C, ~7,500)
  ├─ silver.credit_info (nivel 3A, ~5,100)
  └─ silver.digital_engagement (nivel 3B, ~5,100)
      ↓
  [dbt] → gold schema (transformations, aggregations)
      ↓
  [PowerBI] → 4-page dashboard
```

## Data Flow

### Step 1: Ingest (Airflow)
- **Task 1**: Download JSON from S3 (5,100 records per run)
- **Task 2**: Validate (>=1000 records) and deduplicate (hash comparison)
- **Task 3**: Load into `bronze.raw_fintech_data` as JSONB

### Step 2: Flatten (PySpark)
- **Task 4**: Read from bronze, flatten arrays and objects into 6 silver tables:

| Table | Type | Records | Description |
|-------|------|-----------|-------------|
| customers | Level 1 | ~5,100 | Main attributes |
| accounts | Level 2A | ~15,000 | Accounts (exploded array) |
| transactions | Level 2B | ~75,000 | Transactions (exploded array) |
| loans | Level 2C | ~7,500 | Loans (exploded array) |
| credit_info | Level 3A | ~5,100 | Credit (nested object) |
| digital_engagement | Level 3B | ~5,100 | Engagement (nested object) |

### Step 3: Transformations (dbt)
- Read from silver and create gold models
- Aggregations, metrics, facts/dimensions

### Step 4: Analytics (PowerBI)
- Connect to the gold schema
- 4-page dashboard

## Quick Start

```bash
# Restart infrastructure
docker compose down
docker compose up -d

# Access Airflow
# URL: http://localhost:8080
# User: admin / admin123

# Access PostgreSQL
# Host: localhost:5432
# User: postgres / postgres123
# DB: airflow_db
```

## Folder Structure

```
dags/
  └── qversity_dag.py (single DAG with 4 tasks)

spark/
  └── flatten.py (PySpark flatten logic)

modules/
  └── data_loader.py (download, save, upload logic)

scripts/
  └── init-db.sql (PostgreSQL initialization)

dbt/
  ├── dbt_project.yml
  ├── profiles.yml
  └── models/ (silver, gold transformations)

data/
  └── raw/ (JSON files descargados)

logs/
  └── (Airflow logs)
```

## Configuration

All variables are in `.env`:
- POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
- AIRFLOW_ADMIN_*
- DATA_LINK_URL
- TZ (timezone: America/Bogota para UTC-5)
