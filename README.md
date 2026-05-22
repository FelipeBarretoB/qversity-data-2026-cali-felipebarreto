# Qversity Data Stack - Cali

Data pipeline con PostgreSQL, Apache Airflow, PySpark y dbt.

## 🏗️ Arquitectura

```
S3 (fintech_banking_dataset.json)
  ↓
[Airflow DAG: qversity_dag]
  ├─ Task 1: download_data (desde S3)
  ├─ Task 2: save_raw_json (validación, deduplicación)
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
  [PowerBI] → Dashboard 4 páginas
```

## 📊 Flujo de Datos

### Paso 1: Ingest (Airflow)
- **Task 1**: Descarga JSON de S3 (5,100 registros por run)
- **Task 2**: Valida (≥1000 registros) y deduplica (hash comparison)
- **Task 3**: Carga a `bronze.raw_fintech_data` como JSONB

### Paso 2: Flatten (PySpark)
- **Task 4**: Lee de bronze, desanida arrays y objetos en 6 tablas silver:

| Tabla | Tipo | Registros | Descripción |
|-------|------|-----------|-------------|
| customers | Nivel 1 | ~5,100 | Atributos principales |
| accounts | Nivel 2A | ~15,000 | Cuentas (array explodido) |
| transactions | Nivel 2B | ~75,000 | Transacciones (array explodido) |
| loans | Nivel 2C | ~7,500 | Préstamos (array explodido) |
| credit_info | Nivel 3A | ~5,100 | Crédito (objeto anidado) |
| digital_engagement | Nivel 3B | ~5,100 | Engagement (objeto anidado) |

### Paso 3: Transformations (dbt)
- Lee de silver, crea modelos gold
- Agregaciones, métricas, hechos/dimensiones

### Paso 4: Analytics (PowerBI)
- Conecta a gold schema
- Dashboard 4 páginas

## 🚀 Quick Start

```bash
# Reiniciar infraestructura
docker compose down
docker compose up -d

# Acceder a Airflow
# URL: http://localhost:8080
# Usuario: admin / admin123

# Acceder a PostgreSQL
# Host: localhost:5432
# Usuario: postgres / postgres123
# DB: airflow_db
```

## 📁 Estructura de Carpetas

```
dags/
  └── qversity_dag.py (ÚNICO DAG con 4 tasks)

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

## 🔧 Configuración

Todas las variables están en `.env`:
- POSTGRES_USER, POSTGRES_PASSWORD, POSTGRES_DB
- AIRFLOW_ADMIN_*
- DATA_LINK_URL
- TZ (timezone: America/Bogota para UTC-5)
