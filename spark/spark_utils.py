"""
PySpark utilities para flattening de datos JSONB
Separa cada nivel de nesting en DataFrames independientes
Lee directamente de postgres.bronze (datos ya cargados)
"""
import logging
from random import randint 
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.window import Window
from pyspark.sql.functions import (
    col, explode_outer, from_json, row_number
)
from pyspark.sql.types import (
    StructType, StructField, StringType, DoubleType, ArrayType, BooleanType
)
import json
from typing import Dict

logger = logging.getLogger(__name__)

def create_spark_session(task_name="DataFlatten"):
    """Crea sesión de Spark aislada con driver de PostgreSQL"""
    
    #When switching from the SequentialExecutor to the LocalExecutor, Spark UI port conflicts can occur if multiple tasks run in parallel.
    #To mitigate this, we can assign a random port and name for the Spark UI for each session.
    random_ui_port = randint(4040, 4150)
    
    return SparkSession.builder \
        .appName(f"DataFlatten_{task_name}") \
        .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
        .config("spark.ui.port", str(random_ui_port)) \
        .master("local[*]") \
        .config("spark.driver.host", "127.0.0.1") \
        .config("spark.driver.bindAddress", "127.0.0.1") \
        .getOrCreate()

def read_bronze_data(spark: SparkSession, postgres_user: str, postgres_password: str, 
                     postgres_db: str, host: str = "postgres", port: str = "5432") -> DataFrame:
    """Lee datos JSONB de PostgreSQL bronze schema y parsea el campo data como JSON"""
    
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{postgres_db}"
    
    df = spark.read \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", "bronze.raw_fintech_data") \
        .option("user", postgres_user) \
        .option("password", postgres_password) \
        .option("driver", "org.postgresql.Driver") \
        .load()
    
    # Define schema del JSON (STRUCT)
    # PostgreSQL JSONB llega como STRING en PySpark, necesita parsarse
    json_schema = StructType([
        StructField("customer_id", StringType()),
        StructField("first_name", StringType()),
        StructField("last_name", StringType()),
        StructField("email", StringType()),
        StructField("phone_number", StringType()),
        StructField("date_of_birth", StringType()),
        StructField("gender", StringType()),
        StructField("nationality", StringType()),
        StructField("city", StringType()),
        StructField("country", StringType()),
        StructField("address", StringType()),
        StructField("lat", DoubleType()),
        StructField("lon", DoubleType()),
        StructField("registration_date", StringType()),
        StructField("kyc_status", StringType()),
        StructField("risk_score", StringType()),
        StructField("customer_segment", StringType()),
        StructField("relationship_manager", StringType()),
        StructField("status", StringType()),
        StructField("accounts", ArrayType(StructType([
            StructField("customer_id", StringType()),
            StructField("account_id", StringType()),
            StructField("account_type", StringType()),
            StructField("currency", StringType()),
            StructField("balance", StringType()),
            StructField("credit_limit", StringType()),
            StructField("interest_rate", StringType()),
            StructField("opened_date", StringType()),
            StructField("status", StringType()),
            StructField("branch_code", StringType()),
        ]))),
        StructField("transactions", ArrayType(StructType([
            StructField("transaction_id", StringType()),
            StructField("account_id", StringType()),
            StructField("date", StringType()),
            StructField("amount", StringType()),  
            StructField("currency", StringType()),
            StructField("type", StringType()),
            StructField("category", StringType()),
            StructField("merchant", StringType()),
            StructField("channel", StringType()),
            StructField("status", StringType()),
            StructField("description", StringType()),
        ]))),
        StructField("loans", ArrayType(StructType([
            StructField("customer_id", StringType()),
            StructField("loan_id", StringType()),
            StructField("type", StringType()),
            StructField("currency", StringType()),
            StructField("principal", StringType()),
            StructField("outstanding_balance", StringType()),
            StructField("interest_rate", StringType()),
            StructField("term_months", StringType()),
            StructField("monthly_payment", StringType()),
            StructField("start_date", StringType()),
            StructField("end_date", StringType()),
            StructField("status", StringType()),
            StructField("days_past_due", StringType()),
            StructField("collateral_type", StringType()),
        ]))),
        StructField("credit_info", StructType([
            StructField("customer_id", StringType()),
            StructField("credit_score", StringType()),
            StructField("currency", StringType()),
            StructField("utilization_pct", StringType()),
            StructField("total_limit", StringType()),
            StructField("total_used", StringType()),
            StructField("num_credit_accounts", StringType()),
            StructField("oldest_account_age_months", StringType()),
            StructField("late_payments_12m", StringType()),
            StructField("inquiries_6m", StringType()),
            StructField("bankruptcy_flag", StringType()),
        ])),
        StructField("digital_engagement", StructType([
            StructField("customer_id", StringType()),
            StructField("mobile_app_registered", StringType()),
            StructField("web_banking_registered", StringType()),
            StructField("last_login_date", StringType()),
            StructField("avg_monthly_logins", StringType()),
            StructField("preferred_channel", StringType()),
            StructField("push_notifications", StringType()),
            StructField("paperless_statements", StringType()),
        ])),
    ])
    
    # Parsea la columna data de STRING a STRUCT
    # PostgreSQL JSONB se recibe como STRING, convertir a estructura
    df_parsed = df.withColumn("data", from_json(col("data").cast("string"), json_schema))
    
    return df_parsed

def flatten_customers(df: DataFrame) -> DataFrame:
    """
    NIVEL 1: Extrae atributos principales de clientes
    FK: customer_id es PK
    """
    df_customers = df.select(
        col("id").alias("record_id"),
        col("data.customer_id").cast("string").alias("customer_id"),
        col("data.first_name").cast("string").alias("first_name"),
        col("data.last_name").cast("string").alias("last_name"),
        col("data.email").cast("string").alias("email"),
        col("data.phone_number").cast("string").alias("phone_number"),
        col("data.date_of_birth").cast("string").alias("date_of_birth"),
        col("data.gender").cast("string").alias("gender"),
        col("data.nationality").cast("string").alias("nationality"),
        col("data.city").cast("string").alias("city"),
        col("data.country").cast("string").alias("country"),
        col("data.address").cast("string").alias("address"),
        col("data.lat").cast("double").alias("lat"),
        col("data.lon").cast("double").alias("lon"),
        col("data.registration_date").cast("string").alias("registration_date"),
        col("data.kyc_status").cast("string").alias("kyc_status"),
        col("data.risk_score").cast("string").alias("risk_score"),
        col("data.customer_segment").cast("string").alias("customer_segment"),
        col("data.relationship_manager").cast("string").alias("relationship_manager"),
        col("data.status").cast("string").alias("status"),
        col("load_timestamp"),
    )
    
    #We get rid of records without an id
    df_valid = df_customers.filter(col("customer_id").isNotNull())

    #We create the window specification to get the latest record for each customer_id based on load_timestamp
    window_spec = Window.partitionBy("customer_id").orderBy(col("load_timestamp").desc())
    
    #We get only the latest values for each customer_id
    df_deduplicated = df_valid.withColumn("rn", row_number().over(window_spec)) \
                              .filter(col("rn") == 1) \
                              .drop("rn")

    return df_deduplicated

def flatten_accounts(df: DataFrame) -> DataFrame:
    """
    NIVEL 2A: Extrae array de ACCOUNTS
    FK: customer_id → customers (PK)
    """
    df_accounts = df.select(
        col("id").alias("record_id"),
        col("data.customer_id").cast("string").alias("customer_id"),
        explode_outer(col("data.accounts")).alias("account"),
        col("load_timestamp"),
    ).select(
        col("record_id"),
        col("customer_id"),
        col("account.account_id").cast("string").alias("account_id"),
        col("account.account_type").cast("string").alias("account_type"),
        col("account.currency").cast("string").alias("currency"),
        col("account.balance").cast("string").alias("balance"),
        col("account.credit_limit").cast("string").alias("credit_limit"),
        col("account.interest_rate").cast("string").alias("interest_rate"),
        col("account.opened_date").cast("string").alias("opened_date"),
        col("account.status").cast("string").alias("status"),
        col("account.branch_code").cast("string").alias("branch_code"),
        col("load_timestamp"),
    )

    df_valid = df_accounts.filter(col("account_id").isNotNull())

    window_spec = Window.partitionBy("account_id").orderBy(col("load_timestamp").desc())

    df_deduplicated = df_valid.withColumn("rn", row_number().over(window_spec)) \
                              .filter(col("rn") == 1) \
                              .drop("rn")

    return df_deduplicated

def flatten_transactions(df: DataFrame) -> DataFrame:
    """
    NIVEL 2B: Extrae array de TRANSACTIONS
    FK: customer_id → customers (PK), account_id → accounts (PK)
    """
    df_transactions = df.select(
        col("id").alias("record_id"),
        explode_outer(col("data.transactions")).alias("transaction"),
        col("load_timestamp"),
    ).select(
        col("record_id"),
        col("transaction.transaction_id").cast("string").alias("transaction_id"),
        col("transaction.account_id").cast("string").alias("account_id"),
        col("transaction.date").cast("string").alias("date"),
        col("transaction.amount").cast("string").alias("amount"), 
        col("transaction.currency").cast("string").alias("currency"),
        col("transaction.type").cast("string").alias("type"),
        col("transaction.category").cast("string").alias("category"),
        col("transaction.merchant").cast("string").alias("merchant"),
        col("transaction.channel").cast("string").alias("channel"),
        col("transaction.status").cast("string").alias("status"),
        col("transaction.description").cast("string").alias("description"),
        col("load_timestamp"),
    )
    
    df_valid = df_transactions.filter(col("transaction_id").isNotNull())

    window_spec = Window.partitionBy("transaction_id").orderBy(col("load_timestamp").desc())

    df_deduplicated = df_valid.withColumn("rn", row_number().over(window_spec)) \
                                .filter(col("rn") == 1) \
                                .drop("rn")

    return df_deduplicated

def flatten_loans(df: DataFrame) -> DataFrame:
    """
    NIVEL 2C: Extrae array de LOANS
    FK: customer_id → customers (PK)
    NOTA: Loans NO tiene account_id, pertenece directamente al customer
    """
    df_loans = df.select(
        col("id").alias("record_id"),
        col("data.customer_id").cast("string").alias("customer_id"),
        explode_outer(col("data.loans")).alias("loan"),
        col("load_timestamp"),
    ).select(
        col("record_id"),
        col("customer_id"),
        col("loan.loan_id").cast("string").alias("loan_id"),
        col("loan.type").cast("string").alias("type"),
        col("loan.currency").cast("string").alias("currency"),
        col("loan.principal").cast("string").alias("principal"),
        col("loan.outstanding_balance").cast("string").alias("outstanding_balance"),
        col("loan.interest_rate").cast("string").alias("interest_rate"),
        col("loan.term_months").cast("string").alias("term_months"),
        col("loan.monthly_payment").cast("string").alias("monthly_payment"),
        col("loan.start_date").cast("string").alias("start_date"),
        col("loan.end_date").cast("string").alias("end_date"),
        col("loan.status").cast("string").alias("status"),
        col("loan.days_past_due").cast("string").alias("days_past_due"),
        col("loan.collateral_type").cast("string").alias("collateral_type"),
        col("load_timestamp"),
    )

    df_valid = df_loans.filter(col("loan_id").isNotNull())

    window_spec = Window.partitionBy("loan_id").orderBy(col("load_timestamp").desc())

    df_deduplicated = df_valid.withColumn("rn", row_number().over(window_spec)) \
                                .filter(col("rn") == 1) \
                                .drop("rn")
    

    return df_deduplicated

def flatten_credit_info(df: DataFrame) -> DataFrame:
    """
    NIVEL 3A: Extrae objeto CREDIT_INFO (nested object)
    FK: customer_id → customers (PK)
    Cada customer tiene 1 registro de credit_info
    """
    df_credit = df.select(
        col("id").alias("record_id"),
        col("data.customer_id").cast("string").alias("customer_id"),
        col("data.credit_info.credit_score").cast("string").alias("credit_score"),
        col("data.credit_info.currency").cast("string").alias("currency"),
        col("data.credit_info.utilization_pct").cast("string").alias("utilization_pct"),
        col("data.credit_info.total_limit").cast("string").alias("total_limit"),
        col("data.credit_info.total_used").cast("string").alias("total_used"),
        col("data.credit_info.num_credit_accounts").cast("string").alias("num_credit_accounts"),
        col("data.credit_info.oldest_account_age_months").cast("string").alias("oldest_account_age_months"),
        col("data.credit_info.late_payments_12m").cast("string").alias("late_payments_12m"),
        col("data.credit_info.inquiries_6m").cast("string").alias("inquiries_6m"),
        col("data.credit_info.bankruptcy_flag").cast("string").alias("bankruptcy_flag"),
        col("load_timestamp"),
    )
    

    df_valid = df_credit.filter(col("customer_id").isNotNull())

    window_spec = Window.partitionBy("customer_id").orderBy(col("load_timestamp").desc())

    df_deduplicated = df_valid.withColumn("rn", row_number().over(window_spec)) \
                                .filter(col("rn") == 1) \
                                .drop("rn")

    return df_deduplicated

def flatten_digital_engagement(df: DataFrame) -> DataFrame:
    """
    NIVEL 3B: Extrae objeto DIGITAL_ENGAGEMENT (nested object)
    FK: customer_id → customers (PK)
    Cada customer tiene 1 registro de digital_engagement
    """
    df_digital = df.select(
        col("id").alias("record_id"),
        col("data.customer_id").cast("string").alias("customer_id"),
        col("data.digital_engagement.mobile_app_registered").cast("string").alias("mobile_app_registered"),
        col("data.digital_engagement.web_banking_registered").cast("string").alias("web_banking_registered"),
        col("data.digital_engagement.last_login_date").cast("string").alias("last_login_date"),
        col("data.digital_engagement.avg_monthly_logins").cast("string").alias("avg_monthly_logins"),
        col("data.digital_engagement.preferred_channel").cast("string").alias("preferred_channel"),
        col("data.digital_engagement.push_notifications").cast("string").alias("push_notifications"),
        col("data.digital_engagement.paperless_statements").cast("string").alias("paperless_statements"),
        col("load_timestamp"),
    )

    df_valid = df_digital.filter(col("customer_id").isNotNull())

    window_spec = Window.partitionBy("customer_id").orderBy(col("load_timestamp").desc())

    df_deduplicated = df_valid.withColumn("rn", row_number().over(window_spec)) \
                                .filter(col("rn") == 1) \
                                .drop("rn")
    
    return df_deduplicated

def process_and_save_flattened_data(spark: SparkSession, postgres_user: str, 
                                    postgres_password: str, postgres_db: str,
                                    host: str = "postgres", port: str = "5432",
                                    output_path: str = "/opt/airflow/data/EDA"):
    """
    Orquesta todo el proceso de flatten y guarda en archivos Parquet (EDA)
    NO guarda en PostgreSQL, solo explora en archivos para análisis
    """
    
    print("="*80)
    print("INICIANDO PROCESO DE FLATTEN DE DATOS (EDA MODE)")
    print("="*80)
    
    # 1. Leer datos de bronze
    print("\nLeyendo datos de PostgreSQL bronze.raw_fintech_data...")
    df_raw = read_bronze_data(spark, postgres_user, postgres_password, postgres_db, host, port)
    print(f"    Total registros: {df_raw.count()}")
    
    # 2. Flatten nivel 1: Customers
    print("\nHaciendo flatten NIVEL 1: CUSTOMERS (atributos principales)...")
    df_customers = flatten_customers(df_raw)
    customers_count = df_customers.count()
    print(f"    Registros de clientes: {customers_count}")
    print("\n   Esquema:")
    df_customers.printSchema()
    
    # 3. Flatten nivel 2: Arrays
    print("\n3️  Haciendo flatten NIVEL 2A: ACCOUNTS (array de cuentas)...")
    df_accounts = flatten_accounts(df_raw)
    accounts_count = df_accounts.count()
    print(f"    Total cuentas: {accounts_count}")
    print("\n   Esquema:")
    df_accounts.printSchema()
    
    print("\n3️  Haciendo flatten NIVEL 2B: TRANSACTIONS (array de transacciones)...")
    df_transactions = flatten_transactions(df_raw)
    transactions_count = df_transactions.count()
    print(f"    Total transacciones: {transactions_count}")
    print("\n   Esquema:")
    df_transactions.printSchema()
    
    print("\n3️  Haciendo flatten NIVEL 2C: LOANS (array de préstamos)...")
    df_loans = flatten_loans(df_raw)
    loans_count = df_loans.count()
    print(f"    Total préstamos: {loans_count}")
    print("\n   Esquema:")
    df_loans.printSchema()
    
    # 4. Flatten nivel 3: Nested objects
    print("\n4️  Haciendo flatten NIVEL 3A: CREDIT_INFO (objeto anidado)...")
    df_credit_info = flatten_credit_info(df_raw)
    print(f"    Registros de crédito: {df_credit_info.count()}")
    print("\n   Esquema:")
    df_credit_info.printSchema()
    
    print("\n4️  Haciendo flatten NIVEL 3B: DIGITAL_ENGAGEMENT (objeto anidado)...")
    df_digital_engagement = flatten_digital_engagement(df_raw)
    print(f"    Registros de engagement: {df_digital_engagement.count()}")
    print("\n   Esquema:")
    df_digital_engagement.printSchema()
    
    # 5. Guardar en archivos Parquet (EDA)
    print(f"\n5️  Guardando DataFrames como Parquet en {output_path}...")
    
    save_to_parquet = lambda df, table_name: df.write \
        .mode("overwrite") \
        .parquet(f"{output_path}/{table_name}")
    
    try:
        save_to_parquet(df_customers, "customers")
        print("    customers.parquet")
        
        save_to_parquet(df_accounts, "accounts")
        print("    accounts.parquet")
        
        save_to_parquet(df_transactions, "transactions")
        print("    transactions.parquet")
        
        save_to_parquet(df_loans, "loans")
        print("    loans.parquet")
        
        save_to_parquet(df_credit_info, "credit_info")
        print("    credit_info.parquet")
        
        save_to_parquet(df_digital_engagement, "digital_engagement")
        print("    digital_engagement.parquet")
        
    except Exception as e:
        print(f"     Error guardando datos: {e}")
        raise
    
    print("\n" + "="*80)
    print(" RESUMEN DE DATAFRAMES CREADOS (EN ARCHIVOS EDA):")
    print("="*80)
    
    summary = {
        "customers": {
            "count": customers_count,
            "description": "Atributos principales de clientes"
        },
        "accounts": {
            "count": accounts_count,
            "description": "Cuentas bancarias por cliente"
        },
        "transactions": {
            "count": transactions_count,
            "description": "Transacciones por cliente"
        },
        "loans": {
            "count": loans_count,
            "description": "Préstamos por cliente"
        },
        "credit_info": {
            "count": df_credit_info.count(),
            "description": "Información de crédito por cliente"
        },
        "digital_engagement": {
            "count": df_digital_engagement.count(),
            "description": "Comportamiento digital por cliente"
        }
    }
    
    for table, info in summary.items():
        print(f"\n📋 {table.upper()}")
        print(f"   Registros: {info['count']:,}")
        print(f"   Archivo: {output_path}/{table}/")
        print(f"   {info['description']}")
    
    print("\n" + "="*80)
    
    # Retornar diccionario con todos los DataFrames
    return {
        "customers": df_customers,
        "accounts": df_accounts,
        "transactions": df_transactions,
        "loans": df_loans,
        "credit_info": df_credit_info,
        "digital_engagement": df_digital_engagement,
        "summary": summary
    }

def write_staging_silver(spark: SparkSession, postgres_user: str, postgres_password: str, 
                         postgres_db: str, df: DataFrame, table_name: str, host: str = "postgres", port: str = "5432"):
    """
    Writes the flattened DataFrame into the PostgreSQL 'silver' schema
    as a staging table (e.g., stg_loans) to be consumed by dbt.
    """
    try:
        # Define the full table name with the schema prefix
        target_table = f"silver.stg_{table_name}"
        
        logger.info(f" Saving data to PostgreSQL: {target_table}...")
        
        # Configure the JDBC connection URL
        jdbc_url = f"jdbc:postgresql://{host}:{port}/{postgres_db}"
        
        # Write the DataFrame to Postgres
        df.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", target_table) \
            .option("user", postgres_user) \
            .option("password", postgres_password) \
            .option("driver", "org.postgresql.Driver") \
            .mode("overwrite") \
            .save()
            
        logger.info(f" Table {target_table} saved successfully.")
        
    except Exception as e:
        logger.error(f" Error writing table {table_name} to silver schema: {str(e)}")
        raise

