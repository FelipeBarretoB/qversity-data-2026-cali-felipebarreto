import sys
import logging
import os
import shutil
from pyspark.sql import SparkSession

logger = logging.getLogger(__name__)

# Add spark module to path
sys.path.insert(0, '/opt/airflow/spark')

from spark_utils import (
    create_spark_session,
    read_bronze_data,
    flatten_customers,
    flatten_accounts,
    flatten_transactions,
    flatten_loans,
    flatten_credit_info,
    flatten_digital_engagement,
    write_staging_silver
)


def _extract_parquet_file(temp_dir, final_path, table_name):
    """Extrae archivo .snappy.parquet de carpeta temp a ubicación final
    
    Args:
        temp_dir: carpeta donde PySpark escribió el parquet
        final_path: ruta final del archivo (ej: /opt/airflow/data/EDA/customers.snappy.parquet)
        table_name: nombre de la tabla (para logging)
    """
    try:
        # Buscar el archivo .snappy.parquet en la carpeta temp
        found = False
        for file in os.listdir(temp_dir):
            if file.endswith('.snappy.parquet'):
                src = os.path.join(temp_dir, file)
                shutil.move(src, final_path)
                found = True
                break
        
        if not found:
            raise FileNotFoundError(f"No .snappy.parquet file found in {temp_dir}")
        
        # Eliminar carpeta temporal
        shutil.rmtree(temp_dir)
        logger.info(f" Archivo extraído: {final_path}")
    except Exception as e:
        logger.error(f" Error extrayendo archivo parquet para {table_name}: {str(e)}")
        raise


def _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db):
    """Inicializa sesión Spark y lee datos de bronze una sola vez.
    Retorna: (spark, bronze_df)
    """
    
    spark = create_spark_session()
    bronze_df = read_bronze_data(
        spark=spark,
        postgres_user=postgres_user,
        postgres_password=postgres_password,
        postgres_db=postgres_db,
        host="postgres",
        port="5432"
    )
    return spark, bronze_df


def flatten_customers_task(postgres_user, postgres_password, postgres_db, output_path="/opt/airflow/data/EDA"):
    """Task: Extraer y guardar tabla CUSTOMERS"""
    spark = None
    try:
        logger.info(" Task: Flattening CUSTOMERS...")
        spark, bronze_df = _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db)
        
        df_customers = flatten_customers(bronze_df)
        write_staging_silver(spark, postgres_user, postgres_password, postgres_db, df_customers, "customers")
        count = df_customers.count()
        
        os.makedirs(output_path, exist_ok=True)
        temp_dir = f"{output_path}/customers_temp"
        df_customers.coalesce(1).write.mode("overwrite").parquet(temp_dir)
        _extract_parquet_file(temp_dir, f"{output_path}/customers.snappy.parquet", "customers")
        logger.info(f" CUSTOMERS: {count:,} registros guardados")
        
        spark.stop()
        return {"table": "customers", "count": count}
    except Exception as e:
        logger.error(f" Error en flatten_customers_task: {str(e)}")
        raise
    finally:
        if spark:
            try:
                spark.stop()
                logger.info(" Sesión de Spark para CUSTOMERS liberada exitosamente.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")


def flatten_accounts_task(postgres_user, postgres_password, postgres_db, output_path="/opt/airflow/data/EDA"):
    """Task: Extraer y guardar tabla ACCOUNTS (FK: customer_id)"""
    spark = None
    try:
        logger.info(" Task: Flattening ACCOUNTS...")
        spark, bronze_df = _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db)
        
        df_accounts = flatten_accounts(bronze_df)
        write_staging_silver(spark, postgres_user, postgres_password, postgres_db, df_accounts, "accounts")
        count = df_accounts.count()
        
        os.makedirs(output_path, exist_ok=True)
        temp_dir = f"{output_path}/accounts_temp"
        df_accounts.coalesce(1).write.mode("overwrite").parquet(temp_dir)
        _extract_parquet_file(temp_dir, f"{output_path}/accounts.snappy.parquet", "accounts")
        logger.info(f" ACCOUNTS: {count:,} registros guardados")
        
        spark.stop()
        return {"table": "accounts", "count": count}
    except Exception as e:
        logger.error(f" Error en flatten_accounts_task: {str(e)}")
        raise
    finally:
        if spark:
            try:
                spark.stop()
                logger.info(" Sesión de Spark para ACCOUNTS liberada exitosamente.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")

def flatten_transactions_task(postgres_user, postgres_password, postgres_db, output_path="/opt/airflow/data/EDA"):
    """Task: Extraer y guardar tabla TRANSACTIONS (FKs: customer_id, account_id)"""
    spark = None
    try:
        logger.info(" Task: Flattening TRANSACTIONS...")
        spark, bronze_df = _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db)
        
        df_transactions = flatten_transactions(bronze_df)
        write_staging_silver(spark, postgres_user, postgres_password, postgres_db, df_transactions, "transactions")
        count = df_transactions.count()
        
        os.makedirs(output_path, exist_ok=True)
        temp_dir = f"{output_path}/transactions_temp"
        df_transactions.coalesce(1).write.mode("overwrite").parquet(temp_dir)
        _extract_parquet_file(temp_dir, f"{output_path}/transactions.snappy.parquet", "transactions")
        logger.info(f" TRANSACTIONS: {count:,} registros guardados")
        
        spark.stop()
        return {"table": "transactions", "count": count}
    except Exception as e:
        logger.error(f" Error en flatten_transactions_task: {str(e)}")
        raise
    finally:
        if spark:
            try:
                spark.stop()
                logger.info(" Sesión de Spark para TRANSACTIONS liberada exitosamente.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")


def flatten_loans_task(postgres_user, postgres_password, postgres_db, output_path="/opt/airflow/data/EDA"):
    """Task: Extraer y guardar tabla LOANS (FKs: customer_id, account_id)"""
    spark = None
    try:
        logger.info(" Task: Flattening LOANS...")
        spark, bronze_df = _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db)
        
        df_loans = flatten_loans(bronze_df)
        write_staging_silver(spark, postgres_user, postgres_password, postgres_db, df_loans, "loans")
        count = df_loans.count()
        
        
        os.makedirs(output_path, exist_ok=True)
        temp_dir = f"{output_path}/loans_temp"
        df_loans.coalesce(1).write.mode("overwrite").parquet(temp_dir)
        _extract_parquet_file(temp_dir, f"{output_path}/loans.snappy.parquet", "loans")
        logger.info(f" LOANS: {count:,} registros guardados")
        
        spark.stop()
        return {"table": "loans", "count": count}
    except Exception as e:
        logger.error(f" Error en flatten_loans_task: {str(e)}")
        raise
    finally:
        if spark:
            try:
                spark.stop()
                logger.info(" Sesión de Spark para LOANS liberada exitosamente.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")


def flatten_credit_info_task(postgres_user, postgres_password, postgres_db, output_path="/opt/airflow/data/EDA"):
    """Task: Extraer y guardar tabla CREDIT_INFO (FK: customer_id)"""
    spark = None
    try:
        logger.info(" Task: Flattening CREDIT_INFO...")
        spark, bronze_df = _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db)
        
        df_credit_info = flatten_credit_info(bronze_df)
        write_staging_silver(spark, postgres_user, postgres_password, postgres_db, df_credit_info, "credit_info")

        count = df_credit_info.count()
        
        os.makedirs(output_path, exist_ok=True)
        temp_dir = f"{output_path}/credit_info_temp"
        df_credit_info.coalesce(1).write.mode("overwrite").parquet(temp_dir)
        _extract_parquet_file(temp_dir, f"{output_path}/credit_info.snappy.parquet", "credit_info")
        logger.info(f" CREDIT_INFO: {count:,} registros guardados")
        
        spark.stop()
        return {"table": "credit_info", "count": count}
    except Exception as e:
        logger.error(f" Error en flatten_credit_info_task: {str(e)}")
        raise
    finally:
        if spark:
            try:
                spark.stop()
                logger.info(" Sesión de Spark para CREDIT_INFO liberada exitosamente.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")


def flatten_digital_engagement_task(postgres_user, postgres_password, postgres_db, output_path="/opt/airflow/data/EDA"):
    """Task: Extraer y guardar tabla DIGITAL_ENGAGEMENT (FK: customer_id)"""
    spark = None
    try:
        logger.info(" Task: Flattening DIGITAL_ENGAGEMENT...")
        spark, bronze_df = _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db)
        
        df_digital_engagement = flatten_digital_engagement(bronze_df)
        write_staging_silver(spark, postgres_user, postgres_password, postgres_db, df_digital_engagement, "digital_engagement")

        count = df_digital_engagement.count()
        
        os.makedirs(output_path, exist_ok=True)
        temp_dir = f"{output_path}/digital_engagement_temp"
        df_digital_engagement.coalesce(1).write.mode("overwrite").parquet(temp_dir)
        _extract_parquet_file(temp_dir, f"{output_path}/digital_engagement.snappy.parquet", "digital_engagement")
        logger.info(f" DIGITAL_ENGAGEMENT: {count:,} registros guardados")
        
        spark.stop()
        return {"table": "digital_engagement", "count": count}
    except Exception as e:
        logger.error(f" Error en flatten_digital_engagement_task: {str(e)}")
        raise
    finally:
        if spark:
            try:
                spark.stop()
                logger.info(" Sesión de Spark para DIGITAL_ENGAGEMENT liberada exitosamente.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")
