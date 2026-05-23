import sys
import logging
import os
import shutil
import json
import re
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame as SparkDataFrame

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

# We need this to automatically collect all currency codes so we can later fetch the
# exchange rates.
currencies = set()
CURRENCIES_FILE = "/opt/airflow/data/raw/currencies.json"
CURRENCIES_LOCK_FILE = "/opt/airflow/data/raw/currencies.lock"


def _acquire_currency_lock():
    """Acquire an exclusive lock for currency file operations when available."""
    lock_handle = open(CURRENCIES_LOCK_FILE, "a+")

    try:
        import fcntl

        fcntl.flock(lock_handle.fileno(), fcntl.LOCK_EX)
    except ImportError:
        # Non-POSIX environments will rely on atomic replace only.
        pass

    return lock_handle


def _release_currency_lock(lock_handle):
    """Release the currency file lock."""
    try:
        try:
            import fcntl

            fcntl.flock(lock_handle.fileno(), fcntl.LOCK_UN)
        except ImportError:
            pass
    finally:
        lock_handle.close()


def _persist_currencies():
    """Persist collected currency codes so other Airflow tasks can read them."""
    lock_handle = None
    try:
        lock_handle = _acquire_currency_lock()
        os.makedirs(os.path.dirname(CURRENCIES_FILE), exist_ok=True)
        current_values = _load_currencies_from_disk()
        merged_values = sorted(current_values.union(currencies))

        temp_file = f"{CURRENCIES_FILE}.tmp"
        with open(temp_file, "w", encoding="utf-8") as file:
            json.dump(merged_values, file)

        os.replace(temp_file, CURRENCIES_FILE)
        currencies.update(merged_values)
    except Exception as exc:
        logger.warning(f"Could not persist currency codes to disk: {exc}")
    finally:
        if lock_handle:
            _release_currency_lock(lock_handle)


def _load_currencies_from_disk():
    """Load currency codes from the shared file if it exists."""
    if not os.path.exists(CURRENCIES_FILE):
        return set()

    try:
        with open(CURRENCIES_FILE, "r", encoding="utf-8") as file:
            values = json.load(file)

        if isinstance(values, list):
            return {str(value).strip().upper() for value in values if str(value).strip()}
    except Exception as exc:
        logger.warning(f"Could not read currency codes from disk: {exc}")

    return set()

def _extract_parquet_file(temp_dir, final_path, table_name):
    """Extracts the single .snappy.parquet file from the temp directory and moves it to the final path.
    
    Args:
        temp_dir: folder where PySpark wrote the parquet
        final_path: final path of the file (e.g., /opt/airflow/data/EDA/customers.snappy.parquet)
        table_name: name of the table (for logging)
    """
    try:
        # Search for the .snappy.parquet file in the temp folder
        found = False
        for file in os.listdir(temp_dir):
            if file.endswith('.snappy.parquet'):
                src = os.path.join(temp_dir, file)
                shutil.move(src, final_path)
                found = True
                break
        
        if not found:
            raise FileNotFoundError(f"No .snappy.parquet file found in {temp_dir}")
        
        # Remove temporary folder
        shutil.rmtree(temp_dir)
        logger.info(f" File extracted: {final_path}")
    except Exception as e:
        logger.error(f" Error extracting parquet file for {table_name}: {str(e)}")
        raise


def _init_spark_and_bronze_data(postgres_user, postgres_password, postgres_db):
    """
    Start Spark session and read bronze data from PostgreSQL. This is a shared initialization step for all flattening tasks to avoid redundant connections and reads.
    returns a tuple of (spark_session, bronze_dataframe) that can be used by the individual flattening tasks.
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
                logger.info(" Spark session for CUSTOMERS released successfully.")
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
        clean_and_add_currency_code(df_accounts, "currency")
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
                logger.info(" Spark session for ACCOUNTS released successfully.")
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
        clean_and_add_currency_code(df_transactions, "currency")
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
                logger.info(" Spark session for TRANSACTIONS released successfully.")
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
        clean_and_add_currency_code(df_loans, "currency")
        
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
                logger.info(" Spark session for LOANS released successfully.")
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
        clean_and_add_currency_code(df_credit_info, "currency")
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
                logger.info(" Spark session for CREDIT_INFO released successfully.")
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
                logger.info(" Spark session for DIGITAL_ENGAGEMENT released successfully.")
            except Exception as stop_error:
                logger.warning(f" No se pudo cerrar Spark limpiamente: {str(stop_error)}")

def clean_and_add_currency_code(df, column_name):
    """
    Cleans the currency code in a specified column and adds the
    3-letter uppercase ISO-like code to the `currencies` set.
    Removes any digits or characters that are not uppercase letters A-Z.
    """
    # Support both pandas DataFrame and PySpark DataFrame.
    iterable = []
    # Try pandas-like access first
    try:
        # pandas DataFrame support
        currencie_codes = df[column_name].fillna('').astype(str)
        iterable = list(currencie_codes)
    except Exception:
        # Fallback to PySpark DataFrame handling
        try:
            

            if isinstance(df, SparkDataFrame):
                # Use distinct to limit collected values
                rows = df.select(column_name).distinct().collect()
                iterable = [row[0] if row and len(row) > 0 else '' for row in rows]
            else:
                # As a last resort, attempt to iterate over the column (may fail)
                currencie_codes = df[column_name]
                for val in currencie_codes:
                    iterable.append(str(val) if val is not None else '')
        except Exception:
            iterable = []

    for code in iterable:
        # Normalize to string and trim whitespace
        if code is None:
            continue
        code = str(code).strip()
        # Uppercase and remove any character that is not A-Z
        code = re.sub(r'[^A-Z]', '', code.upper())

        if code and len(code) >= 3:
            currencies.add(code[:3])

    _persist_currencies()
    

def get_currencies():
    """Returns the set of currency codes found in the tables."""
    disk_currencies = _load_currencies_from_disk()

    if disk_currencies:
        logger.info(f"Current collected currency codes loaded from disk: {disk_currencies}")
        currencies.update(disk_currencies)
    else:
        logger.info(f"Current collected currency codes in memory: {currencies}")

    env_currencies = os.getenv("TARGET_CURRENCIES", "")
    if not currencies and env_currencies:
        env_values = {value.strip().upper() for value in env_currencies.split(",") if value.strip()}
        logger.info(f"Fallback currency codes loaded from TARGET_CURRENCIES: {env_values}")
        currencies.update(env_values)

    return currencies