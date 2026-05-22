import pandas as pd
import requests
from sqlalchemy import create_engine, text
import logging
import json
import os
from datetime import datetime
import hashlib

logger = logging.getLogger(__name__)

def download_data_from_url(data_link_url):
    """
    Task 1: Download JSON from URL
    Returns the data for use in the next task
    """
    logger.info(f"Downloading data from: {data_link_url}")
    try:
        response = requests.get(data_link_url, timeout=30)
        response.raise_for_status()
        data = response.json()
        logger.info(f"Download completed: {len(data) if isinstance(data, list) else 1} records")
        return data
    except Exception as e:
        logger.error(f"Error downloading data: {str(e)}")
        raise

def get_latest_raw_file(output_dir="/opt/airflow/data/raw"):
    """
    Gets the path to the most recent JSON file in the directory
    Returns None if no files are found
    """
    try:
        if not os.path.exists(output_dir):
            logger.info(f"Directory {output_dir} does not exist yet")
            return None
        
        json_files = [f for f in os.listdir(output_dir) if f.startswith('fintech_data_') and f.endswith('.json')]
        
        if not json_files:
            logger.info(f"There are no JSON files in {output_dir}")
            return None
        
        # Ordena por fecha y retorna el más reciente
        latest_file = sorted(json_files)[-1]
        filepath = os.path.join(output_dir, latest_file)
        logger.info(f"Most recent file found: {latest_file}")
        return filepath
    except Exception as e:
        logger.warning(f"Error obtaining previous file: {str(e)}")
        return None

def get_normalized_json_hash(data):
    """
    Calculates the MD5 hash of the normalized JSON content (without spaces or indentation)
    This way it compares only the content, not the formatting
    """
    try:
        # Serializa sin espacios (separators compactos)
        normalized_json = json.dumps(data, separators=(',', ':'), sort_keys=True)
        hash_md5 = hashlib.md5(normalized_json.encode()).hexdigest()
        return hash_md5
    except Exception as e:
        logger.error(f"Error calculating normalized hash: {str(e)}")
        return None

def validate_data(data):
    """
    Validates if the downloaded data has at least 1000 records
    Returns (is_valid: bool, message: str)
    """
    try:
        record_count = len(data) if isinstance(data, list) else 1
        
        if record_count < 1000:
            logger.warning(f"The downloaded data has {record_count} records (required: >= 1000)")
            return False, f"Insufficient records: {record_count} < 1000"
        
        logger.info(f"Quantity validation: {record_count} records >= 1000")
        return True, f"{record_count} valid records"
    except Exception as e:
        logger.error(f"Error validating data: {str(e)}")
        return False, str(e)

def compare_with_latest(data, output_dir="/opt/airflow/data/raw"):
    """
    Compares the downloaded data (JSON content) with the most recent file
    Uses normalized JSON to ignore indentation and spaces
    
    Returns (are_identical: bool, message: str, latest_filepath: str or None)
    """
    try:
        latest_filepath = get_latest_raw_file(output_dir)
        
        if latest_filepath is None:
            logger.info("There is no previous file to compare with (first run)")
            return False, "First download (no comparison)", None
        
        # Lee el archivo anterior y calcula hash normalizado
        try:
            with open(latest_filepath, 'r') as f:
                latest_data = json.load(f)
            latest_hash = get_normalized_json_hash(latest_data)
        except Exception as e:
            logger.warning(f"Error reading previous file: {str(e)}")
            return False, "Error reading previous file", None
        
        # Calcula hash normalizado de los nuevos datos
        new_hash = get_normalized_json_hash(data)
        
        if new_hash == latest_hash:
            logger.warning(f"Downloaded data is IDENTICAL to {os.path.basename(latest_filepath)}")
            logger.warning(f"   Hash (content): {new_hash}")
            return True, "Identical data (will not be processed)", latest_filepath
        
        logger.info(f"Downloaded data is DIFFERENT from the previous file")
        logger.info(f"   Previous hash: {latest_hash}")
        logger.info(f"   New hash:    {new_hash}")
        return False, "Different data (will be processed)", latest_filepath
    except Exception as e:
        logger.error(f"❌ Error in comparison: {str(e)}")
        return False, str(e), None


def save_raw_json_to_file(data, output_dir="/opt/airflow/data/raw"):
    """
    Task 2: Save json file with timestamp
    
    Validations:
    - If the data has less than 1000 records, it will be discarded
    - If it is identical to the previous file, it will be discarded
    
    Returns (filepath: str or None, status: str)
    """
    try:
        os.makedirs(output_dir, exist_ok=True)
        
        # Validación 1: Verificar cantidad de registros
        is_valid, validation_msg = validate_data(data)
        if not is_valid:
            logger.error(f"{validation_msg} - Data saving aborted")
            return None, validation_msg
        
        # Validación 2: Comparar con archivo anterior
        are_identical, comparison_msg, _ = compare_with_latest(data, output_dir)
        if are_identical:
            logger.error(f"{comparison_msg} - Data saving aborted")
            return None, comparison_msg
        
        # Si pasan todas las validaciones, guarda el archivo
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"fintech_data_{timestamp}.json"
        filepath = os.path.join(output_dir, filename)
        
        with open(filepath, 'w') as f:
            json.dump(data, f, indent=2)
        
        logger.info(f"JSON saved in: {filepath}")
        logger.info(f"Records saved: {len(data) if isinstance(data, list) else 1}")
        return filepath, "File saved successfully"
    except Exception as e:
        logger.error(f"❌ Error saving JSON: {str(e)}")
        raise

def upload_json_to_postgres(data, postgres_user, postgres_password, postgres_db, schema="bronze", table="raw_fintech_data"):
    """
    Task 3: Upload JSON as JSONB to PostgreSQL
    """
    try:
        db_url = f"postgresql://{postgres_user}:{postgres_password}@postgres:5432/{postgres_db}"
        logger.info(f"Connecting to PostgreSQL: {postgres_db}")
        
        engine = create_engine(db_url)
        
        # Si data es una lista, procesa cada registro
        if isinstance(data, list):
            records_count = 0
            for record in data:
                with engine.begin() as connection:
                    insert_query = text(f"""
                        INSERT INTO {schema}.{table} (data, load_timestamp)
                        VALUES (:data, NOW())
                    """)
                    connection.execute(insert_query, {"data": json.dumps(record)})
                    records_count += 1
            logger.info(f"{records_count} records inserted into {schema}.{table}")
        else:
            # Si es un objeto único
            with engine.begin() as connection:
                insert_query = text(f"""
                    INSERT INTO {schema}.{table} (data, load_timestamp)
                    VALUES (:data, NOW())
                """)
                connection.execute(insert_query, {"data": json.dumps(data)})
            logger.info(f"1 record inserted into {schema}.{table}")
        
        engine.dispose()
        return True
    except Exception as e:
        logger.error(f"Error uploading to PostgreSQL: {str(e)}")
        raise


def reset_data(postgres_user, postgres_password, postgres_db, raw_dir="/opt/airflow/data/raw", eda_dir="/opt/airflow/data/EDA"):
    """
    Reset: Truncate bronze table and delete previous files
    
    This function:
    1. Truncates the bronze.raw_fintech_data table
    2. Deletes all JSON files in /opt/airflow/data/raw
    3. Deletes all Parquet folders in /opt/airflow/data/EDA
    """
    try:
        logger.info("🔄 RESET: Starting data reset...")
        
        # 1. Truncate bronze table
        db_url = f"postgresql://{postgres_user}:{postgres_password}@postgres:5432/{postgres_db}"
        engine = create_engine(db_url)
        
        with engine.begin() as connection:
            truncate_query = text("TRUNCATE TABLE bronze.raw_fintech_data;")
            connection.execute(truncate_query)
        logger.info("✓ Truncated: bronze.raw_fintech_data")
        
        # 2. Delete raw JSON files
        if os.path.exists(raw_dir):
            json_files = [f for f in os.listdir(raw_dir) if f.endswith('.json')]
            for f in json_files:
                filepath = os.path.join(raw_dir, f)
                os.remove(filepath)
                logger.info(f"✓ Deleted: {filepath}")
        else:
            logger.info(f"ℹ Directory does not exist: {raw_dir}")
        
        # 3. Delete EDA Parquet folders
        if os.path.exists(eda_dir):
            parquet_dirs = [d for d in os.listdir(eda_dir) if os.path.isdir(os.path.join(eda_dir, d))]
            for d in parquet_dirs:
                dirpath = os.path.join(eda_dir, d)
                import shutil
                shutil.rmtree(dirpath)
                logger.info(f"✓ Deleted: {dirpath}")
        else:
            logger.info(f"ℹ Directory does not exist: {eda_dir}")
        
        engine.dispose()
        logger.info("✅ RESET: Data reset completed successfully")
        return {"status": "SUCCESS", "message": "Data reset completed"}
    except Exception as e:
        logger.error(f"❌ Error during reset: {str(e)}")
        raise

