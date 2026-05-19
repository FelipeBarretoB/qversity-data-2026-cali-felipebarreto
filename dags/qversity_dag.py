from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException
import os
import sys

sys.path.insert(0, '/opt/airflow/modules')
from data_loader import download_data_from_url, save_raw_json_to_file, upload_json_to_postgres

# ============ TASK FUNCTIONS ============

def task_download():
    """Task 1: Download data from URL"""
    url = os.getenv('DATA_LINK_URL')
    data = download_data_from_url(url)
    return data

def task_save_raw(ti):
    """Task 2: Save Json file to /data/raw and validate it
    
    If the new data is identical to the last raw saved file, it's discarted
    If the new data has less than 1000 records, it's discarted
    If the data is discarted, raises AirflowSkipException to mark the task as SKIPPED in the UI
    
    Retutns:
    - dictionary with 'filepath', if the file should be uploadeded to Postgres, and the status message
    """
    data = ti.xcom_pull(task_ids='download_data')
    filepath, status = save_raw_json_to_file(data)
    
    if filepath is None:
        # Salta este task (y los siguientes)
        raise AirflowSkipException(f"Skipping: {status}")
    
    return {
        'filepath': filepath,
        'should_upload': True,
        'status': status
    }

def task_upload_postgres(ti):
    """Task 3: Upload JSON data to PostgreSQL
    
    If the previous task was skipped, this one will also be skipped
    """
    try:
        save_result = ti.xcom_pull(task_ids='save_raw_json')
        
        if save_result is None or not save_result.get('should_upload', False):
            raise AirflowSkipException(f"Skipping upload, data discarted")
    except AirflowSkipException:
        raise
    except:
        # Si no puede obtener XCom (task anterior fue skipped), también salta
        raise AirflowSkipException("Skipping upload, data discarted")
    
    # Procede con el upload
    data = ti.xcom_pull(task_ids='download_data')
    upload_json_to_postgres(
        data=data,
        postgres_user=os.getenv('POSTGRES_USER'),
        postgres_password=os.getenv('POSTGRES_PASSWORD'),
        postgres_db=os.getenv('POSTGRES_DB'),
        schema="bronze",
        table="raw_fintech_data"
    )

# ============ DAG: CARGA DE DATOS ============
with DAG(
    'load_data_dag',
    start_date=datetime(2026, 05, 18),
    schedule_interval='@daily',
    catchup=False,
    description='Extract data → Save raw file → Upload to PostgreSQL',
    tags=['data_pipeline'],
) as load_dag:
    
    download_task = PythonOperator(
        task_id='download_data',
        python_callable=task_download
    )
    
    save_raw_task = PythonOperator(
        task_id='save_raw_json',
        python_callable=task_save_raw
    )
    
    upload_db_task = PythonOperator(
        task_id='upload_to_bronze',
        python_callable=task_upload_postgres
    )
    
    download_task >> save_raw_task >> upload_db_task


