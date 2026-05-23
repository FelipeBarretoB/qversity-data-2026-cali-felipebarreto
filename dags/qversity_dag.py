from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.exceptions import AirflowSkipException
import os
import sys



sys.path.insert(0, '/opt/airflow/modules')

from data_loader import (
    download_data_from_url, 
    save_raw_json_to_file, 
    upload_json_to_postgres,
    reset_data
)
from data_transformer import (
    flatten_customers_task,
    flatten_accounts_task,
    flatten_transactions_task,
    flatten_loans_task,
    flatten_credit_info_task,
    flatten_digital_engagement_task
)

from dbt_runner import (
    load_seed_rates,
    clean_customers, 
    clean_accounts, 
    clean_transactions, 
    clean_loans, 
    clean_credit_info, 
    clean_digital_engagement,
    load_dbt_dependencies,
    create_gold_executive_overview,
    create_gold_revenue_transactions,
    create_gold_credit_risk,
    create_gold_customer_engagement
)

# ============ TASK FUNCTIONS ============

def task_reset_data():
    """Task 0: Reset all data (if RESET_DATA=true)
    
    This task:
    1. Truncates the bronze table
    2. Deletes raw JSON files
    3. Deletes EDA Parquet folders
    
    Will be skipped if RESET_DATA is not set to 'true'
    """
    reset_enabled = os.getenv('RESET_DATA', 'false').lower() == 'true'
    
    if not reset_enabled:
        raise AirflowSkipException("RESET_DATA is not enabled (skipped)")
    
    return reset_data(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db')
    )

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
        # If it cannot get XCom (the previous task was skipped), skip as well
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

def task_flatten_customers():
    """Task 4: Flatten CUSTOMERS"""
    return flatten_customers_task(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db'),
        output_path="/opt/airflow/data/EDA"
    )

def task_flatten_accounts():
    """Task 5: Flatten ACCOUNTS (FK: customer_id)"""
    return flatten_accounts_task(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db'),
        output_path="/opt/airflow/data/EDA"
    )

def task_flatten_transactions():
    """Task 6: Flatten TRANSACTIONS (FKs: customer_id, account_id)"""
    return flatten_transactions_task(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db'),
        output_path="/opt/airflow/data/EDA"
    )

def task_flatten_loans():
    """Task 7: Flatten LOANS (FKs: customer_id, account_id)"""
    return flatten_loans_task(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db'),
        output_path="/opt/airflow/data/EDA"
    )

def task_flatten_credit_info():
    """Task 8: Flatten CREDIT_INFO (FK: customer_id)"""
    return flatten_credit_info_task(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db'),
        output_path="/opt/airflow/data/EDA"
    )

def task_flatten_digital_engagement():
    """Task 9: Flatten DIGITAL_ENGAGEMENT (FK: customer_id)"""
    return flatten_digital_engagement_task(
        postgres_user=os.getenv('POSTGRES_USER', 'postgres'),
        postgres_password=os.getenv('POSTGRES_PASSWORD', 'postgres123'),
        postgres_db=os.getenv('POSTGRES_DB', 'airflow_db'),
        output_path="/opt/airflow/data/EDA"
    )

#Silver timeeee

def task_load_seed_rates():
    """Task 10: Update exchange rates seed file for dbt"""
    return load_seed_rates()

def task_load_dbt_dependencies():
    """Task 11: Load dbt dependencies with dbt deps command
    
    This task is separated from the cleaning tasks because it only needs to be run once (to download the dependencies), 
    and it can be run at any time before running the cleaning tasks, since it doesn't depend on the data being in place.
    """
    return load_dbt_dependencies()

def task_clean_customers():
    """Task 12: Clean customers with dbt"""
    return clean_customers()

def task_clean_accounts():
    """Task 13: Clean accounts with dbt"""
    return clean_accounts()

def task_clean_transactions():
    """Task 14: Clean transactions with dbt"""
    return clean_transactions()

def task_clean_loans():
    """Task 15: Clean loans with dbt"""
    return clean_loans()

def task_clean_credit_info():
    """Task 16: Clean credit_info with dbt"""
    return clean_credit_info()

def task_clean_digital_engagement():
    """Task 17: Clean digital_engagement with dbt"""
    return clean_digital_engagement()


#Gold timeeee


def task_create_gold_executive_overview():
    """Task 18: Create gold executive overview with dbt"""
    return create_gold_executive_overview()

def task_create_gold_revenue_transactions():
    """Task 19: Create gold revenue transactions with dbt"""
    return create_gold_revenue_transactions()

def task_create_gold_credit_risk():
    """Task 20: Create gold credit risk with dbt"""
    return create_gold_credit_risk()

def task_create_gold_customer_engagement():
    """Task 21: Create gold customer engagement with dbt"""
    return create_gold_customer_engagement()

# ============ DAG: QVERSITY DATA PIPELINE ============
with DAG(
    'qversity_dag',
    start_date=datetime(2026, 5, 18),
    schedule_interval='@daily',
    catchup=False,
    tags=['data_pipeline'],
) as qversity_dag:
    
    reset_task = PythonOperator(
        task_id='reset_data',
        python_callable=task_reset_data,
        doc='Task 0 (Optional): Reset all data if RESET_DATA=true'
    )
    
    download_task = PythonOperator(
        task_id='download_data',
        python_callable=task_download,
        doc='Task 1: Download data from S3'
    )
    
    save_raw_task = PythonOperator(
        task_id='save_raw_json',
        python_callable=task_save_raw,
        doc='Task 2: Save JSON to file with validations'
    )
    
    upload_db_task = PythonOperator(
        task_id='upload_to_bronze',
        python_callable=task_upload_postgres,
        doc='Task 3: Upload to PostgreSQL bronze'
    )
    
    
    #The following flatten task can be run in parallel since they are independent, but all depend on the upload_db_task
    #I have only tested parallel execution with the LocalExecutor
    #The retries and retry_delay have been added because sometimes the first spark job would instantly fail but all 
    #All others would work fine after retrying, so this is a workaround to avoid having to manually re-run the DAG when this happens

    flatten_customers = PythonOperator(
        task_id='flatten_customers',
        python_callable=task_flatten_customers,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc='Task 4: Flatten CUSTOMERS table'
    )
    
    flatten_accounts = PythonOperator(
        task_id='flatten_accounts',
        python_callable=task_flatten_accounts,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc='Task 5: Flatten ACCOUNTS table (FK: customer_id)'
    )
    
    flatten_transactions = PythonOperator(
        task_id='flatten_transactions',
        python_callable=task_flatten_transactions,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc='Task 6: Flatten TRANSACTIONS table (FKs: customer_id, account_id)'
    )
    
    flatten_loans = PythonOperator(
        task_id='flatten_loans',
        python_callable=task_flatten_loans,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc='Task 7: Flatten LOANS table (FKs: customer_id, account_id)'
    )
    
    flatten_credit_info = PythonOperator(
        task_id='flatten_credit_info',
        python_callable=task_flatten_credit_info,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc='Task 8: Flatten CREDIT_INFO table (FK: customer_id)'
    )
    
    flatten_digital_engagement = PythonOperator(
        task_id='flatten_digital_engagement',
        python_callable=task_flatten_digital_engagement,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc='Task 9: Flatten DIGITAL_ENGAGEMENT table (FK: customer_id)'
    )

    #This task can run whenever, all it does is consume an API and ask for the exchange rates
    #for the currencies defined in .env

    load_seed_rates_task = PythonOperator(
        task_id='load_seed_rates',
        python_callable=task_load_seed_rates,
        doc="Task 10: Update exchange rates seed file for dbt"
    )

    load_dbt_dependencies_task = PythonOperator(
        task_id='load_dbt_dependencies',
        python_callable=task_load_dbt_dependencies,
        retries=2,
        retry_delay=timedelta(seconds=10),
        doc="Task 11: Load dbt dependencies with dbt deps command"
    )

    clean_customers_task = PythonOperator(
        task_id='clean_customers',
        python_callable=task_clean_customers,
        doc='Task 12: Clean customers with dbt'
    )

    clean_accounts_task = PythonOperator(
        task_id='clean_accounts',
        python_callable=task_clean_accounts,
        doc='Task 13: Clean accounts with dbt'
    )

    clean_transactions_task = PythonOperator(
        task_id='clean_transactions',
        python_callable=task_clean_transactions,
        doc="Task 14: Clean transactions with dbt"
    )

    clean_loans_task = PythonOperator(
        task_id='clean_loans',
        python_callable=task_clean_loans,
        doc="Task 15: Clean loans with dbt"
    )

    clean_credit_info_task = PythonOperator(
        task_id='clean_credit_info',
        python_callable=task_clean_credit_info,
        doc="Task 16: Clean credit_info with dbt"
    )

    clean_digital_engagement_task = PythonOperator(
        task_id='clean_digital_engagement',
        python_callable=task_clean_digital_engagement,
        doc="Task 17: Clean digital_engagement with dbt"
    )

    create_gold_executive_overview_task = PythonOperator(
        task_id='create_gold_executive_overview',
        python_callable=task_create_gold_executive_overview,
        doc="Task 18: Create gold executive overview with dbt"
    )

    create_gold_revenue_transactions_task = PythonOperator(
        task_id='create_gold_revenue_transactions',
        python_callable=task_create_gold_revenue_transactions,
        doc="Task 19: Create gold revenue transactions with dbt"
    )

    create_gold_credit_risk_task = PythonOperator(
        task_id='create_gold_credit_risk',
        python_callable=task_create_gold_credit_risk,
        doc="Task 20: Create gold credit risk with dbt"
    )

    create_gold_customer_engagement_task = PythonOperator(
        task_id='create_gold_customer_engagement',
        python_callable=task_create_gold_customer_engagement,
        doc="Task 21: Create gold customer engagement with dbt"
    )


    
    # 1. Initial Linear Flow
    reset_task >> download_task >> save_raw_task >> upload_db_task
    
    # 2. Parallel fan-out for extraction (Bronze -> Silver Raw)
    upload_db_task >> [flatten_customers, flatten_accounts, flatten_transactions, 
                       flatten_loans, flatten_credit_info, flatten_digital_engagement]


    # 3. Preparation of global dbt dependencies and seeds
    [flatten_transactions, flatten_loans, flatten_credit_info, flatten_accounts] >> load_seed_rates_task

    
    load_seed_rates_task >> [clean_accounts_task, clean_loans_task, clean_transactions_task]
    
    load_dbt_dependencies_task >> [clean_customers_task, clean_accounts_task, clean_transactions_task,
                                   clean_loans_task, clean_credit_info_task, clean_digital_engagement_task]
    
    # 4. Clean Orchestration of dbt models (Silver Cleaned Phase)
    # Customers is the foundation; it triggers as soon as its flattening finishes
    flatten_customers >> clean_customers_task 

    # Other dbt models depend on both clean_customers AND their respective flattening task
    [clean_customers_task, flatten_loans] >> clean_loans_task
    [clean_customers_task, flatten_accounts] >> clean_accounts_task
    [clean_customers_task, flatten_credit_info] >> clean_credit_info_task
    [clean_customers_task, flatten_digital_engagement] >> clean_digital_engagement_task
    
    # Transactions depends on clean_accounts (due to foreign keys) and its own flattening task
    [clean_accounts_task, flatten_transactions] >> clean_transactions_task

    # 5. Gold layer orchestration (depends on all cleaning tasks)
    [clean_customers_task, clean_accounts_task, clean_transactions_task, 
     clean_loans_task, clean_credit_info_task, clean_digital_engagement_task] >> create_gold_executive_overview_task
    
    [clean_customers_task, clean_accounts_task, clean_transactions_task, 
     clean_loans_task, clean_credit_info_task, clean_digital_engagement_task] >> create_gold_revenue_transactions_task

    [clean_customers_task, clean_accounts_task, clean_transactions_task, 
     clean_loans_task, clean_credit_info_task, clean_digital_engagement_task] >> create_gold_credit_risk_task

    [clean_customers_task, clean_accounts_task, clean_transactions_task, 
     clean_loans_task, clean_credit_info_task, clean_digital_engagement_task] >> create_gold_customer_engagement_task
    
    

   


