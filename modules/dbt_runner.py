import os
import subprocess
import logging
import utils

logger = logging.getLogger(__name__)

basePath_silver = "/opt/airflow/scripts/dbt_silver"

basePath_gold = "/opt/airflow/scripts/dbt_gold"

def load_seed_rates():
    utils.update_seed_rates()
    script_path = "/opt/airflow/scripts/dbt_load_seeds.sh"
    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    logger.info(f"Executing dbt seed loading script: {script_path}")
    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Seed Load Output:\n{result.stdout}")
    if result.returncode != 0:
        logger.error(f"dbt seed load failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt seed load execution script failed: {result.stderr}")
    logger.info("dbt seed loading completed successfully.")

    
def load_dbt_dependencies():
    """
    Executes the dbt deps command to install dependencies for the dbt project.
    """
    script_path = "/opt/airflow/scripts/dbt_deps.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt dependencies script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Deps Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt deps failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt deps execution script failed: {result.stderr}")
    
    logger.info("dbt dependencies installation completed successfully.")

def clean_customers():
    """
    Executes the dbt model to clean and transform the CUSTOMERS data into the silver layer.
    """
    script_path = basePath_silver + "/run_customer.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")

    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
        
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_silver + "/run_customer_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")
    
    logger.info("dbt tests completed successfully.")

    return result.stdout

def clean_accounts():
    
    """
    Executes the dbt model to clean and transform the ACCOUNTS data into the silver layer.
    """

    script_path = basePath_silver + "/run_account.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_silver + "/run_account_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")

    logger.info("dbt tests completed successfully.")

    return result.stdout


def clean_transactions():
    """
    Executes the dbt model to clean and transform the TRANSACTIONS data into the silver layer.
    """

    script_path = basePath_silver + "/run_transactions.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_silver + "/run_transactions_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")

    logger.info("dbt tests completed successfully.")

    return result.stdout

def clean_loans():
    """
    Executes the dbt model to clean and transform the LOANS data into the silver layer.
    """

    script_path = basePath_silver + "/run_loans.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_silver + "/run_loans_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")

    logger.info("dbt tests completed successfully.")

    return result.stdout

def clean_credit_info():
    """
    Executes the dbt model to clean and transform the CREDIT_INFO data into the silver layer.
    """

    script_path = basePath_silver + "/run_credit_info.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_silver + "/run_credit_info_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")

    logger.info("dbt tests completed successfully.")

    return result.stdout

def clean_digital_engagement():
    """
    Executes the dbt model to clean and transform the DIGITAL_ENGAGEMENT data into the silver layer.
    """

    script_path = basePath_silver + "/run_digital_engagement.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_silver + "/run_digital_engagement_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")

    logger.info("dbt tests completed successfully.")

    return result.stdout

def create_gold_executive_overview():
    """
    Executes the dbt model to create the executive overview in the gold layer.
    """

    script_path = basePath_gold + "/run_executive_overview.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_gold + "/run_executive_overview_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")
    
    logger.info("dbt tests completed successfully.")

    return result.stdout

def create_gold_revenue_transactions():
    """
    Executes the dbt model to create the revenue transactions in the gold layer.
    """

    script_path = basePath_gold + "/run_revenue_transactions.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_gold + "/run_revenue_transactions_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")
    
    logger.info("dbt tests completed successfully.")

    return result.stdout

def create_gold_credit_risk():
    """
    Executes the dbt model to create the credit risk in the gold layer.
    """

    script_path = basePath_gold + "/run_credit_risk.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_gold + "/run_credit_risk_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")
    
    logger.info("dbt tests completed successfully.")

    return result.stdout

def create_gold_customer_engagement():
    """
    Executes the dbt model to create the customer engagement in the gold layer.
    """

    script_path = basePath_gold + "/run_customer_engagement.sh"

    if not os.path.isfile(script_path):
        logger.error(f"Script not found: {script_path}")
        raise FileNotFoundError(f"Script not found: {script_path}")
    
    logger.info(f"Executing dbt script: {script_path}")

    result = subprocess.run(["bash", script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Output:\n{result.stdout}")
    
    if result.returncode != 0:
        logger.error(f"dbt pipeline failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt execution script failed: {result.stderr}")
    
    logger.info("dbt runner completed successfully.")

    logger.info("running dbt tests...")

    test_script_path = basePath_gold + "/run_customer_engagement_test.sh"

    if not os.path.isfile(test_script_path):
        logger.error(f"Test script not found: {test_script_path}")
        raise FileNotFoundError(f"Test script not found: {test_script_path}")
    
    result = subprocess.run(["bash", test_script_path], capture_output=True, text=True)

    if result.stdout:
        logger.info(f"dbt Test Output:\n{result.stdout}")

    if result.returncode != 0:
        logger.error(f"dbt tests failed with exit code {result.returncode}") 
        raise RuntimeError(f"dbt test execution script failed: {result.stderr}")
    
    logger.info("dbt tests completed successfully.")

    return result.stdout