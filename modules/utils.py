import logging
from datetime import datetime
import csv
import requests
import os


def setup_logger(name, level=logging.INFO):
    """Configurar logger para módulos"""
    logger = logging.getLogger(name)
    logger.setLevel(level)
    
    # Handler para consola
    handler = logging.StreamHandler()
    formatter = logging.Formatter(
        f"[%(asctime)s] [%(name)s] [%(levelname)s] %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S"
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    
    return logger

def get_timestamp():
    """Obtener timestamp actual"""
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")

def get_date_partition():
    """Obtener fecha para particiones (YYYY-MM-DD)"""
    return datetime.now().strftime("%Y-%m-%d")

def validate_env_vars(required_vars):
    """Validar que existan variables de entorno requeridas"""
    import os
    missing = [var for var in required_vars if not os.getenv(var)]
    
    if missing:
        raise ValueError(f"Variables de entorno faltantes: {', '.join(missing)}")
    
    return True

def update_seed_rates():
    csv_path = "/opt/airflow/dbt/data/exchange_rates.csv"
    
    # Extract target currencies from the container's environment configuration
    env_currencies = os.getenv("TARGET_CURRENCIES", "USD") 
    currencies = [curr.strip().upper() for curr in env_currencies.split(",") if curr.strip()]
    
    logger.info("=== Fetching Exchange Rates via Individual Iteration ===")
    logger.info(f"-> Selected target tracking currencies: {currencies}")
    
    # Dictionary to temporarily collect verified conversion factors
    resolved_rates = {}
    
    for currency in currencies:
        # 1. Skip network connectivity overhead for the base reference currency
        if currency == "USD":
            resolved_rates["USD"] = 1.000000
            logger.info("-> Currency: USD | Rate to USD: 1.000000 (Base Definition)")
            continue
            
        # 2. Build the targeted endpoint URL dynamically for foreign currencies
        url = f"https://api.frankfurter.dev/v2/rate/USD/{currency}"
        
        try:
            response = requests.get(url, timeout=10)
            
            # Verify HTTP codes and JSON payloads explicitly before downstream parsing
            if response.status_code == 200 and "application/json" in response.headers.get("Content-Type", ""):
                data = response.json()
                # Extract the numeric metric returned by the API (e.g., 3714.28)
                api_rate = data.get("rate")
                
                if api_rate and float(api_rate) > 0:
                    # Invert the rate (1 / API_RATE) to determine the dollar value of 1 foreign unit
                    resolved_rates[currency] = 1.0 / float(api_rate)
                    logger.info(f"-> Currency: {currency} | API Rate: {api_rate} | Rate to USD: {resolved_rates[currency]:.6f}")
                else:
                    logger.warning(f"Invalid or missing numeric conversion rate parameter for {currency}")
            else:
                logger.warning(f"API endpoint returned anomalous payload parameters for {currency} (Status: {response.status_code})")
                
        except requests.exceptions.RequestException as e:
            logger.warning(f"Network connectivity failed while fetching parameters for {currency}: {e}")
            
    # 3. Output payload serialization into the designated dbt target seed folder
    try:
        os.makedirs(os.path.dirname(csv_path), exist_ok=True)
        
        with open(csv_path, mode="w", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)
            writer.writerow(["currency_code", "exchange_rate_to_usd"])
            
            for currency in currencies:
                # If the network call succeeded, write the live value; else activate standard fallback parameters
                if currency in resolved_rates:
                    writer.writerow([currency, f"{resolved_rates[currency]:.6f}"])
                else:
                    # Hardcoded safe parameters to prevent pipeline data corruption during outages
                    defaults = {"USD": 1.000000, "EUR": 1.085000, "COP": 0.000260, "MXN": 0.059000}
                    fallback_value = defaults.get(currency, 1.000000)
                    writer.writerow([currency, f"{fallback_value:.6f}"])
                    logger.warning(f"ALERT: Fallback parameters injected for unresolved currency node: {currency} ({fallback_value:.6f})")
                    
        logger.info(f"=== CSV Seed Data Synchronized Successfully at {csv_path} ===")
        
    except Exception as e:
        logger.error(f"CRITICAL ERROR: Failed to write output seed asset to filesystem: {e}")
        raise


# Logger global
logger = setup_logger("qversity")
