import logging
from datetime import datetime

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

# Logger global
logger = setup_logger("qversity")
