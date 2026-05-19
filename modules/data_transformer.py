import pandas as pd
import json
from sqlalchemy import create_engine, text
import logging

logger = logging.getLogger(__name__)

def read_from_bronze(postgres_url, limit=None):
    """Leer datos JSON de schema bronze"""
    logger.info("📖 Leyendo datos de bronze.raw_fintech_data")
    
    engine = create_engine(postgres_url)
    
    query = "SELECT id, data, load_timestamp FROM bronze.raw_fintech_data"
    if limit:
        query += f" LIMIT {limit}"
    
    df = pd.read_sql(query, engine)
    logger.info(f"✅ {len(df)} registros leídos de bronze")
    
    engine.dispose()
    return df

def save_to_silver(df, postgres_url):
    """Guardar datos transformados en schema silver"""
    logger.info(f"📤 Guardando {len(df)} registros a silver.processed_data")
    
    engine = create_engine(postgres_url)
    
    for _, row in df.iterrows():
        with engine.begin() as connection:
            insert_query = text("""
                INSERT INTO silver.processed_data (data, created_timestamp)
                VALUES (:data, NOW())
            """)
            connection.execute(insert_query, {"data": json.dumps(row.to_dict())})
    
    logger.info(f"✅ Datos guardados en silver.processed_data")
    engine.dispose()

def clean_json_data(df):
    """Limpiar y normalizar datos JSON"""
    logger.info("🧹 Limpiando datos...")
    
    # Eliminar duplicados
    initial_count = len(df)
    df = df.drop_duplicates(subset=['data'])
    logger.info(f"  ├─ Duplicados eliminados: {initial_count - len(df)} registros")
    
    # Remover filas nulas
    df = df.dropna(subset=['data'])
    logger.info(f"  └─ Filas válidas: {len(df)} registros")
    
    return df

def transform_data(postgres_user, postgres_password, postgres_db):
    """Función principal: Transformar datos de bronze a silver"""
    try:
        db_url = f"postgresql://{postgres_user}:{postgres_password}@postgres:5432/{postgres_db}"
        
        # Leer datos de bronze
        df_raw = read_from_bronze(db_url)
        
        if df_raw.empty:
            logger.warning("⚠️  No hay datos para transformar en bronze")
            return False
        
        # Limpiar datos
        df_clean = clean_json_data(df_raw)
        
        # Guardar en silver
        save_to_silver(df_clean, db_url)
        
        logger.info("✅ Transformación completada")
        return True
    except Exception as e:
        logger.error(f"❌ Error en transform_data: {str(e)}")
        raise
