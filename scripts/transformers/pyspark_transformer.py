
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, upper
import logging

logger = logging.getLogger(__name__)

def transform_with_pyspark(df: DataFrame) -> DataFrame:
    """
    Aplica uma transformação de exemplo em um DataFrame PySpark.

    Args:
        df (DataFrame): DataFrame de entrada.

    Returns:
        DataFrame: DataFrame transformado.
    """
    logger.info("Iniciando transformação com PySpark.")
    
    # Exemplo de transformação: converter uma coluna para maiúsculas
    if 'category' in df.columns:
        df_transformed = df.withColumn('category_upper', upper(col('category')))
        logger.info("Coluna 'category' convertida para maiúsculas.")
    else:
        df_transformed = df
        logger.warning("Coluna 'category' não encontrada para transformação.")

    return df_transformed
