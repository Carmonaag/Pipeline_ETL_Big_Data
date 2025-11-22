
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, when
import logging

logger = logging.getLogger(__name__)

def check_null_values(df: DataFrame, columns: list) -> dict:
    """
    Verifica a presença de valores nulos em colunas específicas.

    Args:
        df (DataFrame): DataFrame de entrada.
        columns (list): Lista de colunas para verificar.

    Returns:
        dict: Dicionário com a contagem de nulos por coluna.
    """
    logger.info(f"Verificando valores nulos nas colunas: {columns}")
    null_counts = df.select([count(when(col(c).isNull(), c)).alias(c) for c in columns]).collect()[0].asDict()
    return null_counts

def check_data_types(df: DataFrame, expected_schema: dict) -> dict:
    """
    Verifica se os tipos de dados das colunas correspondem ao esperado.

    Args:
        df (DataFrame): DataFrame de entrada.
        expected_schema (dict): Dicionário com o esquema esperado (ex: {'col1': 'integer', 'col2': 'string'}).

    Returns:
        dict: Dicionário com os resultados da verificação de tipos.
    """
    logger.info("Verificando tipos de dados das colunas.")
    type_check_results = {}
    for column, expected_type in expected_schema.items():
        actual_type = df.schema[column].dataType.simpleString()
        if actual_type != expected_type:
            type_check_results[column] = {'expected': expected_type, 'actual': actual_type}
    return type_check_results
