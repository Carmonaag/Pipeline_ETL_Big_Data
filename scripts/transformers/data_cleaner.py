
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, mean
import logging

logger = logging.getLogger(__name__)

def remove_duplicates(df: DataFrame, subset: list) -> DataFrame:
    """
    Remove registros duplicados de um DataFrame.

    Args:
        df (DataFrame): DataFrame de entrada.
        subset (list): Lista de colunas para considerar na remoção de duplicatas.

    Returns:
        DataFrame: DataFrame sem duplicatas.
    """
    logger.info(f"Removendo duplicatas com base em: {subset}")
    return df.dropDuplicates(subset)

def handle_missing_values(df: DataFrame, strategy: str = 'drop') -> DataFrame:
    """
    Lida com valores ausentes em um DataFrame.

    Args:
        df (DataFrame): DataFrame de entrada.
        strategy (str, optional): Estratégia para lidar com valores ausentes ('drop' ou 'fill'). Defaults to 'drop'.

    Returns:
        DataFrame: DataFrame com valores ausentes tratados.
    """
    logger.info(f"Lidando com valores ausentes usando a estratégia: {strategy}")
    if strategy == 'drop':
        return df.na.drop()
    elif strategy == 'fill':
        # Preenche com a média para colunas numéricas e 'missing' para outras
        for column in df.columns:
            if df.schema[column].dataType in ('IntegerType', 'DoubleType', 'LongType', 'FloatType'):
                mean_value = df.select(mean(col(column))).first()[0]
                df = df.na.fill({column: mean_value})
            elif df.schema[column].dataType == 'StringType':
                df = df.na.fill({column: 'missing'})
        return df
    else:
        logger.warning(f"Estratégia desconhecida: {strategy}. Retornando DataFrame original.")
        return df
