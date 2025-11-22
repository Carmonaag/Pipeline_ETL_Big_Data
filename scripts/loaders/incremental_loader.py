
from pyspark.sql import DataFrame, SparkSession
import logging

logger = logging.getLogger(__name__)

def incremental_load(spark: SparkSession, df: DataFrame, project_id: str, dataset_id: str, table_id: str, merge_keys: list):
    """
    Realiza uma carga incremental (merge/upsert) no BigQuery.

    Args:
        spark (SparkSession): Sessão do Spark.
        df (DataFrame): DataFrame com os novos dados.
        project_id (str): ID do projeto no GCP.
        dataset_id (str): ID do dataset no BigQuery.
        table_id (str): ID da tabela no BigQuery.
        merge_keys (list): Lista de colunas para a condição de merge.
    """
    full_table_name = f"{project_id}.{dataset_id}.{table_id}"
    logger.info(f"Iniciando carga incremental para: {full_table_name}")

    try:
        # Cria uma tabela temporária para os novos dados
        df.createOrReplaceTempView("source_data")

        # Constrói a condição de merge
        merge_condition = " AND ".join([f"target.{key} = source.{key}" for key in merge_keys])

        # Constrói a query de merge
        merge_query = f"""
            MERGE `{full_table_name}` AS target
            USING source_data AS source
            ON {merge_condition}
            WHEN MATCHED THEN
                UPDATE SET { ", ".join([f"target.{col} = source.{col}" for col in df.columns]) }
            WHEN NOT MATCHED THEN
                INSERT ({ ", ".join(df.columns) }) VALUES ({ ", ".join([f"source.{col}" for col in df.columns]) })
        """

        logger.info(f"Executando a query de merge: \n{merge_query}")
        spark.sql(merge_query)
        logger.info("Carga incremental concluída com sucesso.")

    except Exception as e:
        logger.error(f"Erro na carga incremental: {e}")
        raise
