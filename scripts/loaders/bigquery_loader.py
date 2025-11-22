
from pyspark.sql import DataFrame
import logging

logger = logging.getLogger(__name__)

def load_to_bigquery(df: DataFrame, project_id: str, dataset_id: str, table_id: str, temp_gcs_bucket: str, mode: str = 'append'):
    """
    Carrega um DataFrame do PySpark no Google BigQuery.

    Args:
        df (DataFrame): DataFrame a ser carregado.
        project_id (str): ID do projeto no GCP.
        dataset_id (str): ID do dataset no BigQuery.
        table_id (str): ID da tabela no BigQuery.
        temp_gcs_bucket (str): Bucket do GCS para dados temporários.
        mode (str, optional): Modo de escrita ('append' ou 'overwrite'). Defaults to 'append'.
    """
    logger.info(f"Iniciando carga para o BigQuery: {project_id}.{dataset_id}.{table_id}")
    try:
        df.write.format('bigquery') \
            .option('table', f'{project_id}.{dataset_id}.{table_id}') \
            .option("temporaryGcsBucket", temp_gcs_bucket) \
            .mode(mode) \
            .save()
        logger.info("Carga para o BigQuery concluída com sucesso.")
    except Exception as e:
        logger.error(f"Erro ao carregar dados para o BigQuery: {e}")
        raise
