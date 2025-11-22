
import pandas as pd
from sqlalchemy import create_engine
import logging

logger = logging.getLogger(__name__)

def extract_from_sql(connection_string: str, query: str, output_path: str):
    """
    Extrai dados de um banco de dados SQL usando uma query.

    Args:
        connection_string (str): String de conexão com o banco de dados.
        query (str): Query SQL para extrair os dados.
        output_path (str): Caminho para salvar o arquivo de saída (CSV).
    """
    logger.info(f"Iniciando extração do banco de dados com a query: {query}")
    try:
        engine = create_engine(connection_string)
        with engine.connect() as connection:
            df = pd.read_sql(query, connection)
        
        df.to_csv(output_path, index=False)
        logger.info(f"Dados extraídos com sucesso e salvos em: {output_path}")
        return output_path
    except Exception as e:
        logger.error(f"Erro ao extrair dados do banco de dados: {e}")
        raise
