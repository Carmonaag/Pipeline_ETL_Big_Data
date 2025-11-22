
import pandas as pd
import logging

logger = logging.getLogger(__name__)

def extract_from_csv(file_path: str, output_path: str, delimiter: str = ','):
    """
    Lê dados de um arquivo CSV e salva em outro arquivo CSV.

    Args:
        file_path (str): Caminho do arquivo CSV de entrada.
        output_path (str): Caminho para salvar o arquivo de saída.
        delimiter (str, optional): Delimitador do CSV. Defaults to ','.
    """
    logger.info(f"Iniciando extração do arquivo CSV: {file_path}")
    try:
        df = pd.read_csv(file_path, delimiter=delimiter)
        df.to_csv(output_path, index=False)
        logger.info(f"Arquivo CSV lido e salvo em: {output_path}")
        return output_path
    except FileNotFoundError:
        logger.error(f"Arquivo não encontrado: {file_path}")
        raise
    except Exception as e:
        logger.error(f"Erro ao processar o arquivo CSV: {e}")
        raise
