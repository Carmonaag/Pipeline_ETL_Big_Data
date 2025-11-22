
import logging
import sys

def get_logger(name: str, level: int = logging.INFO) -> logging.Logger:
    """
    Configura e retorna um logger.

    Args:
        name (str): Nome do logger.
        level (int, optional): Nível de logging. Defaults to logging.INFO.

    Returns:
        logging.Logger: Objeto logger configurado.
    """
    logger = logging.getLogger(name)
    logger.setLevel(level)

    # Evita adicionar múltiplos handlers se o logger já tiver
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        handler.setFormatter(formatter)
        logger.addHandler(handler)

    return logger
