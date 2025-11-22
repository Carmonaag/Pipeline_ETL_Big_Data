
import requests
import json
import logging

logger = logging.getLogger(__name__)

def extract_from_api(api_url: str, output_path: str, params: dict = None):
    """
    Extrai dados de uma API e salva em um arquivo JSON.

    Args:
        api_url (str): URL da API.
        output_path (str): Caminho para salvar o arquivo de saída.
        params (dict, optional): Parâmetros da requisição. Defaults to None.
    """
    logger.info(f"Iniciando extração da API: {api_url}")
    all_data = []
    page = 1
    
    while True:
        try:
            current_params = params.copy() if params else {}
            current_params['page'] = page
            
            response = requests.get(api_url, params=current_params, timeout=30)
            response.raise_for_status()
            
            page_data = response.json()
            if not page_data: # Critério de parada simples: lista vazia
                break
                
            if isinstance(page_data, list):
                all_data.extend(page_data)
            elif isinstance(page_data, dict) and 'results' in page_data:
                all_data.extend(page_data['results'])
            else:
                all_data.append(page_data)
                break # Se não for lista nem tiver results, assume que não tem paginação
                
            page += 1
            
            # Limite de segurança para evitar loops infinitos em testes
            if page > 100: 
                logger.warning("Limite de páginas atingido (100).")
                break
                
        except Exception as e:
            logger.error(f"Erro na página {page}: {e}")
            raise

    with open(output_path, 'w', encoding='utf-8') as f:
        json.dump(all_data, f, ensure_ascii=False, indent=4)

    logger.info(f"Dados extraídos com sucesso ({len(all_data)} registros) e salvos em: {output_path}")
    return output_path

