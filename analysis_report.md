# Relatório de Análise do Projeto ETL

## Resumo
O projeto apresenta uma estrutura sólida e bem organizada, mas contém erros críticos de configuração que impedirão sua execução imediata, além de inconsistências de versão e oportunidades de melhoria na arquitetura para garantir escalabilidade.

## 🔴 Erros Críticos (Impedem a execução)

1.  **Caminho Absoluto Hardcoded no DAG**
    -   **Arquivo:** `dags/etl_pipeline_dag.py` (Linha 17)
    -   **Problema:** O código tenta abrir o arquivo de configuração usando um caminho absoluto do seu ambiente local (`/home/imortus/...`).
    -   **Impacto:** O DAG falhará imediatamente ao rodar dentro do container Docker, pois esse caminho não existe lá. O caminho correto no container seria `/opt/airflow/dags/config/pipeline_config.yaml`.
    -   **Solução:** Usar caminhos relativos baseados na variável `AIRFLOW_HOME` ou caminhos relativos ao arquivo do DAG.

2.  **Inconsistência de Versões**
    -   **Arquivos:** `requirements.txt` vs `docker-compose.yml` vs `README.md`
    -   **Problema:**
        -   `requirements.txt` especifica `apache-airflow==3.1.1` (versão inexistente ou instável).
        -   `docker-compose.yml` usa a imagem `apache/airflow:2.7.3-python3.11`.
        -   `README.md` menciona Airflow 2.7.
    -   **Impacto:** Tentar instalar as dependências localmente falhará. Ambientes diferentes (local vs docker) terão comportamentos distintos.
    -   **Solução:** Ajustar `requirements.txt` para `apache-airflow==2.7.3`.

## ⚠️ Problemas de Arquitetura e Boas Práticas

3.  **Execução do Spark dentro do Worker do Airflow**
    -   **Arquivo:** `dags/etl_pipeline_dag.py`
    -   **Problema:** O DAG cria uma `SparkSession` dentro de um `PythonOperator`.
    -   **Impacto:** Isso consome muitos recursos (CPU/RAM) do worker do Airflow. Se o volume de dados crescer, o worker pode travar (OOM Kill), derrubando outras tarefas.
    -   **Solução:** Usar `SparkSubmitOperator` para submeter o job para um cluster Spark externo ou garantir recursos dedicados. Para este projeto demo, é aceitável, mas deve ser documentado como limitação.

4.  **Troca de Dados via Sistema de Arquivos Local (`/tmp`)**
    -   **Arquivo:** `dags/etl_pipeline_dag.py`
    -   **Problema:** As tarefas trocam dados salvando arquivos em `/tmp` e passando o caminho via XCom.
    -   **Impacto:** Funciona em Docker local (single node), mas falhará em produção se houver múltiplos workers (Kubernetes/Celery em nós diferentes), pois `/tmp` não é compartilhado.
    -   **Solução:** Usar um bucket S3/GCS/MinIO ou um volume persistente compartilhado montado em todos os workers.

5.  **Importação de Módulos (`scripts`)**
    -   **Problema:** O DAG importa de `scripts.extractors...`.
    -   **Impacto:** O diretório `scripts` precisa estar no `PYTHONPATH` do container Airflow. O `docker-compose.yml` monta o volume, mas é necessário garantir que o Airflow reconheça esse diretório como pacote.

## 💡 Oportunidades de Melhoria no Código

6.  **Extração de API sem Paginação**
    -   **Arquivo:** `scripts/extractors/api_extractor.py`
    -   **Problema:** O código faz um único `requests.get`. Se a API tiver paginação, apenas a primeira página será extraída.
    -   **Melhoria:** Implementar lógica de paginação (loop while next_page exists).

7.  **Segurança no Docker Compose**
    -   **Arquivo:** `docker-compose.yml`
    -   **Problema:** `AIRFLOW__CORE__FERNET_KEY` é gerada dinamicamente com `python -c ...`.
    -   **Impacto:** Se os containers forem recriados, a chave muda, tornando logs antigos ilegíveis e quebrando conexões salvas criptografadas.
    -   **Melhoria:** Definir uma chave fixa no arquivo `.env`.

## ✅ Plano de Ação Sugerido

1.  Corrigir o caminho do arquivo de configuração no DAG.
2.  Corrigir as versões no `requirements.txt`.
3.  Adicionar variáveis de ambiente para configuração de caminhos.
4.  (Opcional) Implementar paginação na extração de API.
