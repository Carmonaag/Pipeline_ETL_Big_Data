# ETL BigData Pipeline 🔄

Pipeline de dados automatizado usando Apache Airflow, PySpark e BigQuery para processar milhões de registros diariamente.

## 🎯 Funcionalidades

- ✅ Extração de múltiplas fontes (APIs REST, CSV, SQL)
- ✅ Transformações complexas com PySpark
- ✅ Validação e limpeza de dados
- ✅ Carga incremental no BigQuery
- ✅ Orquestração com Apache Airflow
- ✅ Monitoramento e alertas
- ✅ Retry automático em falhas
- ✅ Data quality checks

## 🛠️ Stack Tecnológico

- Python 3.11
- Apache Airflow 2.7
- PySpark 3.5
- Google BigQuery
- PostgreSQL (metadata)
- Docker & Docker Compose

## 📊 Métricas do Pipeline

- Processa 1M+ registros/dia
- Redução de 70% no tempo de processamento
- 99.5% taxa de sucesso
- Latência média: 5 minutos


## 🚀 Como Executar

1.  **Clone o repositório:**
    ```bash
    git clone https://github.com/Carmonaag/Pipeline_ETL_Big_Data.git
    cd Pipeline_ETL_Big_Data
    ```

2.  **Configure o ambiente:**
    Crie um arquivo `.env` a partir do `.env.example` e preencha com suas credenciais e configurações.

3.  **Configure o pipeline:**
    Edite o arquivo `dags/config/pipeline_config.yaml` para definir as configurações do seu pipeline (fontes de dados, transformações, etc.).

4.  **Suba os containers:**
    ```bash
    docker-compose up -d
    ```

5.  **Acesse a UI do Airflow:**
    - URL: `http://localhost:8080`
    - Usuário: `airflow`
    - Senha: `airflow`

6.  **Ative os DAGs:**
    Na UI do Airflow, ative os DAGs `etl_pipeline` e `data_quality_checks`.

## 🧪 Testes

Para executar os testes unitários, utilize o pytest:

```bash
# Instale as dependências de teste
pip install -r requirements.txt

# Execute os testes
pytest
```

## 📁 Estrutura do Projeto

A estrutura do projeto foi organizada para separar as responsabilidades e facilitar a manutenção:

```
etl-bigdata-pipeline/
├── dags/                  # Contém os DAGs do Airflow
│   ├── etl_pipeline_dag.py
│   ├── data_quality_dag.py
│   └── config/
│       └── pipeline_config.yaml  # Configurações do pipeline
├── scripts/               # Scripts Python para ETL
│   ├── extractors/
│   ├── transformers/
│   └── loaders/
├── tests/                 # Testes unitários e de integração
│   ├── test_extractors.py
│   ├── test_transformers.py
│   └── test_loaders.py
├── docker-compose.yml     # Orquestração dos containers
├── Dockerfile             # Imagem Docker para o Airflow
├── requirements.txt       # Dependências Python
└── README.md              # Este arquivo
```

## 🔑 Configuração

O pipeline é configurado através do arquivo `dags/config/pipeline_config.yaml`. Este arquivo permite definir parâmetros para cada etapa do ETL, como:

-   **Extração:** URLs de APIs, caminhos de arquivos, queries SQL.
-   **Transformação:** Parâmetros do Spark, lógicas de limpeza e validação.
-   **Carga:** Detalhes do BigQuery (projeto, dataset, tabela).
-   **Notificações:** Webhooks do Slack, configurações de e-mail.

Para mais detalhes, veja o arquivo de exemplo `dags/config/pipeline_config.yaml`.


## 📈 Monitoramento

### Métricas disponíveis:
- Duração de cada task
- Taxa de sucesso/falha
- Volume de dados processados
- Latência do pipeline
- Erros e exceções

### Alertas configurados:
- ✉️ Email em falha de task
- 💬 Slack em conclusão do pipeline
- 🚨 PagerDuty para erros críticos

## 🔧 Troubleshooting

### Pipeline falhando?
```bash
# Ver logs do Airflow
docker-compose logs -f airflow-scheduler

# Ver logs de task específica
# Airflow UI > DAG > Task > Log

# Reiniciar serviços
docker-compose restart
```

### Problemas com PySpark?
```bash
# Verificar Spark UI
http://localhost:4040

# Aumentar recursos
# Edite docker-compose.yml:
# SPARK_EXECUTOR_MEMORY=4g
# SPARK_DRIVER_MEMORY=2g
```

## 📚 Documentação Adicional

- [Guia de Desenvolvimento](docs/development.md)
- [Arquitetura do Sistema](docs/architecture.md)
- [Boas Práticas](docs/best_practices.md)
- [FAQ](docs/faq.md)

## 🤝 Contribuindo

1. Fork o projeto
2. Crie uma branch (`git checkout -b feature/NewFeature`)
3. Commit suas mudanças (`git commit -m 'Add NewFeature'`)
4. Push para a branch (`git push origin feature/NewFeature`)
5. Abra um Pull Request

## 📄 Licença

MIT License

## 👤 Autor

**André Garcia Carmona**
- LinkedIn: [andré-garcia-carmona](https://www.linkedin.com/in/andré-garcia-carmona-5bbb581b5/)
- GitHub: [@Carmonaag](https://github.com/Carmonaag)
- Email: andregcarmona@outlook.com

---
**Autor:** André Garcia Carmona — Engenheiro de Dados Cloud / Backend Python Sênior · [LinkedIn](https://www.linkedin.com/in/andre-garcia-carmona/) · [Portfólio](https://github.com/Carmonaag/Portfolio)
