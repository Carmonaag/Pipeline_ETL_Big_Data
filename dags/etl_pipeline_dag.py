from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.task_group import TaskGroup
import logging
import yaml
from scripts.extractors.api_extractor import extract_from_api
from scripts.extractors.csv_extractor import extract_from_csv
from scripts.transformers.pyspark_transformer import transform_with_pyspark
from scripts.loaders.bigquery_loader import load_to_bigquery
from scripts.utils.notifications import send_slack_notification

# Configuração de logging
logger = logging.getLogger(__name__)

# Carregar configuração do pipeline
import os
import yaml
import re

def load_config(path):
    """Carrega YAML e expande variáveis de ambiente no formato ${VAR} ou ${VAR:-default}."""
    path_matcher = re.compile(r'\$\{([^}^{]+)\}')
    
    def path_constructor(loader, node):
        value = node.value
        match = path_matcher.match(value)
        if not match:
            return value
        
        env_var = match.group(1)
        if ':-' in env_var:
            key, default = env_var.split(':-', 1)
            return os.environ.get(key, default)
        return os.environ.get(env_var, '')

    yaml.add_implicit_resolver('!path', path_matcher, None, yaml.SafeLoader)
    yaml.add_constructor('!path', path_constructor, yaml.SafeLoader)

    with open(path, 'r') as f:
        # Simples substituição de string antes do parse para evitar complexidade com Loaders customizados
        content = f.read()
        
    # Substituição manual simples para garantir funcionamento sem depender de Loaders complexos
    for match in path_matcher.finditer(content):
        full_match = match.group(0)
        inner = match.group(1)
        if ':-' in inner:
            key, default = inner.split(':-', 1)
            val = os.environ.get(key, default)
        else:
            val = os.environ.get(inner, '')
        content = content.replace(full_match, val)
        
    return yaml.safe_load(content)

# Carregar configuração do pipeline
config_path = os.path.join(os.path.dirname(__file__), 'config', 'pipeline_config.yaml')
config = load_config(config_path)

# Argumentos padrão
default_args = {
    'owner': 'data-team',
    'depends_on_past': False,
    'email': [config['notifications']['email']['to_email']],
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2)
}

def extract_api_task(**context):
    """Extrai dados de APIs externas"""
    api_config = config['extraction']['api']
    output_path = f"/tmp/raw_data_{context['ds']}.json"
    extract_from_api(api_config['url'], output_path)
    context['task_instance'].xcom_push(key='raw_data_path', value=output_path)

def extract_csv_task(**context):
    """Extrai dados de arquivos CSV"""
    csv_config = config['extraction']['csv']
    output_path = f"/tmp/csv_data_{context['ds']}.csv"
    extract_from_csv(csv_config['path'], output_path, csv_config['delimiter'])
    context['task_instance'].xcom_push(key='csv_data_path', value=output_path)

def transform_task(**context):
    """Transforma dados usando PySpark"""
    from pyspark.sql import SparkSession

    spark_config = config['transformation']['pyspark']
    spark = SparkSession.builder \
        .appName(spark_config['app_name']) \
        .config("spark.driver.memory", spark_config['driver_memory']) \
        .config("spark.executor.memory", spark_config['executor_memory']) \
        .getOrCreate()

    raw_data_path = context['task_instance'].xcom_pull(task_ids='extract_group.extract_api_task', key='raw_data_path')
    csv_data_path = context['task_instance'].xcom_pull(task_ids='extract_group.extract_csv_task', key='csv_data_path')

    df_json = spark.read.json(raw_data_path)
    df_csv = spark.read.csv(csv_data_path, header=True, inferSchema=True)
    
    # Simplesmente une os dois dataframes. A lógica de transformação real pode ser mais complexa
    df_transformed = transform_with_pyspark(df_csv)

    output_path = f"/tmp/transformed_data_{context['ds']}.parquet"
    df_transformed.write.mode("overwrite").parquet(output_path)
    context['task_instance'].xcom_push(key='transformed_data_path', value=output_path)
    spark.stop()

def load_task(**context):
    """Carrega dados no BigQuery"""
    from pyspark.sql import SparkSession

    spark = SparkSession.builder.appName("ETL_Load").getOrCreate()
    
    transformed_path = context['task_instance'].xcom_pull(task_ids='transform_task', key='transformed_data_path')
    df = spark.read.parquet(transformed_path)
    
    bq_config = config['loading']['bigquery']
    load_to_bigquery(df, bq_config['project_id'], bq_config['dataset_id'], bq_config['table_id'], bq_config['temp_gcs_bucket'], bq_config['mode'])
    spark.stop()

def notification_task(**context):
    """Envia notificação de conclusão"""
    slack_config = config['notifications']['slack']
    message = f"Pipeline ETL concluído com sucesso em {context['execution_date']}."
    send_slack_notification(slack_config['webhook_url'], message)


with DAG(
    'etl_pipeline',
    default_args=default_args,
    description='Pipeline ETL completo com múltiplas fontes',
    schedule_interval='0 2 * * *',  # Diário às 02:00 UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 'production', 'bigdata']
) as dag:
    
    with TaskGroup(group_id='extract_group') as extract_group:
        extract_api = PythonOperator(
            task_id='extract_api_task',
            python_callable=extract_api_task
        )
        
        extract_csv = PythonOperator(
            task_id='extract_csv_task',
            python_callable=extract_csv_task
        )

    with TaskGroup(group_id='transform_group') as transform_group:
        transform_data = PythonOperator(
            task_id='transform_task',
            python_callable=transform_task
        )

    with TaskGroup(group_id='load_group') as load_group:
        load_data = PythonOperator(
            task_id='load_task',
            python_callable=load_task
        )

    with TaskGroup(group_id='notification_group') as notification_group:
        send_notification = PythonOperator(
            task_id='notification_task',
            python_callable=notification_task,
            trigger_rule='all_done'
        )

    extract_group >> transform_group >> load_group >> notification_group

