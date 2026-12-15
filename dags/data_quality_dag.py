import logging
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from scripts.transformers.data_validator import check_null_values, check_data_types
from scripts.utils.config_loader import load_pipeline_config
from scripts.utils.notifications import send_slack_notification

logger = logging.getLogger(__name__)

# Carregar configuração do pipeline relativa ao diretório do DAG
config_path = os.path.join(os.path.dirname(__file__), 'config', 'pipeline_config.yaml')
config = load_pipeline_config(config_path)

default_args = {
    'owner': 'data-quality-team',
    'depends_on_past': False,
    'email': [config['notifications']['email']['to_email']],
    'email_on_failure': True,
    'retries': 2,
    'retry_delay': timedelta(minutes=3)
}

def run_data_quality_checks(**context):
    """Executa as verificações de qualidade de dados no BigQuery."""
    logger.info("Iniciando verificações de qualidade de dados no BigQuery...")
    spark = SparkSession.builder \
        .appName("DataQualityChecks") \
        .config("spark.jars", "https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar") \
        .getOrCreate()

    bq_config = config['loading']['bigquery']
    table = f"{bq_config['project_id']}.{bq_config['dataset_id']}.{bq_config['table_id']}"

    df = spark.read.format('bigquery').option('table', table).load()

    # Verificação de nulos
    null_counts = check_null_values(df, df.columns)
    context['task_instance'].xcom_push(key='null_counts', value=null_counts)

    # Verificação de tipos
    expected_schema = config['transformation']['validation']['expected_schema']
    type_errors = check_data_types(df, expected_schema)
    context['task_instance'].xcom_push(key='type_errors', value=type_errors)

    spark.stop()

def generate_quality_report(**context):
    """Gera um relatório com base nos resultados das verificações de qualidade."""
    null_counts = context['task_instance'].xcom_pull(task_ids='run_data_quality_checks', key='null_counts')
    type_errors = context['task_instance'].xcom_pull(task_ids='run_data_quality_checks', key='type_errors')

    report = """
    📊 Relatório de Qualidade de Dados

    Verificação de Nulos:
    {null_counts}

    Verificação de Tipos de Dados:
    {type_errors}
    """.format(null_counts=null_counts, type_errors=type_errors)

    logger.info(report)
    slack_config = config['notifications']['slack']
    send_slack_notification(slack_config['webhook_url'], report)

with DAG(
    'data_quality_checks',
    default_args=default_args,
    description='Verificações de qualidade de dados no BigQuery',
    schedule_interval='0 */6 * * *',  # A cada 6 horas
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['data-quality', 'monitoring']
) as dag:
    
    run_checks = PythonOperator(
        task_id='run_data_quality_checks',
        python_callable=run_data_quality_checks
    )
    
    generate_report = PythonOperator(
        task_id='generate_quality_report',
        python_callable=generate_quality_report
    )
    
    run_checks >> generate_report
