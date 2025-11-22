from airflow.models.base_operator import BaseOperator
from airflow.utils.decorators import apply_defaults
from pyspark.sql import SparkSession
from scripts.transformers.data_validator import check_null_values, check_data_types

class DataQualityOperator(BaseOperator):
    """
    Custom operator to run data quality checks on a BigQuery table.
    """

    @apply_defaults
    def __init__(
        self,
        project_id: str,
        dataset_id: str,
        table_id: str,
        expected_schema: dict,
        *args,
        **kwargs,
    ):
        super(DataQualityOperator, self).__init__(*args, **kwargs)
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.table_id = table_id
        self.expected_schema = expected_schema

    def execute(self, context):
        self.log.info(f"Running data quality checks on BigQuery table {self.project_id}.{self.dataset_id}.{self.table_id}")
        spark = SparkSession.builder.appName("DataQualityChecks").getOrCreate()

        table = f"{self.project_id}.{self.dataset_id}.{self.table_id}"
        df = spark.read.format('bigquery').option('table', table).load()

        null_counts = check_null_values(df, df.columns)
        type_errors = check_data_types(df, self.expected_schema)

        context['task_instance'].xcom_push(key='null_counts', value=null_counts)
        context['task_instance'].xcom_push(key='type_errors', value=type_errors)

        spark.stop()

        if any(null_counts.values()) or type_errors:
            report = f"""
            Data Quality Report:

            Null Counts:
            {null_counts}

            Type Errors:
            {type_errors}
            """
            self.log.error(report)
            raise ValueError("Data quality checks failed.")
        else:
            self.log.info("Data quality checks passed.")
