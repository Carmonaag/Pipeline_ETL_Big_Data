from airflow.models.base_operator import BaseOperator
from airflow.utils.decorators import apply_defaults
from pyspark.sql import DataFrame
from scripts.loaders.bigquery_loader import load_to_bigquery

class BigQueryOperator(BaseOperator):
    """
    Custom operator to load a PySpark DataFrame into BigQuery.
    """

    @apply_defaults
    def __init__(
        self,
        dataframe: DataFrame,
        project_id: str,
        dataset_id: str,
        table_id: str,
        temp_gcs_bucket: str,
        mode: str = 'append',
        *args,
        **kwargs,
    ):
        super(BigQueryOperator, self).__init__(*args, **kwargs)
        self.dataframe = dataframe
        self.project_id = project_id
        self.dataset_id = dataset_id
        self.table_id = table_id
        self.temp_gcs_bucket = temp_gcs_bucket
        self.mode = mode

    def execute(self, context):
        self.log.info(f"Loading DataFrame to BigQuery table {self.project_id}.{self.dataset_id}.{self.table_id}")
        load_to_bigquery(
            self.dataframe,
            self.project_id,
            self.dataset_id,
            self.table_id,
            self.temp_gcs_bucket,
            self.mode,
        )
        self.log.info("Successfully loaded DataFrame to BigQuery.")
