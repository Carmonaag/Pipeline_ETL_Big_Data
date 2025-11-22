
import pytest
from unittest.mock import patch, MagicMock
from pyspark.sql import SparkSession
from scripts.loaders.bigquery_loader import load_to_bigquery
from scripts.loaders.incremental_loader import incremental_load

@pytest.fixture(scope="session")
def spark_session():
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("PytestSparkSession") \
        .getOrCreate()
    yield spark
    spark.stop()

@patch('pyspark.sql.DataFrameWriter.save')
def test_load_to_bigquery(mock_save, spark_session):
    df = spark_session.createDataFrame([(1, 'A')], ['id', 'data'])
    load_to_bigquery(df, "proj", "dset", "tbl")
    mock_save.assert_called_once()

@patch('pyspark.sql.SparkSession.sql')
def test_incremental_load(mock_sql, spark_session):
    df = spark_session.createDataFrame([(1, 'A')], ['id', 'data'])
    incremental_load(spark_session, df, "proj", "dset", "tbl", ["id"])
    mock_sql.assert_called_once()
