
import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType
from scripts.transformers.data_cleaner import remove_duplicates, handle_missing_values
from scripts.transformers.data_validator import check_null_values, check_data_types
from scripts.transformers.pyspark_transformer import transform_with_pyspark

@pytest.fixture(scope="session")
def spark_session():
    spark = SparkSession.builder \
        .master("local[2]") \
        .appName("PytestSparkSession") \
        .getOrCreate()
    yield spark
    spark.stop()

@pytest.fixture
def sample_df(spark_session):
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("category", StringType(), True),
        StructField("value", DoubleType(), True)
    ])
    data = [(1, "A", 10.0), (2, "B", 20.0), (1, "A", 10.0), (3, None, 30.0)]
    return spark_session.createDataFrame(data, schema)

def test_remove_duplicates(sample_df):
    df_no_duplicates = remove_duplicates(sample_df, ["id", "category"])
    assert df_no_duplicates.count() == 3

def test_handle_missing_values_drop(sample_df):
    df_dropped = handle_missing_values(sample_df, 'drop')
    assert df_dropped.count() == 3

def test_check_null_values(sample_df):
    null_counts = check_null_values(sample_df, ["id", "category"])
    assert null_counts['category'] == 1
    assert null_counts['id'] == 0

def test_check_data_types(sample_df):
    expected_schema = {"id": "integer", "category": "string", "value": "double"}
    type_errors = check_data_types(sample_df, expected_schema)
    assert not type_errors

    bad_schema = {"id": "string", "category": "integer"}
    type_errors_bad = check_data_types(sample_df, bad_schema)
    assert "id" in type_errors_bad
    assert type_errors_bad['id']['expected'] == 'string'

def test_transform_with_pyspark(sample_df):
    df_transformed = transform_with_pyspark(sample_df)
    assert "category_upper" in df_transformed.columns
    # Verifica se a coluna foi transformada corretamente para as linhas não nulas
    assert df_transformed.filter("id = 1").select("category_upper").first()[0] == "A"
