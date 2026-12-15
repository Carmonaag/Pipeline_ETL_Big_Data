import pytest
import os
import json
import pandas as pd
from unittest.mock import patch, MagicMock
from scripts.extractors.api_extractor import extract_from_api
from scripts.extractors.csv_extractor import extract_from_csv
from scripts.extractors.sql_extractor import extract_from_sql


@pytest.fixture
def mock_requests_get():
    with patch('requests.get') as mock_get:
        yield mock_get


@pytest.fixture
def mock_create_engine():
    # Patch where create_engine is used: sql_extractor imports it by name,
    # so patching 'sqlalchemy.create_engine' would not take effect.
    with patch('scripts.extractors.sql_extractor.create_engine') as mock_engine:
        yield mock_engine


def test_extract_from_api_success(mock_requests_get, tmp_path):
    mock_response = MagicMock()
    mock_response.status_code = 200
    mock_response.json.return_value = {'rates': {'BRL': 5.25}}
    mock_requests_get.return_value = mock_response

    output_path = tmp_path / "api_data.json"
    extract_from_api("http://fakeapi.com/latest", str(output_path))

    assert output_path.exists()
    with open(output_path, 'r') as f:
        data = json.load(f)
    # extract_from_api saves the collected pages as a list.
    assert data[0]['rates']['BRL'] == 5.25


def test_extract_from_csv_success(tmp_path):
    input_csv = tmp_path / "input.csv"
    output_csv = tmp_path / "output.csv"
    df = pd.DataFrame({'col1': [1, 2], 'col2': [3, 4]})
    df.to_csv(input_csv, index=False)

    extract_from_csv(str(input_csv), str(output_csv))

    assert output_csv.exists()
    df_read = pd.read_csv(output_csv)
    pd.testing.assert_frame_equal(df, df_read)


def test_extract_from_sql_success(mock_create_engine, tmp_path):
    mock_connection = MagicMock()
    mock_create_engine.return_value.connect.return_value.__enter__.return_value = mock_connection

    df = pd.DataFrame({'col1': [1, 2], 'col2': [3, 4]})
    # Mock a funcao pd.read_sql para nao depender de uma conexao de banco de dados real
    with patch('pandas.read_sql', return_value=df):
        output_path = tmp_path / "sql_data.csv"
        extract_from_sql("postgresql://user:pass@host/db", "SELECT * FROM table", str(output_path))

    assert output_path.exists()
    df_read = pd.read_csv(output_path)
    pd.testing.assert_frame_equal(df, df_read)
