"""Task2: DAG to ingest data from Countries information API,
 transform data using PySpark into DF and place it locally in parquet files.
 """

import requests
import json

from airflow import DAG
from airflow.operators.python import PythonOperator
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from consts import DEFAULT_ARGS, BASE_OUTPUT_PATH


def create_spark_session():
    return (SparkSession.builder
            .appName("WorldBankDataETL")
            .getOrCreate())


def fetch_data(**kwargs):
    """ingest data from Countries information API.
    """
    url = 'https://api.worldbank.org/v2/country/?format=json'
    response = requests.get(url)
    data = response.json()[1]

    raw_data_path = '/tmp/world_bank_data.json'
    with open(raw_data_path, 'w') as f:
        json.dump(data, f)

    return raw_data_path


def transform_data(**kwargs):
    """transform data into DF and place it locally in parquet files.
    """
    raw_data_path = kwargs['ti'].xcom_pull(task_ids='fetch_data')
    spark = create_spark_session()

    try:
        df = spark.read.option("multiline", "true").json(raw_data_path)
    except Exception as e:
        raise ValueError(f"Error reading JSON file: {e}")

    # Check for corrupt records and filter them out
    if '_corrupt_record' in df.columns:
        df = df.filter(col('_corrupt_record').isNull()).drop('_corrupt_record')

    df_flat = df.select(
        col("id").alias("id"),
        col("iso2Code").alias("iso2Code"),
        col("name").alias("name"),
        col("region.id").alias("region_id"),
        col("region.iso2code").alias("region_iso2code"),
        col("region.value").alias("region_value"),
        col("adminregion.id").alias("adminregion_id"),
        col("adminregion.iso2code").alias("adminregion_iso2code"),
        col("adminregion.value").alias("adminregion_value"),
        col("incomeLevel.id").alias("incomeLevel_id"),
        col("incomeLevel.iso2code").alias("incomeLevel_iso2code"),
        col("incomeLevel.value").alias("incomeLevel_value"),
        col("lendingType.id").alias("lendingType_id"),
        col("lendingType.iso2code").alias("lendingType_iso2code"),
        col("lendingType.value").alias("lendingType_value"),
        col("capitalCity").alias("capitalCity"),
        col("longitude").alias("longitude"),
        col("latitude").alias("latitude")
    )

    df_flat.write.parquet(f"{BASE_OUTPUT_PATH}" + "world_bank_data.parquet", mode='overwrite')


with DAG(
        '2_extract_country_data_dag',
        default_args=DEFAULT_ARGS,
        description='Fetch and transform World Bank data monthly',
        schedule_interval='@monthly',
        catchup=False,
) as dag:
    fetch_data_task = PythonOperator(
        task_id='fetch_data',
        python_callable=fetch_data,
    )

    transform_data_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data,
        provide_context=True,
    )

    fetch_data_task >> transform_data_task
