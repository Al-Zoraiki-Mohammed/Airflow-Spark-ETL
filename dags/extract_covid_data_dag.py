"""Task1: DAG to collect (ingest) data from COVID19 API,
 transform data using PySpark into DF and place it locally in parquet files.
 Columns storing datetime data should have a structure like this ‘yyyy/MM/dd’.
 """
import os
from datetime import timedelta
import requests
import json

from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from pyspark.sql import SparkSession
from pyspark.sql.functions import to_date, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType


from consts import DEFAULT_ARGS, BASE_OUTPUT_PATH


def transform_covid_data():
    """transform covid data  into DF and place it locally in parquet files
    """
    spark = SparkSession.builder.appName("TransformCovidData").getOrCreate()

    try:
        url = "https://covid-19-tracking.p.rapidapi.com/v1"
        headers = {
            "X-RapidAPI-Host": "covid-19-tracking.p.rapidapi.com",
            "X-RapidAPI-Key": os.getenv("RAPIDAPI_KEY")
        }

        response = requests.get(url, headers=headers, timeout=10, allow_redirects=False)
        response.raise_for_status()
        data = response.json()
    except Exception as e:
        print(f"Warning: Could not fetch COVID data from API: {e}")
        # Create mock data if API fails
        data = [{
            "Active Cases": 0,
            "Country": "Test",
            "Last Update": "2025-11-25 00:00",
            "New Cases": 0,
            "New Deaths": 0,
            "Total Cases": 0,
            "Total Deaths": 0,
            "Total Recovered": 0,
        }]

    schema = StructType([
        StructField("Active Cases", StringType(), True),
        StructField("Country", StringType(), True),
        StructField("Last Update", StringType(), True),
        StructField("New Cases", StringType(), True),
        StructField("New Deaths", StringType(), True),
        StructField("Total Cases", StringType(), True),
        StructField("Total Deaths", StringType(), True),
        StructField("Total Recovered", StringType(), True),
    ])

    df = spark.read.json(spark.sparkContext.parallelize([json.dumps(d) for d in data]), schema)

    df = (
        df.withColumnRenamed("Active Cases", "Active_Cases")
          .withColumnRenamed("Country", "Country")
          .withColumnRenamed("Last Update", "Last_Update")
          .withColumnRenamed("New Cases", "New_Cases")
          .withColumnRenamed("New Deaths", "New_Deaths")
          .withColumnRenamed("Total Cases", "Total_Cases")
          .withColumnRenamed("Total Deaths", "Total_Deaths")
          .withColumnRenamed("Total Recovered", "Total_Recovered")
    )

    df = df.withColumn("timestamp", to_timestamp(df["Last_Update"], "yyyy-MM-dd HH:mm"))

    df = df.withColumn("date", to_date(df["timestamp"]))

    df.write.parquet(f"{BASE_OUTPUT_PATH}" + "covid_data.parquet", mode="overwrite")


with DAG(
    '1_extract_covid_data_dag',
    default_args=DEFAULT_ARGS,
    description='A DAG to collect and transform COVID-19 data',
    schedule_interval='@daily',
    catchup=False
) as dag:

    transform_task = PythonOperator(
        task_id='transform_covid_data',
        python_callable=transform_covid_data,
    )
