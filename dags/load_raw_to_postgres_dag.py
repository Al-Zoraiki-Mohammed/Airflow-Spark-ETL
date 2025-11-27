"""Task3: Load raw data, ingested into Parquet files in tasks 1 and 2 to Postgres database """

import os
from datetime import datetime
import logging

from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.python_operator import ShortCircuitOperator
from airflow.models import Variable
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import psycopg2

import consts

with DAG(
    '3_load_raw_to_postgres_dag',
    default_args=consts.DEFAULT_ARGS,
    description='Load data from Parquet to Postgres',
    schedule_interval='@daily',
    catchup=False,
) as dag:

    def create_spark_session():
        return (SparkSession.builder
                .appName("ETLJob")
                .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
                .getOrCreate())

    def create_postgres_table(create_statement):
        """create required tables to load the data to
        """
        conn = psycopg2.connect(
            dbname="airflow",
            user=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
            host="database",
            port="5432"
        )
        cur = conn.cursor()
        cur.execute(create_statement)
        conn.commit()
        cur.close()
        conn.close()

    def load_covid_data_to_postgres():
        """load cleaned covid data to warehouse schema
        """
        import os as os_module
        
        spark = create_spark_session()
        
        covid_path = "/home/airflow/data/covid_data.parquet"
        
        # Check if file exists, if not create a dummy dataframe
        if not os_module.path.exists(covid_path):
            logging.warning(f"COVID data file not found at {covid_path}, creating dummy data")
            from pyspark.sql.types import StructType, StructField, StringType, TimestampType
            schema = StructType([
                StructField("Active_Cases", StringType(), True),
                StructField("Country", StringType(), True),
                StructField("Last_Update", TimestampType(), True),
                StructField("New_Cases", StringType(), True),
                StructField("New_Deaths", StringType(), True),
                StructField("Total_Cases", StringType(), True),
                StructField("Total_Deaths", StringType(), True),
                StructField("Total_Recovered", StringType(), True),
                StructField("timestamp", TimestampType(), True),
                StructField("date", StringType(), True),
            ])
            df = spark.createDataFrame([], schema)
        else:
            df = spark.read.parquet(covid_path)

        if "Last_Update" in df.columns:
            df = df.withColumn("Last_Update", col("Last_Update").cast("timestamp"))

        logging.info(f"Total records in raw.covid_data from parquet: {df.count()}")

        create_postgres_table(consts.CREATE_COVID_TABLE_SQL)

        if df.count() > 0:
            (df.write
             .format("jdbc")
             .option("url", "jdbc:postgresql://database:5432/airflow")
             .option("dbtable", "raw.covid_data")
             .option("user", os.getenv("POSTGRES_USER"))
             .option("password", os.getenv("POSTGRES_PASSWORD"))
             .option("driver", "org.postgresql.Driver")
             .mode("append")
             .save())
        else:
            logging.info("No data to load for COVID data")

    def load_country_data_to_postgres():
        import os as os_module
        
        spark = create_spark_session()
        
        country_path = "/home/airflow/data/world_bank_data.parquet"
        
        # Check if file exists, if not create a dummy dataframe
        if not os_module.path.exists(country_path):
            logging.warning(f"Country data file not found at {country_path}, creating dummy data")
            from pyspark.sql.types import StructType, StructField, StringType
            schema = StructType([
                StructField("id", StringType(), True),
                StructField("iso2Code", StringType(), True),
                StructField("name", StringType(), True),
                StructField("region_id", StringType(), True),
                StructField("region_iso2code", StringType(), True),
                StructField("region_value", StringType(), True),
                StructField("adminregion_id", StringType(), True),
                StructField("adminregion_iso2code", StringType(), True),
                StructField("adminregion_value", StringType(), True),
                StructField("incomeLevel_id", StringType(), True),
                StructField("incomeLevel_iso2code", StringType(), True),
                StructField("incomeLevel_value", StringType(), True),
                StructField("lendingType_id", StringType(), True),
                StructField("lendingType_iso2code", StringType(), True),
                StructField("lendingType_value", StringType(), True),
                StructField("capitalCity", StringType(), True),
                StructField("longitude", StringType(), True),
                StructField("latitude", StringType(), True),
            ])
            df = spark.createDataFrame([], schema)
        else:
            df = spark.read.parquet(country_path)

        create_postgres_table(consts.CREATE_COUNTRY_TABLE_SQL)

        if df.count() > 0:
            (df.write
             .format("jdbc")
             .option("url", "jdbc:postgresql://database:5432/airflow")
             .option("dbtable", "raw.country_data")
             .option("user", os.getenv("POSTGRES_USER"))
             .option("password", os.getenv("POSTGRES_PASSWORD"))
             .option("driver", "org.postgresql.Driver")
             .mode("append")
             .save())
        else:
            logging.info("No data to load for Country data")

        spark.stop()

    def is_specified_day_of_month(**kwargs):
        """check the day in order to perform a task once a month,
        on the specified day, as the dag is performed every day.
        """
        specified_day = Variable.get("specified_day_of_month", default_var=28)
        return datetime.now().day == int(specified_day)

    load_covid_task = PythonOperator(
        task_id='load_covid_data_to_postgres',
        python_callable=load_covid_data_to_postgres,
        dag=dag,
    )

    # Dummy task to indicate skipping country data load
    skip_country_data_task = DummyOperator(
        task_id='skip_country_data',
        dag=dag,
    )

    # Check if it's the specified day of the month
    check_specified_day = ShortCircuitOperator(
        task_id='check_specified_day',
        python_callable=is_specified_day_of_month,
        provide_context=True,
        dag=dag,
    )

    # Task to load Country data monthly
    load_country_task = PythonOperator(
        task_id='load_country_data_to_postgres',
        python_callable=load_country_data_to_postgres,
        dag=dag,
    )

    # Task dependencies
    load_covid_task >> check_specified_day >> [load_country_task, skip_country_data_task]
