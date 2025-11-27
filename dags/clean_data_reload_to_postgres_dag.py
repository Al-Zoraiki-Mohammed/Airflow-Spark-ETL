"""Task4: Create DAG that takes data from raw tables schema,
 makes it ready for the analysis and clears it from duplicates,
  loads to Postgres data warehouse schema.
  """
import os
import logging

from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from pyspark.sql import SparkSession
import psycopg2

import consts

with DAG(
        '4_clean_data_reload_to_postgres',
        default_args=consts.DEFAULT_ARGS,
        description='Clean data from raw schema, then load it to warehouse schema',
        schedule_interval='@daily',
        catchup=False,
) as dag:
    def create_spark_session():
        return SparkSession.builder \
            .appName("LoadAndShowPostgresData") \
            .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0") \
            .getOrCreate()


    def create_warehouse_schema():
        """creates that warehouse  if not exist"""
        try:
            conn = psycopg2.connect(
                dbname='airflow',
                user=os.getenv("POSTGRES_USER"),
                password=os.getenv("POSTGRES_PASSWORD"),
                host='database'
            )
            conn.autocommit = True
            cursor = conn.cursor()
            cursor.execute("CREATE SCHEMA IF NOT EXISTS warehouse")
            cursor.close()
            conn.close()
        except Exception as e:
            print(f"Error creating schema: {e}")
            raise


    def clean_load_covid_data():
        """clean covid_data table in raw schema, then load them to warehouse schema"""
        create_warehouse_schema()

        spark = create_spark_session()

        df_covid = (spark.read
                    .format("jdbc")
                    .option("url", "jdbc:postgresql://database:5432/airflow").
                    option("dbtable", "raw.covid_data")
                    .option("user", os.getenv("POSTGRES_USER"))
                    .option("password", os.getenv("POSTGRES_PASSWORD"))
                    .option("driver", "org.postgresql.Driver")
                    .load())

        logging.info(f"Total records in raw.covid_data: {df_covid.count()}")
        df_covid = df_covid.dropDuplicates()
        logging.info(f"Total records in raw.covid_data (remove duplicates): {df_covid.count()}")
        df_covid.show()

        # Load cleaned data into data warehouse schema
        (df_covid.write.format("jdbc")
         .option("url", "jdbc:postgresql://database:5432/airflow")
         .option("dbtable", "warehouse.cleaned_covid_data")
         .option("user", os.getenv("POSTGRES_USER"))
         .option("password", os.getenv("POSTGRES_PASSWORD"))
         .option("driver", "org.postgresql.Driver")
         .mode("overwrite")
         .save())

        spark.stop()

    def clean_load_country_data():
        """clean raw.country_data table, then load it to the warehouse schema"""
        create_warehouse_schema()

        spark = create_spark_session()

        df_countries = (spark.read
                        .format("jdbc")
                        .option("url", "jdbc:postgresql://database:5432/airflow")
                        .option("dbtable", "raw.country_data")
                        .option("user", os.getenv("POSTGRES_USER"))
                        .option("password", os.getenv("POSTGRES_PASSWORD"))
                        .option("driver", "org.postgresql.Driver")
                        .load())

        logging.info(f"Total records in raw.country_data: {df_countries.count()}")
        df_countries = df_countries.dropDuplicates()
        logging.info(f"Total records after remove duplicates : {df_countries.count()}")
        df_countries.show()

        # Load cleaned data into data warehouse schema
        (df_countries.write
         .format("jdbc")
         .option("url", "jdbc:postgresql://database:5432/airflow")
         .option("dbtable", "warehouse.cleaned_country_data")
         .option("user", os.getenv("POSTGRES_USER"))
         .option("password", os.getenv("POSTGRES_PASSWORD"))
         .option("driver", "org.postgresql.Driver")
         .mode("overwrite")
         .save())

        # spark.stop()

    # Wait for load_covid_data_to_postgres in the first DAG
    wait_for_covid_load = ExternalTaskSensor(
        task_id='wait_for_covid_load',
        external_dag_id='3_load_raw_to_postgres_dag',
        external_task_id='load_covid_data_to_postgres',
        mode='poke',
        poke_interval=60,
        timeout=300,
        check_existence=True,
        dag=dag,
    )

    #  Wait for load_country_data_to_postgres in the first DAG
    wait_for_country_load = ExternalTaskSensor(
        task_id='wait_for_country_load',
        external_dag_id='3_load_raw_to_postgres_dag',
        external_task_id='load_country_data_to_postgres',
        mode='poke',
        poke_interval=60,
        timeout=300,
        check_existence=True,
        dag=dag,
    )

    clean_load_covid_data_task = PythonOperator(
        task_id='clean_load_covid_data',
        python_callable=clean_load_covid_data,
        dag=dag,
    )

    clean_load_country_data_task = PythonOperator(
        task_id='clean_load_country_data',
        python_callable=clean_load_country_data,
        dag=dag,
    )


wait_for_covid_load >> clean_load_covid_data_task
wait_for_country_load >> clean_load_country_data_task
