"""Task6: Create DAG to clear the data from raw tables schema
(triggered after step 3,4 DAG completion).
"""
import logging

from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow.hooks.base_hook import BaseHook
import psycopg2

import consts


def clear_raw_tables():
    """clear the data from raw tables schema"""
    conn_id = 'my_postgres_connection'
    connection = BaseHook.get_connection(conn_id)

    conn = psycopg2.connect(
        dbname=connection.schema,
        user=connection.login,
        password=connection.password,
        host=connection.host,
        port=connection.port
    )
    cur = conn.cursor()

    tables_to_clear = [
        "raw.covid_data",
        "raw.country_data"
    ]

    for table in tables_to_clear:
        cur.execute(f"DELETE FROM {table}")
        logging.info(f"Cleared data from {table}")

    conn.commit()
    cur.close()
    conn.close()


with DAG(
        '6_clear_raw_tables_dag',
        default_args=consts.DEFAULT_ARGS,
        description='Clear data from raw tables schema',
        schedule_interval='@daily',
        catchup=False,
) as dag:

    wait_for_load_clean_dags = ExternalTaskSensor(
        task_id='wait_for_load_clean_dags',
        external_dag_id='4_clean_data_reload_to_postgres',
        external_task_id=None,
        mode='poke',
        poke_interval=60,
        timeout=300,
        dag=dag,
    )

    clear_tables_task = PythonOperator(
        task_id='clear_raw_tables',
        python_callable=clear_raw_tables,
        dag=dag,
    )

    wait_for_load_clean_dags >> clear_tables_task
