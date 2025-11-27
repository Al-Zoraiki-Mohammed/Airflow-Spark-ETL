"""Task5: Select data from joined tables (covid data and financial countries data),
from data warehouse tables schema to see the dependency.
 """
import os
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.sensors.external_task_sensor import ExternalTaskSensor
from airflow.models import Connection
from airflow.utils.db import provide_session
from airflow.hooks.postgres_hook import PostgresHook
import pandas as pd

import consts


@provide_session
def create_postgres_conn(session=None):

    # Check if the connection already exists
    existing_conn = session.query(Connection).filter(Connection.conn_id == consts.CONN_ID).first()
    if not existing_conn:
        new_conn = Connection(
            conn_id=consts.CONN_ID,
            conn_type='postgres',
            host='database',
            schema='airflow',
            login=os.getenv("POSTGRES_USER"),
            password=os.getenv("POSTGRES_PASSWORD"),
            port=5432,
        )
        session.add(new_conn)
        session.commit()
        print(f"Connection {consts.CONN_ID} created successfully.")
    else:
        print(f"Connection {consts.CONN_ID} already exists.")


def fetch_and_log_results():
    hook = PostgresHook(postgres_conn_id=consts.CONN_ID)
    sql = consts. SELECT_FROM_JOINED_TABLES

    records = hook.get_records(sql)
    df = pd.DataFrame(records, columns=[
            'covid_co_name', 'country_co_name', 'date',
            'active_cases', 'Total_Cases', 'Total_Deaths',
            'Total_Recovered',  'incomeLevel_value'
        ])

    print(f"\n{df.to_string(index=False, justify='left')}")


with DAG(
        '5_select_from_joined_tables',
        default_args=consts.DEFAULT_ARGS,
        description='Select data from joined tables in warehouse schema',
        schedule_interval='@daily',
        catchup=False,
) as dag:

    create_conn_task = PythonOperator(
        task_id='create_postgres_conn',
        python_callable=create_postgres_conn,
        dag=dag,
    )

    wait_for_load_clean_dags = ExternalTaskSensor(
        task_id='wait_for_load_clean_dags',
        external_dag_id='4_clean_data_reload_to_postgres',
        external_task_id=None,
        mode='poke',
        poke_interval=60,
        timeout=300,
        dag=dag,
    )

    fetch_results_task = PythonOperator(
        task_id='fetch_and_log_results',
        python_callable=fetch_and_log_results,
        dag=dag,
    )

    wait_for_load_clean_dags >> create_conn_task >> fetch_results_task
