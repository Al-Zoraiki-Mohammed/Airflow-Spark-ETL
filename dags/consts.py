"""Contain repeated, or long constants"""

from datetime import datetime, timedelta

DEFAULT_ARGS = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2023, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
}

CREATE_COVID_TABLE_SQL = """
    CREATE SCHEMA IF NOT EXISTS raw;
    CREATE TABLE IF NOT EXISTS raw.covid_data (
        Active_Cases TEXT,
        Country TEXT,
        Last_Update TIMESTAMP,
        New_Cases TEXT,
        New_Deaths TEXT,
        Total_Cases TEXT,
        Total_Deaths TEXT,
        Total_Recovered TEXT,
        timestamp TIMESTAMP,
        date DATE
    );
"""

CREATE_COUNTRY_TABLE_SQL = """
            CREATE SCHEMA IF NOT EXISTS raw;
            CREATE TABLE IF NOT EXISTS raw.country_data (
                id TEXT,
                iso2Code TEXT,
                name TEXT,
                region_id TEXT,
                region_iso2code TEXT,
                region_value TEXT,
                adminregion_id TEXT,
                adminregion_iso2code TEXT,
                adminregion_value TEXT,
                incomeLevel_id TEXT,
                incomeLevel_iso2code TEXT,
                incomeLevel_value TEXT,
                lendingType_id TEXT,
                lendingType_iso2code TEXT,
                lendingType_value TEXT,
                capitalCity TEXT,
                longitude TEXT,
                latitude TEXT
            );
        """

SELECT_FROM_JOINED_TABLES= """
        SELECT
            co.name,
            c.Country,
            c.date,
            c.Active_Cases,
            c.Total_Cases,
            c.Total_Deaths,
            c.Total_Recovered,
            co.incomeLevel_value
        FROM
            warehouse.cleaned_covid_data c
        JOIN
            warehouse.cleaned_country_data co
        ON
            c.Country = co.name
        ORDER BY
            co.name
        LIMIT 100;
    """

CONN_ID = 'my_postgres_connection'

BASE_OUTPUT_PATH = '/home/airflow/data/'
