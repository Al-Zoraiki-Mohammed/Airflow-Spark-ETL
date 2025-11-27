#!/bin/bash
airflow db init
airflow users create --username admin --firstname Admin --lastname User --role Admin --email admin@example.com --password 1234 2>/dev/null || true
airflow webserver -p 8000 &
sleep 5
airflow scheduler