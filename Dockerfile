# Base image for Airflow
FROM apache/airflow:2.5.3-python3.9

ENV AIRFLOW_HOME=/home/airflow

# Copy necessary files
COPY requirements.txt ${AIRFLOW_HOME}/requirements.txt
COPY entrypoint.sh ${AIRFLOW_HOME}/
COPY dags ${AIRFLOW_HOME}/dags
COPY airflow.cfg ${AIRFLOW_HOME}/

# Install dependencies
USER root
RUN apt-get update && apt-get install -y wget openjdk-11-jdk \
    && apt-get clean && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-arm64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

# Create jars directory
RUN mkdir -p ${AIRFLOW_HOME}/jars

# Install Python dependencies
RUN pip install --upgrade pip \
    && pip install celery \
    && pip install -r ${AIRFLOW_HOME}/requirements.txt

# Ensure PostgreSQL JDBC driver is available
RUN wget -P ${AIRFLOW_HOME}/jars/ https://jdbc.postgresql.org/download/postgresql-42.2.23.jar || true

EXPOSE 8080 8000 5555

ENTRYPOINT [ "bash", "/home/airflow/entrypoint.sh" ]
