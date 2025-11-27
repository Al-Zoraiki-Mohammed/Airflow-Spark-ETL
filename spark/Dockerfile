# Use Ubuntu as base
FROM ubuntu:22.04

# Install Java and other tools
RUN apt-get update && apt-get install -y default-jdk wget curl && apt-get clean && rm -rf /var/lib/apt/lists/*

# Create jars directory
RUN mkdir -p /opt/spark/jars

# Download PostgreSQL JDBC driver
RUN wget -P /opt/spark/jars/ https://jdbc.postgresql.org/download/postgresql-42.2.23.jar || true

WORKDIR /opt/spark

# Set environment variables
ENV SPARK_HOME=/opt/spark
ENV PATH="${SPARK_HOME}/bin:${PATH}"
ENV JAVA_HOME=/usr/lib/jvm/default-java





