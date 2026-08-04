ARG AIRFLOW_IMAGE_NAME=apache/airflow:3.3.0

FROM ${AIRFLOW_IMAGE_NAME}

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow

RUN pip install --no-cache-dir \
    apache-airflow-providers-apache-spark \
    boto3 \
    pyspark==4.2.0
