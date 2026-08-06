ARG AIRFLOW_IMAGE_NAME=apache/airflow:3.3.0
ARG SPARK_IMAGE_NAME=apache/spark:4.2.0

FROM ${SPARK_IMAGE_NAME} AS spark-runtime

USER root

# Dependências S3 instaladas na imagem para evitar que o driver envie
# aproximadamente 642 MB a cada executor em todas as aplicações.
ADD https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar /opt/spark/jars/hadoop-aws-3.4.2.jar
ADD https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar /opt/spark/jars/bundle-2.29.52.jar
ADD https://repo1.maven.org/maven2/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.2.1/analyticsaccelerator-s3-1.2.1.jar /opt/spark/jars/analyticsaccelerator-s3-1.2.1.jar
ADD https://repo1.maven.org/maven2/org/wildfly/openssl/wildfly-openssl/2.1.4.Final/wildfly-openssl-2.1.4.Final.jar /opt/spark/jars/wildfly-openssl-2.1.4.Final.jar

RUN chmod 0644 \
        /opt/spark/jars/hadoop-aws-3.4.2.jar \
        /opt/spark/jars/bundle-2.29.52.jar \
        /opt/spark/jars/analyticsaccelerator-s3-1.2.1.jar \
        /opt/spark/jars/wildfly-openssl-2.1.4.Final.jar

FROM ${AIRFLOW_IMAGE_NAME} AS airflow-runtime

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

USER root

COPY --from=spark-runtime --chown=airflow:0 \
    /opt/spark/jars/hadoop-aws-3.4.2.jar \
    /opt/spark/jars/bundle-2.29.52.jar \
    /opt/spark/jars/analyticsaccelerator-s3-1.2.1.jar \
    /opt/spark/jars/wildfly-openssl-2.1.4.Final.jar \
    /home/airflow/.local/lib/python3.13/site-packages/pyspark/jars/

USER airflow
