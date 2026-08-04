from datetime import datetime
import os

from airflow.sdk import dag, task
from airflow.providers.apache.spark.operators.spark_submit import (
    SparkSubmitOperator,
)


@dag(
    dag_id="orders_data_pipeline",
    schedule="@daily",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    tags=["orders", "data-engineering", "etl"],
)
def orders_data_pipeline():

    converter = SparkSubmitOperator(
        task_id="converter_csvs_para_parquet",
        conn_id="spark_default",
        application="/opt/airflow/spark/jobs/orders/orders_csv_to_parquet.py",
        name="orders_csv_to_parquet",
        packages="org.apache.hadoop:hadoop-aws:3.4.2",
        conf={
            "spark.driver.host": "airflow-worker",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.hadoop.fs.s3a.endpoint": os.getenv(
                "S3_ENDPOINT", "http://minio:9000"
            ),
            "spark.hadoop.fs.s3a.access.key": os.getenv(
                "S3_ACCESS_KEY", "minioadmin"
            ),
            "spark.hadoop.fs.s3a.secret.key": os.getenv(
                "S3_SECRET_KEY", "minioadmin"
            ),
            "spark.hadoop.fs.s3a.path.style.access": "true",
            "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
            "spark.hadoop.fs.s3a.impl": (
                "org.apache.hadoop.fs.s3a.S3AFileSystem"
            ),
            "spark.hadoop.mapreduce.outputcommitter.factory.scheme.s3a": (
                "org.apache.hadoop.fs.s3a.commit.S3ACommitterFactory"
            ),
            "spark.hadoop.fs.s3a.committer.name": "directory",
            "spark.hadoop.fs.s3a.committer.staging.conflict-mode": (
                "replace"
            ),
            "spark.hadoop.fs.s3a.fast.upload": "true",
            "spark.hadoop.fs.s3a.connection.maximum": "64",
        },
        verbose=True,
    )

    @task
    def finalizar() -> None:
        import logging

        logging.getLogger(__name__).info(
            "Todos os CSVs foram convertidos para Parquet na Bronze."
        )

    converter >> finalizar()


orders_data_pipeline()
