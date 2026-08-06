from datetime import datetime, timezone
import os
from uuid import uuid4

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

    @task
    def create_bronze_snapshot() -> dict[str, str]:
        """Cria uma execução imutável na bronze e copia a landing bruta."""
        import boto3

        endpoint = os.getenv("S3_ENDPOINT", "http://minio:9000")
        access_key = os.getenv("S3_ACCESS_KEY", "minioadmin")
        secret_key = os.getenv("S3_SECRET_KEY", "minioadmin")
        bucket = os.getenv("S3_BUCKET", "orders")
        execution_id = (
            f"{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')}"
            f"_{uuid4()}"
        )
        source_prefix = "landing/"
        bronze_prefix = f"bronze/orders/{execution_id}/"
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
        )

        copied_objects = 0
        paginator = client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=source_prefix):
            for item in page.get("Contents", []):
                source_key = item["Key"]
                relative_key = source_key[len(source_prefix):]
                if not relative_key:
                    continue
                client.copy_object(
                    Bucket=bucket,
                    CopySource={"Bucket": bucket, "Key": source_key},
                    Key=f"{bronze_prefix}{relative_key}",
                )
                copied_objects += 1

        if copied_objects == 0:
            raise FileNotFoundError(
                f"Nenhum objeto encontrado em s3://{bucket}/{source_prefix}"
            )

        return {
            "execution_id": execution_id,
            "bronze_prefix": bronze_prefix,
            "copied_objects": str(copied_objects),
        }

    bronze_snapshot = create_bronze_snapshot()

    build_silver_orders = SparkSubmitOperator(
        task_id="build_silver_orders",
        conn_id="spark_default",
        application="/opt/airflow/spark/jobs/orders/orders_build_silver.py",
        name="orders_build_silver",
        application_args=[
            "--execution-id",
            "{{ ti.xcom_pull(task_ids='create_bronze_snapshot')['execution_id'] }}",
        ],
        conf={
            "spark.cores.max": "4",
            "spark.executor.cores": "1",
            "spark.executor.memory": "1536m",
            "spark.default.parallelism": "8",
            "spark.sql.shuffle.partitions": "8",
            "spark.sql.adaptive.enabled": "true",
            "spark.sql.adaptive.coalescePartitions.enabled": "true",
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

    build_gold_orders = SparkSubmitOperator(
        task_id="build_gold_orders",
        conn_id="spark_default",
        application="/opt/airflow/spark/jobs/orders/orders_build_gold.py",
        name="orders_build_gold",
        application_args=[
            "--execution-id",
            "{{ ti.xcom_pull(task_ids='create_bronze_snapshot')['execution_id'] }}",
        ],
        conf=build_silver_orders.conf,
        verbose=True,
    )

    @task
    def log_pipeline_completion() -> None:
        import logging

        logging.getLogger(__name__).info(
            "A execução passou pelas camadas Bronze, Silver e Gold."
        )

    (
        bronze_snapshot
        >> build_silver_orders
        >> build_gold_orders
        >> log_pipeline_completion()
    )


orders_data_pipeline()
