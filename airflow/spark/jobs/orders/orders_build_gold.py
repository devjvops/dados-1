"""Valida e seleciona a versão mais recente dos pedidos para a Gold."""

import logging
import os
from argparse import ArgumentParser
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.window import Window


logger = logging.getLogger(__name__)

S3_BUCKET = os.getenv("S3_BUCKET", "orders")


def obter_argumentos():
    parser = ArgumentParser()
    parser.add_argument("--execution-id", required=True)
    return parser.parse_args()


def main() -> None:
    execution_id = obter_argumentos().execution_id
    silver_uri = f"s3a://{S3_BUCKET}/silver/orders/{execution_id}"
    gold_uri = f"s3a://{S3_BUCKET}/gold/orders/{execution_id}"
    inicio = perf_counter()

    spark = (
        SparkSession.builder
        .appName("orders_build_gold")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        logger.info("Lendo execução Silver: %s", silver_uri)
        pedidos = spark.read.parquet(silver_uri)

        pedidos_validos = pedidos.filter(
            (col("quantity") > 0)
            & (col("unit_price") >= 0)
            & (col("total_amount") >= 0)
            & (
                col("unit_price") * col("quantity")
                == col("total_amount")
            )
        )

        janela_pedido = Window.partitionBy("order_id").orderBy(
            col("ingestion_at").desc()
        )
        pedidos_mais_recentes = (
            pedidos_validos
            .withColumn("row_number", row_number().over(janela_pedido))
            .filter(col("row_number") == 1)
            .drop("row_number")
        )

        logger.info("Gravando execução Gold: %s", gold_uri)
        (
            pedidos_mais_recentes.coalesce(1)
            .write
            .mode("overwrite")
            .option("compression", "snappy")
            .parquet(gold_uri)
        )
        logger.info(
            "Execução Gold %s concluída em %.3f segundos.",
            execution_id,
            perf_counter() - inicio,
        )
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    main()
