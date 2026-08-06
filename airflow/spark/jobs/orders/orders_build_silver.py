"""Consolida os CSVs de uma execução bronze em um Parquet na silver."""

import logging
import os
import sys
from argparse import ArgumentParser
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import lit


sys.path.insert(0, str(Path(__file__).resolve().parent))

from helpers.csv_helper import extract_csvs_from_s3, obter_cabecalho_csv
from orders_csv_to_parquet import (
    MAX_PARALLEL_FILES,
    TEMP_DIRECTORY,
    medir_etapa,
    normalizar_nome_coluna,
    obter_colunas_schema,
    obter_nome_csv_seguro,
    selecionar_schema,
)


logger = logging.getLogger(__name__)

S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "orders")


def obter_argumentos():
    parser = ArgumentParser()
    parser.add_argument("--execution-id", required=True)
    return parser.parse_args()


def main() -> None:
    argumentos = obter_argumentos()
    execution_id = argumentos.execution_id
    bronze_prefix = f"bronze/orders/{execution_id}/"
    silver_uri = f"s3a://{S3_BUCKET}/silver/orders/{execution_id}"
    inicio_pipeline = perf_counter()

    with medir_etapa("listar_csvs_bronze", prefix=bronze_prefix):
        arquivos_csv = extract_csvs_from_s3(
            bucket=S3_BUCKET,
            prefix=bronze_prefix,
            endpoint_url=S3_ENDPOINT,
            access_key=S3_ACCESS_KEY,
            secret_key=S3_SECRET_KEY,
        )

    if not arquivos_csv:
        raise FileNotFoundError(
            f"Nenhum CSV encontrado em s3://{S3_BUCKET}/{bronze_prefix} "
            "ou dentro dos arquivos ZIP."
        )

    TEMP_DIRECTORY.mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder
        .appName("orders_build_silver")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    try:
        with TemporaryDirectory(
            prefix=f"orders_{execution_id}_",
            dir=str(TEMP_DIRECTORY),
        ) as temp_directory:
            temp_path = Path(temp_directory)

            def materializar(item):
                indice, arquivo_csv = item
                nome = obter_nome_csv_seguro(arquivo_csv.identifier)
                destino = temp_path / f"{indice:04d}_{nome}"
                with arquivo_csv.open() as origem:
                    with destino.open(
                        mode="w", encoding="utf-8", newline=""
                    ) as arquivo_destino:
                        for linha in origem:
                            arquivo_destino.write(linha)
                return arquivo_csv, destino

            workers = min(MAX_PARALLEL_FILES, len(arquivos_csv))
            with medir_etapa(
                "materializar_csvs_bronze",
                total_arquivos=len(arquivos_csv),
                workers=workers,
            ):
                with ThreadPoolExecutor(max_workers=workers) as executor:
                    arquivos_locais = list(
                        executor.map(
                            materializar,
                            enumerate(arquivos_csv, start=1),
                        )
                    )

            dataframes = []
            for arquivo_csv, caminho_csv in arquivos_locais:
                cabecalho_original = obter_cabecalho_csv(caminho_csv)
                (
                    versao_layout,
                    schema_leitura,
                    schema_canonico,
                    cabecalho_normalizado,
                ) = selecionar_schema(cabecalho_original)
                colunas_canonicas = obter_colunas_schema(schema_canonico)

                logger.info(
                    "Arquivo=%s layout=%s cabecalho=%s",
                    arquivo_csv.identifier,
                    versao_layout,
                    tuple(
                        normalizar_nome_coluna(coluna)
                        for coluna in cabecalho_normalizado
                    ),
                )

                dataframe = (
                    spark.read
                    .schema(schema_leitura)
                    .option("header", "true")
                    .option("enforceSchema", "true")
                    .option("mode", "PERMISSIVE")
                    .option("encoding", "UTF-8")
                    .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ssX")
                    .csv(str(caminho_csv))
                    .select(*colunas_canonicas)
                    .withColumn(
                        "source_file",
                        lit(obter_nome_csv_seguro(arquivo_csv.identifier)),
                    )
                )
                dataframes.append(dataframe)

            consolidado = dataframes[0]
            for dataframe in dataframes[1:]:
                consolidado = consolidado.unionByName(
                    dataframe,
                    allowMissingColumns=True,
                )

            with medir_etapa(
                "remover_pedidos_duplicados",
                chave="event_id",
            ):
                consolidado = consolidado.dropDuplicates(["event_id"])

            # coalesce(1) garante exatamente um part-*.parquet na execução.
            with medir_etapa(
                "gravar_parquet_silver",
                destino=silver_uri,
                arquivos_entrada=len(arquivos_csv),
            ):
                (
                    consolidado.coalesce(1)
                    .write
                    .mode("overwrite")
                    .option("compression", "snappy")
                    .parquet(silver_uri)
                )

            logger.info(
                "Execução %s consolidada em %s (um arquivo Parquet).",
                execution_id,
                silver_uri,
            )
    finally:
        spark.stop()
        logger.info(
            "Pipeline concluído em %.3f segundos.",
            perf_counter() - inicio_pipeline,
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    main()
