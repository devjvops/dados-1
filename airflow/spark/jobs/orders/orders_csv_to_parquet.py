"""
Job Spark: converte os CSVs da camada landing em Parquet na bronze.

Executado via spark-submit em um cluster standalone. A DAG do Airflow
apenas submete este arquivo; toda a lógica de Spark vive aqui.
"""

import logging
import os
import sys
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from time import perf_counter

from pyspark.sql import SparkSession
from pyspark.sql.functions import input_file_name, regexp_extract, regexp_replace
from pyspark.sql.types import StructType


# A pasta spark/jobs está montada em todos os containers (driver e
# executores). Inserir o próprio diretório no sys.path torna os
# pacotes vizinhos (helpers, schemas) importáveis pelo driver.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from helpers.csv_helper import (
    extract_csvs_from_s3,
    obter_cabecalho_csv,
)
from schemas.orders_schema import (
    ORDERS_SCHEMA_24,
    ORDERS_SCHEMA_26,
)


logger = logging.getLogger(__name__)


@contextmanager
def medir_etapa(nome: str, **contexto):
    """Registra início, fim e duração de uma etapa do pipeline."""
    contexto_texto = " ".join(
        f"{chave}={valor}" for chave, valor in contexto.items()
    )
    sufixo = f" | {contexto_texto}" if contexto_texto else ""
    inicio = perf_counter()
    logger.info("[TEMPO] Início: %s%s", nome, sufixo)
    try:
        yield
    finally:
        duracao = perf_counter() - inicio
        logger.info(
            "[TEMPO] Fim: %s | duracao_segundos=%.3f%s",
            nome,
            duracao,
            sufixo,
        )


S3_ENDPOINT = os.getenv("S3_ENDPOINT", "http://minio:9000")
S3_ACCESS_KEY = os.getenv("S3_ACCESS_KEY", "minioadmin")
S3_SECRET_KEY = os.getenv("S3_SECRET_KEY", "minioadmin")
S3_BUCKET = os.getenv("S3_BUCKET", "orders")
LANDING_PREFIX = "landing/"
BRONZE_URI = f"s3a://{S3_BUCKET}/bronze/orders"


# Diretório temporário em volume COMPARTILHADO.
# Precisa ser visível aos executores (spark-worker), não ao /tmp
# local do driver (airflow-worker).
TEMP_DIRECTORY = Path(
    "/opt/airflow/data/orders/_tmp"
)


# Defina como 0 para não executar dataframe.show().
# Em arquivos grandes, o show faz uma leitura adicional.
SAMPLE_ROWS = 0


# Quantidade máxima de arquivos processados simultaneamente.
# Comece com 2 ou 4 para não sobrecarregar CPU, memória e disco.
MAX_PARALLEL_FILES = 4


# Nomes alternativos que o cliente pode enviar.
HEADER_ALIASES = {
    "state_code": "customer_state",
    "zip_code": "postal_code",
}


def normalizar_nome_coluna(
    nome_coluna: str,
) -> str:
    """
    Normaliza o nome de uma coluna.

    Remove espaços, converte para minúsculas
    e remove o BOM que pode aparecer na primeira coluna.
    """

    return (
        nome_coluna
        .strip()
        .lower()
        .lstrip("\ufeff")
    )


def normalizar_cabecalho(
    cabecalho: tuple[str, ...] | list[str],
) -> tuple[str, ...]:
    """
    Normaliza o cabeçalho e aplica aliases conhecidos.

    A ordem original das colunas é preservada.

    Exemplos:

    state_code -> customer_state
    zip_code   -> postal_code
    """

    colunas_normalizadas = []

    for coluna in cabecalho:
        nome_normalizado = normalizar_nome_coluna(
            coluna
        )

        nome_canonico = HEADER_ALIASES.get(
            nome_normalizado,
            nome_normalizado,
        )

        colunas_normalizadas.append(
            nome_canonico
        )

    cabecalho_normalizado = tuple(
        colunas_normalizadas
    )

    if len(cabecalho_normalizado) != len(
        set(cabecalho_normalizado)
    ):
        raise ValueError(
            "O cabeçalho possui colunas duplicadas "
            "após a aplicação dos aliases.\n"
            f"Cabeçalho original: {tuple(cabecalho)}\n"
            f"Cabeçalho normalizado: "
            f"{cabecalho_normalizado}"
        )

    return cabecalho_normalizado


def obter_colunas_schema(
    schema: StructType,
) -> tuple[str, ...]:
    """
    Retorna os nomes das colunas de um schema
    na ordem em que foram definidos.
    """

    return tuple(
        normalizar_nome_coluna(field.name)
        for field in schema.fields
    )


def construir_schema_na_ordem_do_csv(
    cabecalho_normalizado: tuple[str, ...],
    schema_canonico: StructType,
) -> StructType:
    """
    Cria um schema com os mesmos tipos do schema canônico,
    mas respeitando a ordem real das colunas no CSV.

    Isso permite receber, por exemplo:

    customer_city,event_version,state_code,zip_code

    mesmo que o schema canônico esteja definido como:

    customer_city,customer_state,postal_code,event_version
    """

    campos_por_nome = {
        normalizar_nome_coluna(field.name): field
        for field in schema_canonico.fields
    }

    campos_ordenados = []

    for nome_coluna in cabecalho_normalizado:
        field = campos_por_nome.get(
            nome_coluna
        )

        if field is None:
            raise ValueError(
                "Não foi possível encontrar a coluna "
                f"'{nome_coluna}' no schema canônico."
            )

        campos_ordenados.append(field)

    return StructType(
        campos_ordenados
    )


def selecionar_schema(
    cabecalho: tuple[str, ...] | list[str],
) -> tuple[
    str,
    StructType,
    StructType,
    tuple[str, ...],
]:
    """
    Identifica o layout pelo conjunto de colunas.

    A ordem das colunas não precisa ser igual à ordem
    definida no schema canônico.

    Retorna:

    - versão do layout;
    - schema de leitura na ordem real do CSV;
    - schema canônico;
    - cabeçalho normalizado.
    """

    cabecalho_normalizado = normalizar_cabecalho(
        cabecalho
    )

    colunas_schema_24 = obter_colunas_schema(
        ORDERS_SCHEMA_24
    )

    colunas_schema_26 = obter_colunas_schema(
        ORDERS_SCHEMA_26
    )

    conjunto_recebido = set(
        cabecalho_normalizado
    )

    conjunto_schema_24 = set(
        colunas_schema_24
    )

    conjunto_schema_26 = set(
        colunas_schema_26
    )

    if (
        len(cabecalho_normalizado)
        == len(colunas_schema_24)
        and conjunto_recebido == conjunto_schema_24
    ):
        versao_layout = "v1"
        schema_canonico = ORDERS_SCHEMA_24

    elif (
        len(cabecalho_normalizado)
        == len(colunas_schema_26)
        and conjunto_recebido == conjunto_schema_26
    ):
        versao_layout = "v2"
        schema_canonico = ORDERS_SCHEMA_26

    else:
        colunas_conhecidas = (
            conjunto_schema_24
            | conjunto_schema_26
        )

        colunas_desconhecidas = sorted(
            conjunto_recebido
            - colunas_conhecidas
        )

        colunas_faltantes_v1 = sorted(
            conjunto_schema_24
            - conjunto_recebido
        )

        colunas_extras_v1 = sorted(
            conjunto_recebido
            - conjunto_schema_24
        )

        colunas_faltantes_v2 = sorted(
            conjunto_schema_26
            - conjunto_recebido
        )

        colunas_extras_v2 = sorted(
            conjunto_recebido
            - conjunto_schema_26
        )

        raise ValueError(
            "Layout de CSV desconhecido.\n"
            f"Cabeçalho original: {tuple(cabecalho)}\n"
            f"Cabeçalho normalizado: "
            f"{cabecalho_normalizado}\n"
            f"Quantidade recebida: "
            f"{len(cabecalho_normalizado)}\n"
            f"Colunas desconhecidas: "
            f"{colunas_desconhecidas}\n"
            f"Colunas faltantes para V1: "
            f"{colunas_faltantes_v1}\n"
            f"Colunas extras para V1: "
            f"{colunas_extras_v1}\n"
            f"Colunas faltantes para V2: "
            f"{colunas_faltantes_v2}\n"
            f"Colunas extras para V2: "
            f"{colunas_extras_v2}"
        )

    schema_leitura = construir_schema_na_ordem_do_csv(
        cabecalho_normalizado=cabecalho_normalizado,
        schema_canonico=schema_canonico,
    )

    return (
        versao_layout,
        schema_leitura,
        schema_canonico,
        cabecalho_normalizado,
    )


def obter_nome_csv_seguro(
    identificador: str,
) -> str:
    """
    Extrai um nome de CSV seguro a partir do identificador.

    Exemplos:

    orders.csv
        -> orders.csv

    orders.zip::orders.csv
        -> orders.csv

    orders.zip::pasta/orders.csv
        -> orders.csv
    """

    caminho_interno = identificador.rsplit(
        "::",
        maxsplit=1,
    )[-1]

    # Arquivos ZIP normalmente usam "/", mas também
    # tratamos caminhos internos com "\".
    caminho_interno = caminho_interno.replace(
        "\\",
        "/",
    )

    nome_arquivo = PurePosixPath(
        caminho_interno
    ).name

    if not nome_arquivo:
        raise ValueError(
            "Não foi possível identificar o nome do CSV "
            f"a partir do identificador: {identificador}"
        )

    if not nome_arquivo.lower().endswith(".csv"):
        nome_arquivo = f"{nome_arquivo}.csv"

    return nome_arquivo


def main() -> None:
    inicio_pipeline = perf_counter()
    logger.info("[TEMPO] Início do pipeline orders_csv_to_parquet")

    with medir_etapa("listar_objetos_s3", prefix=LANDING_PREFIX):
        arquivos_csv = extract_csvs_from_s3(
            bucket=S3_BUCKET,
            prefix=LANDING_PREFIX,
            endpoint_url=S3_ENDPOINT,
            access_key=S3_ACCESS_KEY,
            secret_key=S3_SECRET_KEY,
        )

    if not arquivos_csv:
        raise FileNotFoundError(
            "Nenhum arquivo CSV encontrado em "
            f"s3://{S3_BUCKET}/{LANDING_PREFIX} ou dentro dos "
            "arquivos ZIP."
        )

    TEMP_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
    )

    # FAIR permite que jobs Spark enviados por threads diferentes
    # compartilhem os recursos, em vez de um arquivo monopolizar
    # todos os núcleos até terminar.
    #
    # O master vem do spark-submit (spark://spark-master:7077),
    # então não é definido aqui.
    with medir_etapa("criar_spark_session"):
        spark = (
            SparkSession.builder
            .appName("orders_csv_to_parquet")
            .config(
                "spark.sql.session.timeZone",
                "UTC",
            )
            .config(
                "spark.scheduler.mode",
                "FAIR",
            )
            .getOrCreate()
        )

    spark.sparkContext.setLogLevel("WARN")

    total_arquivos = len(
        arquivos_csv
    )

    logger.info(
        "Total de CSVs encontrados: %s",
        total_arquivos,
    )

    logger.info(
        "Spark master: %s",
        spark.sparkContext.master,
    )

    logger.info(
        "Paralelismo padrão do Spark: %s",
        spark.sparkContext.defaultParallelism,
    )

    logger.info(
        "Arquivos que serão consolidados: %s",
        total_arquivos,
    )

    try:
        with TemporaryDirectory(
            prefix="orders_csv_",
            dir=str(TEMP_DIRECTORY),
        ) as temp_directory:
            temp_directory_path = Path(
                temp_directory
            )

            def materializar(item):
                indice, arquivo_csv = item
                inicio_download = perf_counter()
                nome_arquivo = obter_nome_csv_seguro(
                    arquivo_csv.identifier
                )
                caminho = temp_directory_path / (
                    f"{indice:04d}_{nome_arquivo}"
                )
                logger.info(
                    "[%s/%s] Baixando do S3: %s",
                    indice,
                    total_arquivos,
                    arquivo_csv.identifier,
                )
                with arquivo_csv.open() as origem:
                    with caminho.open(
                        mode="w",
                        encoding="utf-8",
                        newline="",
                    ) as destino:
                        for linha in origem:
                            destino.write(linha)
                bytes_gravados = caminho.stat().st_size
                duracao = perf_counter() - inicio_download
                taxa_mib_s = (
                    bytes_gravados / 1024 / 1024 / duracao
                    if duracao > 0
                    else 0
                )
                logger.info(
                    "[TEMPO] Download concluído | arquivo=%s "
                    "duracao_segundos=%.3f bytes=%s taxa_mib_s=%.3f",
                    arquivo_csv.identifier,
                    duracao,
                    bytes_gravados,
                    taxa_mib_s,
                )
                return indice, arquivo_csv, caminho

            with medir_etapa(
                "download_e_materializacao_s3",
                total_arquivos=total_arquivos,
                workers=min(MAX_PARALLEL_FILES, total_arquivos),
            ):
                with ThreadPoolExecutor(
                    max_workers=min(MAX_PARALLEL_FILES, total_arquivos),
                    thread_name_prefix="s3-download",
                ) as executor:
                    arquivos_locais = list(
                        executor.map(
                            materializar,
                            enumerate(arquivos_csv, start=1),
                        )
                    )

            grupos = {}
            for indice, arquivo_csv, caminho_csv_temporario in arquivos_locais:
                inicio_preparacao = perf_counter()
                identificador = arquivo_csv.identifier
                logger.info(
                    "[%s/%s] Iniciando CSV: %s",
                    indice,
                    total_arquivos,
                    identificador,
                )

                cabecalho_original = obter_cabecalho_csv(
                    caminho_csv_temporario
                )

                logger.info(
                    "[%s/%s] Cabeçalho original: %s",
                    indice,
                    total_arquivos,
                    cabecalho_original,
                )

                (
                    versao_layout,
                    schema_leitura,
                    schema_canonico,
                    cabecalho_normalizado,
                ) = selecionar_schema(
                    cabecalho_original
                )

                cabecalho_basico = tuple(
                    normalizar_nome_coluna(
                        coluna
                    )
                    for coluna in cabecalho_original
                )

                if (
                    cabecalho_basico
                    != cabecalho_normalizado
                ):
                    logger.info(
                        "[%s/%s] Aliases de cabeçalho "
                        "aplicados: %s -> %s",
                        indice,
                        total_arquivos,
                        cabecalho_basico,
                        cabecalho_normalizado,
                    )

                colunas_canonicas = obter_colunas_schema(
                    schema_canonico
                )

                if (
                    cabecalho_normalizado
                    != colunas_canonicas
                ):
                    logger.info(
                        "[%s/%s] Ordem das colunas será "
                        "normalizada: %s -> %s",
                        indice,
                        total_arquivos,
                        cabecalho_normalizado,
                        colunas_canonicas,
                    )

                logger.info(
                    "[%s/%s] Layout identificado: %s",
                    indice,
                    total_arquivos,
                    versao_layout,
                )

                logger.info(
                    "[%s/%s] Schema de leitura: %s",
                    indice,
                    total_arquivos,
                    schema_leitura.simpleString(),
                )

                logger.info(
                    "[%s/%s] Schema canônico: %s",
                    indice,
                    total_arquivos,
                    schema_canonico.simpleString(),
                )

                chave_grupo = (
                    schema_leitura.json(),
                    schema_canonico.json(),
                )
                grupo = grupos.setdefault(
                    chave_grupo,
                    {
                        "schema_leitura": schema_leitura,
                        "schema_canonico": schema_canonico,
                        "caminhos": [],
                    },
                )
                grupo["caminhos"].append(
                    str(caminho_csv_temporario)
                )
                logger.info(
                    "[%s/%s] Arquivo preparado: %s",
                    indice,
                    total_arquivos,
                    identificador,
                )
                logger.info(
                    "[TEMPO] Validação concluída | arquivo=%s "
                    "layout=%s duracao_segundos=%.3f",
                    identificador,
                    versao_layout,
                    perf_counter() - inicio_preparacao,
                )

            dataframes = []
            with medir_etapa(
                "criar_dataframes_agrupados",
                total_grupos=len(grupos),
            ):
                for numero_grupo, grupo in enumerate(
                    grupos.values(), start=1
                ):
                    inicio_grupo = perf_counter()
                    schema_leitura = grupo["schema_leitura"]
                    schema_canonico = grupo["schema_canonico"]
                    colunas_canonicas = obter_colunas_schema(schema_canonico)
                    dataframe = (
                        spark.read
                        .schema(schema_leitura)
                        .option("header", "true")
                        .option("enforceSchema", "true")
                        .option("mode", "PERMISSIVE")
                        .option("encoding", "UTF-8")
                        .option(
                            "timestampFormat",
                            "yyyy-MM-dd'T'HH:mm:ssX",
                        )
                        .csv(grupo["caminhos"])
                    )

                # Reorganiza o DataFrame para a ordem oficial
                # do schema canônico.
                    dataframe = dataframe.select(
                        *colunas_canonicas
                    )

                    dataframe = dataframe.withColumn(
                        "source_file",
                        regexp_replace(
                            regexp_extract(
                                input_file_name(),
                                r"([^/]+)\.csv$",
                                1,
                            ),
                            r"^\d{4}_",
                            "",
                        ),
                    )
                    dataframes.append(dataframe)
                    logger.info(
                        "[TEMPO] Grupo preparado | grupo=%s "
                        "arquivos=%s duracao_segundos=%.3f",
                        numero_grupo,
                        len(grupo["caminhos"]),
                        perf_counter() - inicio_grupo,
                    )

            with medir_etapa(
                "unir_dataframes",
                total_dataframes=len(dataframes),
            ):
                dataframe_consolidado = dataframes[0]
                for dataframe in dataframes[1:]:
                    dataframe_consolidado = (
                        dataframe_consolidado.unionByName(
                            dataframe,
                            allowMissingColumns=True,
                        )
                    )

            with medir_etapa("ajustar_particoes", particoes=4):
                dataframe_consolidado = dataframe_consolidado.coalesce(4)
            logger.info(
                "Gravando lote consolidado em %s",
                BRONZE_URI,
            )
            with medir_etapa(
                "gravar_e_commit_parquet_s3",
                destino=BRONZE_URI,
                modo="overwrite",
                particoes=4,
            ):
                (
                    dataframe_consolidado.write
                    .mode("overwrite")
                    .partitionBy("source_file")
                    .option("compression", "snappy")
                    .parquet(BRONZE_URI)
                )
            logger.info(
                "Lote consolidado gravado com sucesso em %s",
                BRONZE_URI,
            )

    finally:
        logger.info(
            "Encerrando SparkSession."
        )

        with medir_etapa("encerrar_spark_session"):
            spark.stop()
        logger.info(
            "[TEMPO] Fim do pipeline | duracao_total_segundos=%.3f",
            perf_counter() - inicio_pipeline,
        )


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(threadName)s] "
        "%(levelname)s %(name)s: %(message)s",
    )

    main()
