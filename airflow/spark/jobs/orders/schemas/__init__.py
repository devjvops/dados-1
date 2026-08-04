"""
Job Spark: converte os CSVs da camada landing em Parquet na bronze.

Executado via spark-submit em um cluster standalone. A DAG do Airflow
apenas submete este arquivo; toda a lógica de Spark vive aqui.
"""

import logging
import sys
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory

from pyspark.sql import SparkSession
from pyspark.sql.types import StructType


# A pasta spark/jobs está montada em todos os containers (driver e
# executores). Inserir o próprio diretório no sys.path torna os
# pacotes vizinhos (helpers, schemas) importáveis pelo driver.
sys.path.insert(0, str(Path(__file__).resolve().parent))

from helpers.csv_helper import (
    extract_csvs_from_directory,
    obter_cabecalho_csv,
)
from schemas.orders_schema import (
    ORDERS_SCHEMA_24,
    ORDERS_SCHEMA_26,
)


logger = logging.getLogger(__name__)


LANDING_DIRECTORY = Path(
    "/opt/airflow/data/orders/landing"
)

BRONZE_DIRECTORY = Path(
    "/opt/airflow/data/orders/bronze"
)


# Diretório temporário em volume COMPARTILHADO.
# Precisa ser visível aos executores (spark-worker), não ao /tmp
# local do driver (airflow-worker).
TEMP_DIRECTORY = Path(
    "/opt/airflow/data/orders/_tmp"
)


# Defina como 0 para não executar dataframe.show().
# Em arquivos grandes, o show faz uma leitura adicional.
SAMPLE_ROWS = 5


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
    arquivos_csv = extract_csvs_from_directory(
        directory=LANDING_DIRECTORY,
        recursive=False,
    )

    if not arquivos_csv:
        raise FileNotFoundError(
            "Nenhum arquivo CSV encontrado em "
            f"{LANDING_DIRECTORY} ou dentro dos "
            "arquivos ZIP."
        )

    BRONZE_DIRECTORY.mkdir(
        parents=True,
        exist_ok=True,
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

    quantidade_workers = min(
        MAX_PARALLEL_FILES,
        total_arquivos,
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
        "Arquivos simultâneos configurados: %s",
        quantidade_workers,
    )

    try:
        with TemporaryDirectory(
            prefix="orders_csv_",
            dir=str(TEMP_DIRECTORY),
        ) as temp_directory:
            temp_directory_path = Path(
                temp_directory
            )

            def processar_arquivo_csv(
                indice: int,
                arquivo_csv,
            ) -> None:
                """
                Materializa, valida, lê e grava um único CSV.

                Cada thread cria uma nova SparkSession lógica,
                mas todas compartilham o mesmo SparkContext e,
                consequentemente, os mesmos recursos do Spark.
                """

                identificador = arquivo_csv.identifier

                logger.info(
                    "[%s/%s] Iniciando CSV: %s",
                    indice,
                    total_arquivos,
                    identificador,
                )

                # Isola as configurações SQL da thread sem criar
                # outro SparkContext ou outro conjunto de executores.
                sessao_spark = spark.newSession()
                sessao_spark.conf.set(
                    "spark.sql.session.timeZone",
                    "UTC",
                )

                nome_arquivo = obter_nome_csv_seguro(
                    identificador
                )

                # O índice evita colisões temporárias quando dois
                # ZIPs possuem CSVs com o mesmo nome.
                nome_temporario = (
                    f"{indice:04d}_"
                    f"{nome_arquivo}"
                )

                caminho_csv_temporario = (
                    temp_directory_path
                    / nome_temporario
                )

                logger.info(
                    "[%s/%s] Materializando CSV em: %s",
                    indice,
                    total_arquivos,
                    caminho_csv_temporario,
                )

                # Cada thread grava em um arquivo temporário único.
                with arquivo_csv.open() as csv_origem:
                    with caminho_csv_temporario.open(
                        mode="w",
                        encoding="utf-8",
                        newline="",
                    ) as csv_destino:
                        for linha in csv_origem:
                            csv_destino.write(
                                linha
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

                dataframe = (
                    sessao_spark.read
                    .schema(schema_leitura)
                    .option(
                        "header",
                        "true",
                    )
                    # O cabeçalho já foi validado. O schema será
                    # aplicado conforme a posição real das colunas.
                    .option(
                        "enforceSchema",
                        "true",
                    )
                    .option(
                        "mode",
                        "PERMISSIVE",
                    )
                    .option(
                        "encoding",
                        "UTF-8",
                    )
                    .option(
                        "timestampFormat",
                        (
                            "yyyy-MM-dd"
                            "'T'HH:mm:ssX"
                        ),
                    )
                    .csv(
                        str(
                            caminho_csv_temporario
                        )
                    )
                )

                # Reorganiza o DataFrame para a ordem oficial
                # do schema canônico.
                dataframe = dataframe.select(
                    *colunas_canonicas
                )

                numero_particoes = (
                    dataframe.rdd.getNumPartitions()
                )

                logger.info(
                    "[%s/%s] Partições do DataFrame: %s",
                    indice,
                    total_arquivos,
                    numero_particoes,
                )

                # Em execução paralela, os resultados do show()
                # podem aparecer intercalados no log. Para produção,
                # prefira SAMPLE_ROWS = 0.
                if SAMPLE_ROWS > 0:
                    logger.info(
                        "[%s/%s] Exemplo dos dados:",
                        indice,
                        total_arquivos,
                    )

                    dataframe.show(
                        n=SAMPLE_ROWS,
                        truncate=False,
                    )

                nome_dataset = Path(
                    nome_arquivo
                ).stem

                destino_parquet = (
                    BRONZE_DIRECTORY
                    / nome_dataset
                )

                logger.info(
                    "[%s/%s] Iniciando gravação do "
                    "Parquet em: %s",
                    indice,
                    total_arquivos,
                    destino_parquet,
                )

                (
                    dataframe.write
                    .mode("overwrite")
                    .option(
                        "compression",
                        "snappy",
                    )
                    .parquet(
                        str(destino_parquet)
                    )
                )

                logger.info(
                    "[%s/%s] Parquet gravado com "
                    "sucesso em: %s",
                    indice,
                    total_arquivos,
                    destino_parquet,
                )

            # O executor controla quantos arquivos entram em
            # processamento ao mesmo tempo. Os jobs Spark gerados
            # pelas threads compartilham os núcleos disponíveis.
            with ThreadPoolExecutor(
                max_workers=quantidade_workers,
                thread_name_prefix="orders-csv",
            ) as executor:
                futuros = {
                    executor.submit(
                        processar_arquivo_csv,
                        indice,
                        arquivo_csv,
                    ): arquivo_csv.identifier
                    for indice, arquivo_csv in enumerate(
                        arquivos_csv,
                        start=1,
                    )
                }

                try:
                    for futuro in as_completed(
                        futuros
                    ):
                        identificador = futuros[
                            futuro
                        ]

                        # Propaga imediatamente qualquer erro
                        # ocorrido dentro da thread.
                        futuro.result()

                        logger.info(
                            "Processamento concluído: %s",
                            identificador,
                        )

                except Exception:
                    logger.exception(
                        "Falha durante o processamento "
                        "paralelo dos CSVs."
                    )

                    # Tenta cancelar apenas os trabalhos que ainda
                    # não começaram. Jobs Spark já iniciados podem
                    # terminar antes do encerramento da sessão.
                    for futuro in futuros:
                        futuro.cancel()

                    raise

    finally:
        logger.info(
            "Encerrando SparkSession."
        )

        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(threadName)s] "
        "%(levelname)s %(name)s: %(message)s",
    )

    main()