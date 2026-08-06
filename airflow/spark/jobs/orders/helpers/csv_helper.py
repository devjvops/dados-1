from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
from io import TextIOWrapper
from io import BytesIO
from pathlib import Path
from typing import Iterator, TextIO
from zipfile import BadZipFile, ZipFile

import csv
import boto3


@dataclass(frozen=True)
class CsvFile:
    source_path: Path
    zip_member_name: str | None = None

    @property
    def is_inside_zip(self) -> bool:
        return self.zip_member_name is not None

    @property
    def name(self) -> str:
        if self.zip_member_name:
            return self.zip_member_name

        return self.source_path.name

    @property
    def identifier(self) -> str:
        if self.zip_member_name:
            return f"{self.source_path.name}::{self.zip_member_name}"

        return self.source_path.name

    @contextmanager
    def open(
        self,
        encoding: str = "utf-8-sig",
        errors: str = "replace",
    ) -> Iterator[TextIO]:
        """
        Abre um CSV solto ou um CSV que esteja dentro de um ZIP.
        """

        if not self.is_inside_zip:
            with self.source_path.open(
                mode="r",
                encoding=encoding,
                errors=errors,
                newline="",
            ) as csv_file:
                yield csv_file

            return

        try:
            with ZipFile(self.source_path, mode="r") as zip_file:
                with zip_file.open(
                    self.zip_member_name,
                    mode="r",
                ) as binary_csv:
                    with TextIOWrapper(
                        binary_csv,
                        encoding=encoding,
                        errors=errors,
                        newline="",
                    ) as text_csv:
                        yield text_csv

        except BadZipFile as error:
            raise RuntimeError(
                f"O arquivo {self.source_path.name} não é um ZIP válido."
            ) from error


def extract_csvs_from_directory(
    directory: str | Path,
    recursive: bool = False,
) -> list[CsvFile]:
    """
    Encontra arquivos CSV soltos e arquivos CSV dentro de ZIPs.

    A função não extrai os arquivos fisicamente para o disco.
    Ela retorna objetos CsvFile que permitem abrir cada CSV.

    Args:
        directory: Diretório onde os arquivos serão procurados.
        recursive: Define se deve procurar também em subdiretórios.

    Returns:
        Lista de arquivos CSV encontrados.
    """

    directory_path = Path(directory)

    if not directory_path.exists():
        raise FileNotFoundError(
            f"Diretório não encontrado: {directory_path}"
        )

    if not directory_path.is_dir():
        raise NotADirectoryError(
            f"O caminho informado não é um diretório: {directory_path}"
        )

    csv_files: list[CsvFile] = []

    files = (
        directory_path.rglob("*")
        if recursive
        else directory_path.iterdir()
    )

    for file_path in sorted(files):
        if not file_path.is_file():
            continue

        file_extension = file_path.suffix.lower()

        if file_extension == ".csv":
            csv_files.append(
                CsvFile(
                    source_path=file_path,
                )
            )

        elif file_extension == ".zip":
            csv_files.extend(
                _extract_csvs_from_zip(file_path)
            )

    return csv_files


@dataclass(frozen=True)
class S3CsvFile:
    bucket: str
    object_key: str
    endpoint_url: str
    access_key: str
    secret_key: str
    zip_member_name: str | None = None

    def _client(self):
        return boto3.client(
            "s3",
            endpoint_url=self.endpoint_url,
            aws_access_key_id=self.access_key,
            aws_secret_access_key=self.secret_key,
        )

    @property
    def name(self) -> str:
        return self.zip_member_name or Path(self.object_key).name

    @property
    def identifier(self) -> str:
        object_uri = f"s3://{self.bucket}/{self.object_key}"
        if self.zip_member_name:
            return f"{object_uri}::{self.zip_member_name}"
        return object_uri

    @property
    def is_inside_zip(self) -> bool:
        return self.zip_member_name is not None

    @property
    def spark_uri(self) -> str:
        return f"s3a://{self.bucket}/{self.object_key}"

    @contextmanager
    def open(
        self,
        encoding: str = "utf-8-sig",
        errors: str = "replace",
    ) -> Iterator[TextIO]:
        response = self._client().get_object(
            Bucket=self.bucket,
            Key=self.object_key,
        )
        if self.zip_member_name is None:
            with TextIOWrapper(
                response["Body"],
                encoding=encoding,
                errors=errors,
                newline="",
            ) as text_csv:
                yield text_csv
            return

        payload = response["Body"].read()

        try:
            with ZipFile(BytesIO(payload), mode="r") as zip_file:
                with zip_file.open(self.zip_member_name, mode="r") as binary_csv:
                    with TextIOWrapper(
                        binary_csv,
                        encoding=encoding,
                        errors=errors,
                        newline="",
                    ) as text_csv:
                        yield text_csv
        except BadZipFile as error:
            raise RuntimeError(
                f"O objeto {self.object_key} não é um ZIP válido."
            ) from error


def extract_csvs_from_s3(
    bucket: str,
    prefix: str,
    endpoint_url: str,
    access_key: str,
    secret_key: str,
) -> list[S3CsvFile]:
    """Lista CSVs soltos e CSVs contidos em ZIPs no S3."""
    client = boto3.client(
        "s3",
        endpoint_url=endpoint_url,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
    )
    paginator = client.get_paginator("list_objects_v2")
    csv_files: list[S3CsvFile] = []

    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for item in page.get("Contents", []):
            object_key = item["Key"]
            suffix = Path(object_key).suffix.lower()
            base_args = {
                "bucket": bucket,
                "object_key": object_key,
                "endpoint_url": endpoint_url,
                "access_key": access_key,
                "secret_key": secret_key,
            }

            if suffix == ".csv":
                csv_files.append(S3CsvFile(**base_args))
            elif suffix == ".zip":
                payload = client.get_object(
                    Bucket=bucket,
                    Key=object_key,
                )["Body"].read()
                try:
                    with ZipFile(BytesIO(payload), mode="r") as zip_file:
                        for member in zip_file.infolist():
                            if (
                                not member.is_dir()
                                and Path(member.filename).suffix.lower() == ".csv"
                            ):
                                csv_files.append(
                                    S3CsvFile(
                                        **base_args,
                                        zip_member_name=member.filename,
                                    )
                                )
                except BadZipFile as error:
                    raise RuntimeError(
                        f"O objeto {object_key} não é um ZIP válido."
                    ) from error

    return sorted(csv_files, key=lambda item: item.identifier)


def _extract_csvs_from_zip(
    zip_path: Path,
) -> list[CsvFile]:
    """
    Encontra arquivos CSV dentro de um ZIP.
    """

    csv_files: list[CsvFile] = []

    try:
        with ZipFile(zip_path, mode="r") as zip_file:
            for item in zip_file.infolist():
                if item.is_dir():
                    continue

                if Path(item.filename).suffix.lower() != ".csv":
                    continue

                csv_files.append(
                    CsvFile(
                        source_path=zip_path,
                        zip_member_name=item.filename,
                    )
                )

    except BadZipFile as error:
        raise RuntimeError(
            f"O arquivo {zip_path.name} não é um ZIP válido."
        ) from error

    return csv_files

def obter_cabecalho_csv(
    caminho_csv: Path,
) -> tuple[str, ...]:
    with caminho_csv.open(
        mode="r",
        encoding="utf-8-sig",
        newline="",
    ) as arquivo:
        leitor = csv.reader(arquivo)

        try:
            cabecalho = next(leitor)
        except StopIteration as error:
            raise ValueError(
                f"O arquivo está vazio: {caminho_csv}"
            ) from error

    return tuple(
        coluna.strip().lower()
        for coluna in cabecalho
    )
