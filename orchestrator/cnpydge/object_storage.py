"""Envio de um mês pronto para armazenamento compatível com S3 (AWS, Cloudflare R2, MinIO)."""

import importlib
import json
import re
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Final
from urllib.parse import urlsplit

from cnpydge.catalog.manifest_builder import compute_file_sha256
from cnpydge.logging import get_logger
from cnpydge.sinks.serving_base import COMPANY_STORE_FILE

LOGGER = get_logger("cnpydge.object_storage")

POINTER_FILE: Final = "atual.json"
_BASE_FILES: Final = ("cnpj.duckdb", COMPANY_STORE_FILE)
_PART_SIZE: Final = 16 * 1024 * 1024
_CONCURRENCY: Final = 4
_PARTITION_REGEX: Final = re.compile(r"([a-z]+)\d*\.parquet")
_MONTH_REGEX: Final = re.compile(r"\d{4}-\d{2}(-r\d+)?")


@dataclass(frozen=True, slots=True)
class Bucket:
    """Destino no formato `s3://bucket/prefixo`."""

    name: str
    prefix: str

    @classmethod
    def parse(cls, url: str) -> "Bucket":
        """Lê o endereço e recusa o que não for `s3://bucket[/prefixo]`."""
        parts = urlsplit(url)
        if parts.scheme != "s3" or not parts.netloc or "@" in parts.netloc:
            raise ValueError("Destino inválido: use s3://bucket/prefixo.")
        return cls(parts.netloc, parts.path.strip("/"))

    def key(self, *parts: str) -> str:
        """Monta a chave completa de um objeto."""
        return "/".join(part for part in (self.prefix, *parts) if part)


def _load_boto3() -> Any:
    try:
        return importlib.import_module("boto3")
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "A dependência opcional 'boto3' não está instalada. "
            "Instale com 'pip install \"cnpydge[s3]\"'."
        ) from exc


def _month_files(month_dir: Path, parquets: bool) -> Iterator[tuple[Path, str]]:
    """Arquivos do mês e a chave de cada um, já no layout do bucket."""
    month = month_dir.name
    for name in _BASE_FILES:
        yield month_dir / name, f"base/{month}/{name}"
    changes = month_dir.parent / "mudancas"
    for path in (changes / f"{month}.parquet", changes / f"{month}.json"):
        if path.is_file():
            yield path, f"mudancas/{path.name}"
    if not parquets:
        return
    tables = sorted(month_dir.glob("*.parquet"))
    if not tables:
        raise FileNotFoundError(f"Nenhum Parquet em '{month_dir}'.")
    for path in tables:
        if match := _PARTITION_REGEX.fullmatch(path.name):
            yield path, f"snapshot={month}/table={match[1]}/{path.name}"
    yield month_dir / "catalog.json", f"snapshot={month}/catalog.json"


class _Uploader:
    """Envia arquivos em partes; os que já estão no bucket, iguais, não são reenviados."""

    def __init__(self, bucket: Bucket) -> None:
        boto3 = _load_boto3()
        # Endereço, região e credenciais vêm das variáveis AWS_* padrão.
        self.client: Any = boto3.client("s3")
        self._bucket = bucket
        self._config = importlib.import_module("boto3.s3.transfer").TransferConfig(
            multipart_threshold=_PART_SIZE,
            multipart_chunksize=_PART_SIZE,
            max_concurrency=_CONCURRENCY,
        )

    def send(self, path: Path, relative_key: str) -> dict[str, Any]:
        """Envia um arquivo e confere o tamanho gravado. Se falhar, as partes são apagadas."""
        key = self._bucket.key(relative_key)
        entry = {
            "chave": relative_key,
            "tamanho_bytes": path.stat().st_size,
            "sha256": compute_file_sha256(path),
        }
        if self._is_stored(key, entry):
            LOGGER.info("Já enviado: '%s'.", relative_key)
            return entry
        self.client.upload_file(
            str(path),
            self._bucket.name,
            key,
            ExtraArgs={"Metadata": {"sha256": entry["sha256"]}},
            Config=self._config,
        )
        if not self._is_stored(key, entry):
            raise RuntimeError(f"Envio incompleto: '{relative_key}'.")
        LOGGER.info("Enviado: '%s' (%d bytes).", relative_key, entry["tamanho_bytes"])
        return entry

    def _is_stored(self, key: str, entry: dict[str, Any]) -> bool:
        errors = importlib.import_module("botocore.exceptions")
        try:
            head = self.client.head_object(Bucket=self._bucket.name, Key=key)
        except errors.ClientError as exc:
            if exc.response["ResponseMetadata"]["HTTPStatusCode"] == 404:
                return False
            raise
        return (
            head["ContentLength"] == entry["tamanho_bytes"]
            and head["Metadata"].get("sha256") == entry["sha256"]
        )

    def read_pointer(self) -> dict[str, Any]:
        """Lê o ponteiro atual; vazio se ainda não existir."""
        try:
            response = self.client.get_object(
                Bucket=self._bucket.name, Key=self._bucket.key(POINTER_FILE)
            )
        except self.client.exceptions.NoSuchKey:
            return {}
        return json.loads(response["Body"].read())

    def write_pointer(self, pointer: dict[str, Any]) -> None:
        """Troca o ponteiro, em uma única gravação."""
        self.client.put_object(
            Bucket=self._bucket.name,
            Key=self._bucket.key(POINTER_FILE),
            Body=json.dumps(pointer, indent=2).encode(),
            ContentType="application/json",
        )

    def remove_base(self, month: str) -> None:
        """Apaga só os dois arquivos de consulta de um mês antigo."""
        for name in _BASE_FILES:
            key = self._bucket.key(f"base/{month}/{name}")
            self.client.delete_object(Bucket=self._bucket.name, Key=key)


def upload_month(
    month_dir: str | Path, url: str, *, parquets: bool = False
) -> dict[str, Any]:
    """Envia a base de consulta de um mês e só então troca o ponteiro `atual.json`.

    Quem baixa lê primeiro o ponteiro: ele traz a chave, o tamanho e o SHA-256 de cada arquivo,
    e nunca aponta para um envio pela metade. Repetir depois de uma falha continua de onde parou.
    Ficam no bucket a base atual e a anterior; Parquets e mudanças nunca são apagados.

    Args:
        month_dir: Pasta do mês (ou o link `atual`).
        url: Destino `s3://bucket/prefixo`.
        parquets: Envia também as tabelas em `snapshot=AAAA-MM/table=nome/`.

    Raises:
        FileNotFoundError: Se a base do mês estiver incompleta.
        RuntimeError: Se o envio falhar.
    """
    bucket = Bucket.parse(url)
    month_dir = Path(month_dir).resolve()
    month = month_dir.name
    if not _MONTH_REGEX.fullmatch(month):
        raise ValueError(f"A pasta deveria ter o nome do mês (AAAA-MM): '{month}'.")
    files = list(_month_files(month_dir, parquets))
    for path, _ in files:
        if path.is_symlink() or not path.is_file():
            raise FileNotFoundError(f"Arquivo do mês ausente: '{path}'.")

    uploader = _Uploader(bucket)
    exceptions = importlib.import_module("botocore.exceptions")
    transfer_error = importlib.import_module("boto3.exceptions").Boto3Error
    try:
        entries = [uploader.send(path, key) for path, key in files]
        old = uploader.read_pointer()
        previous = old.get("anterior") if old.get("mes") == month else old.get("mes")
        pointer = {"mes": month, "anterior": previous, "arquivos": entries}
        uploader.write_pointer(pointer)
        expired = old.get("anterior")
        if expired not in (None, month, previous) and _MONTH_REGEX.fullmatch(expired):
            uploader.remove_base(expired)
    except (exceptions.BotoCoreError, exceptions.ClientError, transfer_error) as exc:
        raise RuntimeError(f"Envio para o bucket falhou: {exc}") from exc
    return pointer
