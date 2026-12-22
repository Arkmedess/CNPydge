"""Construtor e serializador do manifesto formal de catálogo (catalog.json)."""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Final

from cnpydge._core import version as _core_version
from cnpydge.logging import get_logger
from cnpydge.network.rfb_source import RFB_WEBDAV_URL
from cnpydge.pipeline.parquet_integrity import validate_completed_parquet
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    validate_confined_parquet_path,
)

LOGGER = get_logger("cnpydge.catalog.manifest_builder")

CATALOG_SCHEMA_VERSION: Final[str] = "1.0"
_SHA256_CHUNK_SIZE_BYTES: Final[int] = 1024 * 1024  # 1 MB


@dataclass(frozen=True, slots=True)
class CatalogPartitionEntry:
    """Entrada imutável descrevendo uma partição Parquet gerada pelo pipeline."""

    remote_filename: str
    table: str
    parquet_filename: str
    rows_converted: int
    parquet_size_bytes: int
    sha256: str
    source_url: str
    source_size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        """Serializa a entrada da partição para dicionário JSON compatível."""
        return {
            "remote_filename": self.remote_filename,
            "table": self.table,
            "parquet_filename": self.parquet_filename,
            "rows_converted": self.rows_converted,
            "parquet_size_bytes": self.parquet_size_bytes,
            "sha256": self.sha256,
            "source_url": self.source_url,
            "source_size_bytes": self.source_size_bytes,
        }


@dataclass(frozen=True, slots=True)
class CatalogTableSummary:
    """Resumo agregado por tabela canônica no manifesto de saída."""

    table: str
    partitions_count: int
    total_rows: int
    total_parquet_bytes: int
    files: list[str]

    def to_dict(self) -> dict[str, Any]:
        """Serializa o resumo agregado da tabela para dicionário JSON compatível."""
        return {
            "table": self.table,
            "partitions_count": self.partitions_count,
            "total_rows": self.total_rows,
            "total_parquet_bytes": self.total_parquet_bytes,
            "files": list(self.files),
        }


@dataclass(frozen=True, slots=True)
class DataCatalogManifest:
    """Contrato formal e autodescritivo do conjunto de dados Parquet gerado."""

    schema_version: str
    engine_version: str
    generated_at: str
    source_url: str
    retention_profile: str
    total_partitions: int
    total_rows: int
    total_parquet_bytes: int
    tables: dict[str, CatalogTableSummary]
    partitions: list[CatalogPartitionEntry]

    def to_dict(self) -> dict[str, Any]:
        """Serializa o manifesto completo do catálogo para estrutura JSON."""
        return {
            "schema_version": self.schema_version,
            "engine_version": self.engine_version,
            "generated_at": self.generated_at,
            "source_url": self.source_url,
            "retention_profile": self.retention_profile,
            "total_partitions": self.total_partitions,
            "total_rows": self.total_rows,
            "total_parquet_bytes": self.total_parquet_bytes,
            "tables": {
                name: summary.to_dict() for name, summary in self.tables.items()
            },
            "partitions": [entry.to_dict() for entry in self.partitions],
        }


def compute_file_sha256(file_path: Path) -> str:
    """Calcula o digest SHA-256 em streaming para evitar carregar o arquivo em RAM."""
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        while chunk := handle.read(_SHA256_CHUNK_SIZE_BYTES):
            digest.update(chunk)
    return digest.hexdigest()


def _resolve_parquet_filename(parquet_path: Path, output_dir: Path) -> str:
    """Retorna o caminho relativo POSIX da partição validada dentro do diretório de saída."""
    validate_confined_parquet_path(parquet_path, output_dir)
    return parquet_path.resolve().relative_to(output_dir.resolve()).as_posix()


def _resolve_partition_entry(
    record: PartitionProcessingRecord,
    output_dir: Path,
) -> CatalogPartitionEntry | None:
    """Converte um registro concluído do pipeline em entrada auditável de catálogo."""
    if record.stage != RfbPartitionStage.CONVERSION_COMPLETED:
        return None

    parquet_path = (
        record.parquet_output_path
        if record.parquet_output_path is not None
        else output_dir
        / f"{Path(record.partition.remote_filename).stem.lower()}.parquet"
    )
    validate_confined_parquet_path(parquet_path, output_dir)
    if not parquet_path.is_file():
        if record.rows_converted > 0:
            raise FileNotFoundError(
                f"Arquivo Parquet ausente para partição concluída: '{parquet_path}'."
            )
        LOGGER.debug(
            "Partição '%s' concluída com 0 linhas e sem arquivo Parquet físico; omitida do catálogo.",
            record.partition.remote_filename,
        )
        return None

    validate_completed_parquet(parquet_path, record.partition.table_canonical_name)
    return CatalogPartitionEntry(
        remote_filename=record.partition.remote_filename,
        table=record.partition.table_canonical_name,
        parquet_filename=_resolve_parquet_filename(parquet_path, output_dir),
        rows_converted=record.rows_converted,
        parquet_size_bytes=parquet_path.stat().st_size,
        sha256=compute_file_sha256(parquet_path),
        source_url=record.partition.download_url,
        source_size_bytes=record.partition.size_bytes,
    )


def _aggregate_tables(
    entries: Sequence[CatalogPartitionEntry],
) -> dict[str, CatalogTableSummary]:
    """Agrupa entradas de partições por tabela canônica preservando ordem determinística."""
    grouped: dict[str, list[CatalogPartitionEntry]] = {}
    for entry in entries:
        grouped.setdefault(entry.table, []).append(entry)

    summaries: dict[str, CatalogTableSummary] = {}
    for table_name in sorted(grouped):
        table_entries = grouped[table_name]
        summaries[table_name] = CatalogTableSummary(
            table=table_name,
            partitions_count=len(table_entries),
            total_rows=sum(item.rows_converted for item in table_entries),
            total_parquet_bytes=sum(item.parquet_size_bytes for item in table_entries),
            files=[item.parquet_filename for item in table_entries],
        )
    return summaries


def build_catalog_manifest(
    records: Sequence[PartitionProcessingRecord],
    output_directory: str | Path,
    source_url: str = RFB_WEBDAV_URL,
    retention_profile: str = "balanced_rolling_eviction",
    generated_at: str | None = None,
    engine_version: str | None = None,
) -> DataCatalogManifest:
    """Constrói o manifesto formal de catálogo a partir dos registros do pipeline.

    Args:
        records: Sequência de registros de processamento retornados pelo orquestrador.
        output_directory: Diretório raiz onde os arquivos Parquet foram persistidos.
        source_url: URL ou localização de origem dos dados da Receita Federal.
        retention_profile: Perfil de retenção em disco adotado na execução.
        generated_at: Timestamp ISO 8601 UTC explícito (útil para determinismo em testes).
            Quando omitido, utiliza o instante UTC corrente.
        engine_version: Versão semântica explícita do motor. Quando omitida, consulta
            `cnpydge._core.version()`.

    Returns:
        Instância imutável de `DataCatalogManifest` com agregações e hashes SHA-256.

    Raises:
        FileNotFoundError: Se uma partição concluída com linhas convertidas não possuir
            o arquivo Parquet correspondente no disco.
    """
    output_dir = Path(output_directory)
    resolved_timestamp = (
        generated_at
        if generated_at is not None
        else datetime.now(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    )
    resolved_version = engine_version if engine_version is not None else _core_version()

    entries: list[CatalogPartitionEntry] = []
    for record in records:
        entry = _resolve_partition_entry(record, output_dir)
        if entry is not None:
            entries.append(entry)

    tables = _aggregate_tables(entries)
    return DataCatalogManifest(
        schema_version=CATALOG_SCHEMA_VERSION,
        engine_version=resolved_version,
        generated_at=resolved_timestamp,
        source_url=source_url,
        retention_profile=retention_profile,
        total_partitions=len(entries),
        total_rows=sum(entry.rows_converted for entry in entries),
        total_parquet_bytes=sum(entry.parquet_size_bytes for entry in entries),
        tables=tables,
        partitions=entries,
    )


def write_catalog_manifest(
    manifest: DataCatalogManifest,
    catalog_path: str | Path,
) -> Path:
    """Persiste o manifesto `catalog.json` no disco de forma atômica via arquivo `.tmp`.

    Args:
        manifest: Estrutura formal do catálogo construída por `build_catalog_manifest`.
        catalog_path: Caminho de destino do arquivo JSON (ex.: `output/catalog.json`).

    Returns:
        Caminho resolvido do arquivo `catalog.json` gravado.
    """
    target_path = Path(catalog_path)
    tmp_path = target_path.with_suffix(".tmp")
    for candidate in (target_path, tmp_path):
        if candidate.is_symlink():
            raise ValueError(
                f"Destino do catálogo recusado por ser link simbólico: '{candidate}'."
            )
    target_path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(manifest.to_dict(), indent=2, ensure_ascii=False)
    tmp_path.write_text(f"{payload}\n", encoding="utf-8")
    for candidate in (target_path, tmp_path):
        if candidate.is_symlink():
            raise ValueError(
                f"Destino do catálogo recusado por ser link simbólico: '{candidate}'."
            )
    tmp_path.replace(target_path)
    return target_path
