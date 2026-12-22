"""Repositório de persistência de checkpoints em manifesto JSON."""

import json
from pathlib import Path
from typing import Any, cast

from cnpydge.logging import get_logger
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)

LOGGER = get_logger("cnpydge.pipeline.checkpoint")


class JsonCheckpointManifestStore:
    """Implementa a persistência de checkpoints do pipeline em arquivo JSON."""

    def __init__(self, manifest_path: str | Path) -> None:
        """Inicializa o repositório de manifesto garantindo o carregamento do arquivo.

        Args:
            manifest_path: Caminho do arquivo JSON no sistema de arquivos.
        """
        self._path: Path = Path(manifest_path)
        self._state: dict[str, dict[str, Any]] = self._load()

    def _reject_symlinks(self) -> None:
        """Recusa leitura ou gravação quando o manifesto JSON ou seu .tmp é link simbólico."""
        for candidate in (self._path, self._path.with_suffix(".tmp")):
            if candidate.is_symlink():
                raise ValueError(
                    f"Manifesto de checkpoint recusado por ser link simbólico: '{candidate}'."
                )

    def _load(self) -> dict[str, dict[str, Any]]:
        """Carrega os dados persistidos do manifesto ou retorna dicionário vazio."""
        self._reject_symlinks()
        if self._path.is_file():
            try:
                data = json.loads(self._path.read_text(encoding="utf-8"))
                if isinstance(data, dict):
                    return cast(dict[str, dict[str, Any]], data)
                return {}
            except (json.JSONDecodeError, OSError) as err:
                LOGGER.warning(
                    "Manifesto de checkpoint corrompido ou inacessível em '%s': %s. Reiniciando estado em memória.",
                    self._path,
                    err,
                )
                return {}
        return {}

    def _persist(self) -> None:
        """Grava o estado atual de forma atômica utilizando um arquivo temporário."""
        self._reject_symlinks()
        self._path.parent.mkdir(parents=True, exist_ok=True)
        LOGGER.debug(
            "Persistindo manifesto de checkpoint com %d partições em '%s'.",
            len(self._state),
            self._path,
        )
        tmp_file = self._path.with_suffix(".tmp")
        tmp_file.write_text(
            json.dumps(self._state, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        self._reject_symlinks()
        tmp_file.replace(self._path)

    def get_partition_stage(self, partition_filename: str) -> RfbPartitionStage:
        """Retorna o estágio atual da partição ou PENDING_DOWNLOAD por padrão."""
        entry = self._state.get(partition_filename)
        if not entry:
            return RfbPartitionStage.PENDING_DOWNLOAD
        return RfbPartitionStage(entry["stage"])

    def record_partition_progress(self, record: PartitionProcessingRecord) -> None:
        """Grava os dados de auditoria da partição e sincroniza o manifesto no disco."""
        self._state[record.partition.remote_filename] = {
            "table": record.partition.table_canonical_name,
            "source": record.partition.fingerprint,
            "snapshot": record.partition.snapshot,
            "stage": str(record.stage),
            "parquet_path": str(record.parquet_output_path)
            if record.parquet_output_path
            else None,
            "rows_converted": record.rows_converted,
            "error_message": record.error_message,
        }
        self._persist()

    def is_partition_completed(self, partition_filename: str) -> bool:
        """Verifica se a partição já foi convertida para Parquet com sucesso."""
        return (
            self.get_partition_stage(partition_filename)
            == RfbPartitionStage.CONVERSION_COMPLETED
        )

    def is_current(self, partition: RfbTablePartition) -> bool:
        """Verifica se o conteúdo remoto atual desta partição já foi convertido.

        Registros sem origem (versões anteriores) são tratados como desatualizados.
        """
        name = partition.remote_filename
        return (
            self.is_partition_completed(name)
            and self._state[name].get("source") == partition.fingerprint
        )

    def list_completed_outputs(self) -> list[tuple[str, str, Path, int, str]]:
        """Lista (arquivo, tabela, Parquet, linhas, pasta de origem) já concluídos."""
        return [
            (
                name,
                entry["table"],
                Path(entry["parquet_path"]),
                entry["rows_converted"],
                entry.get("snapshot", ""),
            )
            for name, entry in self._state.items()
            if entry.get("parquet_path") and self.is_partition_completed(name)
        ]

    def get_completed_record(
        self, partition: RfbTablePartition
    ) -> PartitionProcessingRecord | None:
        """Recupera o registro de partição concluída preservado no manifesto JSON."""
        entry = self._state.get(partition.remote_filename)
        if (
            not entry
            or RfbPartitionStage(entry["stage"])
            != RfbPartitionStage.CONVERSION_COMPLETED
        ):
            return None

        raw_parquet_path = entry.get("parquet_path")
        parquet_path = (
            Path(raw_parquet_path) if isinstance(raw_parquet_path, str) else None
        )
        raw_rows = entry.get("rows_converted", 0)
        rows_converted = raw_rows if isinstance(raw_rows, int) else 0
        return PartitionProcessingRecord(
            partition=partition,
            stage=RfbPartitionStage.CONVERSION_COMPLETED,
            parquet_output_path=parquet_path,
            rows_converted=rows_converted,
        )
