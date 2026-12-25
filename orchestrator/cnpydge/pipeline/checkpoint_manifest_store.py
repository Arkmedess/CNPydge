"""Repositório de persistência de checkpoints em manifesto JSON."""

import json
from pathlib import Path
from typing import Any

from cnpydge.logging import get_logger
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
    validate_confined_parquet_path,
    validate_safe_remote_filename,
)

LOGGER = get_logger("cnpydge.pipeline.checkpoint")
_OPTIONAL_STR_FIELDS: tuple[str, ...] = ("source", "snapshot", "error_message")


class JsonCheckpointManifestStore:
    """Implementa a persistência de checkpoints do pipeline em arquivo JSON."""

    def __init__(
        self,
        manifest_path: str | Path,
        output_directory: str | Path | None = None,
    ) -> None:
        """Inicializa o repositório de manifesto validando integridade e confinamento.

        Args:
            manifest_path: Caminho do arquivo JSON no sistema de arquivos.
            output_directory: Diretório de saída permitido para caminhos Parquet registrados.
        """
        self._path: Path = Path(manifest_path)
        self._output_dir: Path = (
            Path(output_directory)
            if output_directory is not None
            else self._path.parent
        )
        self._state: dict[str, dict[str, Any]] = self._load()

    def _checkpoint_error(self, detail: str) -> ValueError:
        """Monta erro de validação do checkpoint com orientação explícita de recuperação."""
        return ValueError(
            f"Manifesto de checkpoint inválido ou corrompido em '{self._path}': {detail} "
            f"Para se recuperar, corrija ou remova o arquivo '{self._path}' "
            "(ou mova-o para backup) e execute o comando novamente."
        )

    def _reject_symlinks(self) -> None:
        """Recusa leitura ou gravação quando o manifesto JSON ou seu .tmp é link simbólico."""
        for candidate in (self._path, self._path.with_suffix(".tmp")):
            if candidate.is_symlink():
                raise ValueError(
                    f"Manifesto de checkpoint recusado por ser link simbólico: '{candidate}'."
                )

    def _validate_entry(self, partition_name: Any, entry: Any) -> dict[str, Any]:
        """Valida chave, estágio, tipos escalares e confinamento de parquet_path de um item."""
        if not isinstance(partition_name, str):
            raise self._checkpoint_error("chave de partição não é texto.")
        try:
            validate_safe_remote_filename(partition_name)
        except ValueError as err:
            raise self._checkpoint_error(str(err)) from err

        if not isinstance(entry, dict):
            raise self._checkpoint_error(
                f"a entrada de '{partition_name}' deve ser um objeto JSON."
            )

        raw_stage = entry.get("stage")
        if not isinstance(raw_stage, str):
            raise self._checkpoint_error(
                f"campo 'stage' ausente ou inválido em '{partition_name}'."
            )
        try:
            RfbPartitionStage(raw_stage)
        except ValueError as err:
            raise self._checkpoint_error(
                f"estágio desconhecido {raw_stage!r} em '{partition_name}'."
            ) from err

        raw_table = entry.get("table")
        if not isinstance(raw_table, str) or not raw_table.strip() or "\x00" in raw_table:
            raise self._checkpoint_error(
                f"campo 'table' ausente ou inválido em '{partition_name}'."
            )

        raw_rows = entry.get("rows_converted", 0)
        if isinstance(raw_rows, bool) or not isinstance(raw_rows, int) or raw_rows < 0:
            raise self._checkpoint_error(
                f"campo 'rows_converted' deve ser inteiro não negativo em '{partition_name}'."
            )

        self._validate_optional_entry_fields(partition_name, entry)
        return dict(entry)

    def _validate_optional_entry_fields(
        self, partition_name: str, entry: dict[str, Any]
    ) -> None:
        """Valida campos opcionais de metadados e o confinamento de parquet_path."""
        for field_name in _OPTIONAL_STR_FIELDS:
            val = entry.get(field_name)
            if val is not None and not isinstance(val, str):
                raise self._checkpoint_error(
                    f"campo '{field_name}' deve ser texto ou nulo em '{partition_name}'."
                )

        raw_parquet = entry.get("parquet_path")
        if raw_parquet is None:
            return
        if not isinstance(raw_parquet, str):
            raise self._checkpoint_error(
                f"campo 'parquet_path' deve ser texto ou nulo em '{partition_name}'."
            )
        try:
            validate_confined_parquet_path(Path(raw_parquet), self._output_dir)
        except ValueError as err:
            raise self._checkpoint_error(str(err)) from err

    def _load(self) -> dict[str, dict[str, Any]]:
        """Carrega e valida o manifesto persistido ou retorna dicionário vazio quando ausente."""
        self._reject_symlinks()
        if not self._path.exists():
            return {}
        if not self._path.is_file():
            raise self._checkpoint_error("o caminho não aponta para um arquivo regular.")
        try:
            data = json.loads(self._path.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError, OSError) as err:
            raise self._checkpoint_error(f"falha ao decodificar JSON ({err}).") from err

        if not isinstance(data, dict):
            raise self._checkpoint_error(
                "a estrutura raiz deve ser um objeto JSON mapeando partições."
            )

        validated: dict[str, dict[str, Any]] = {}
        for name, entry in data.items():
            validated[name] = self._validate_entry(name, entry)
        return validated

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
