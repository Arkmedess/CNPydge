"""Modelos e enums de domínio declarativos para o pipeline de dados da RFB."""

from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path


class DiskRetentionProfile(StrEnum):
    """Perfil declarativo de retenção de armazenamento em disco temporário."""

    BALANCED_ROLLING_EVICTION = "balanced_rolling_eviction"
    PERFORMANCE_BATCH_RETAIN = "performance_batch_retain"
    ARCHIVAL_PERMANENT_ZIP = "archival_permanent_zip"


class RfbPartitionStage(StrEnum):
    """Estágio do ciclo de vida operacional de uma partição da Receita Federal."""

    PENDING_DOWNLOAD = "pending_download"
    DOWNLOAD_COMPLETED = "download_completed"
    EXTRACTION_COMPLETED = "extraction_completed"
    CONVERSION_COMPLETED = "conversion_completed"
    PROCESSING_FAILED = "processing_failed"


def validate_safe_remote_filename(filename: str) -> str:
    """Garante que o nome remoto de partição seja um nome simples, sem separadores ou controle."""
    if (
        not filename
        or filename in {".", ".."}
        or ".." in filename
        or "/" in filename
        or "\\" in filename
        or ":" in filename
        or any(ord(ch) < 32 or 0x7F <= ord(ch) <= 0x9F for ch in filename)
    ):
        raise ValueError(f"Nome de arquivo remoto inseguro recusado: {filename!r}.")
    return filename


def validate_confined_parquet_path(parquet_path: Path, output_dir: Path) -> Path:
    """Garante que o arquivo Parquet não seja link simbólico e esteja dentro de output_dir."""
    raw_str = str(parquet_path)
    if not raw_str.strip() or "\x00" in raw_str or ".." in parquet_path.parts:
        raise ValueError(
            f"Caminho Parquet inválido ou fora do diretório de saída '{output_dir}': '{parquet_path}'."
        )
    if parquet_path.is_symlink():
        raise ValueError(
            f"Arquivo Parquet recusado por ser link simbólico: '{parquet_path}'."
        )
    resolved_output = output_dir.resolve()
    resolved_candidate = parquet_path.resolve()
    if (
        resolved_candidate == resolved_output
        or not resolved_candidate.is_relative_to(resolved_output)
    ):
        raise ValueError(
            f"Caminho Parquet '{parquet_path}' está fora do diretório de saída '{output_dir}'."
        )
    return parquet_path


@dataclass(frozen=True, slots=True)
class RfbTablePartition:
    """Metadados imutáveis de uma partição de tabela remota da Receita Federal."""

    remote_filename: str
    table_canonical_name: str
    download_url: str
    size_bytes: int = 0
    last_modified: str = ""

    def __post_init__(self) -> None:
        """Recusa nomes remotos com path traversal, separadores ou caracteres de controle."""
        validate_safe_remote_filename(self.remote_filename)

    @property
    def snapshot(self) -> str:
        """Pasta remota de origem; na RFB, identifica o mês publicado."""
        return self.download_url.rsplit("/", 1)[0]

    @property
    def fingerprint(self) -> str:
        """Identifica o conteúdo remoto, já que os nomes se repetem a cada mês."""
        return f"{self.download_url}|{self.size_bytes}|{self.last_modified}"


@dataclass(slots=True)
class PartitionProcessingRecord:
    """Registro mutável de estado e auditoria de uma partição no pipeline."""

    partition: RfbTablePartition
    stage: RfbPartitionStage
    parquet_output_path: Path | None = None
    rows_converted: int = 0
    error_message: str | None = None


_DEFAULT_RFB_PREFIX_MAP: dict[str, str] = {
    "empresa": "empresas",
    "estabele": "estabelecimentos",
    "socio": "socios",
    "simples": "simples",
    "cnae": "cnaes",
    "motivo": "motivos",
    "municipio": "municipios",
    "natureza": "naturezas",
    "pais": "paises",
    "qualifica": "qualificacoes",
}


@dataclass(frozen=True, slots=True)
class RfbTableRegistry:
    """Catálogo canônico e regras de inferência de tabelas públicas da Receita Federal."""

    prefix_map: dict[str, str] = field(default_factory=lambda: dict(_DEFAULT_RFB_PREFIX_MAP))

    def infer_table_kind(self, filename: str) -> str | None:
        """Infere o identificador canônico da tabela a partir do nome do arquivo.

        Args:
            filename: Nome do arquivo (ex.: 'Empresas0.zip').

        Returns:
            Nome canônico da tabela (ex.: 'empresas') ou None caso não mapeado.
        """
        lower_name: str = filename.lower()
        for prefix, table in self.prefix_map.items():
            if prefix in lower_name:
                return table
        return None
