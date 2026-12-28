"""Orquestrador da esteira unitária de ingestão e processamento da RFB."""

import hashlib
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Final

import cnpydge
from cnpydge.catalog import build_catalog_manifest, write_catalog_manifest
from cnpydge.logging import get_logger
from cnpydge.network import RetryPolicy, WebDavCrawler, download_file
from cnpydge.network.downloader import download_file as _canonical_download_file
from cnpydge.network.parallel_download import ConnectionBudget
from cnpydge.network.rfb_source import RFB_WEBDAV_URL
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.disk_cleanup_policy import create_disk_cleanup_policy
from cnpydge.pipeline.parquet_integrity import validate_completed_parquet
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
    validate_confined_parquet_path,
)
from cnpydge.pipeline.pipeline_contracts import (
    DiskCleanupPolicy,
    PartitionDiscoveryProvider,
    PipelineCheckpointStore,
    RfbArchiveExtractor,
)
from cnpydge.pipeline.webdav_partition_discovery import WebDavPartitionDiscoveryProvider
from cnpydge.pipeline.zip_archive_extractor import StandardZipArchiveExtractor
from cnpydge.pipeline.zip_direct_converter import convert_zip_to_parquet
from cnpydge.sinks.base_sink import DataSink

LOGGER = get_logger("cnpydge.pipeline.orchestrator")
_PIPELINE_STAGES: tuple[str, ...] = (
    "download",
    "extraction",
    "conversion",
    "sink_load",
    "finalization",
)


@dataclass(slots=True)
class _StageMetrics:
    """Acumulador de duração, volume em bytes e linhas de uma etapa da esteira."""

    duration_seconds: float = 0.0
    bytes_total: int = 0
    rows_total: int = 0

    def add(self, duration_s: float, byte_count: int, row_count: int = 0) -> None:
        self.duration_seconds += duration_s
        self.bytes_total += byte_count
        self.rows_total += row_count

    def to_dict(self) -> dict[str, float | int]:
        rate = (
            round(self.rows_total / self.duration_seconds, 2)
            if self.duration_seconds > 0
            else 0.0
        )
        return {
            "duration_seconds": round(self.duration_seconds, 6),
            "bytes": self.bytes_total,
            "rows": self.rows_total,
            "rows_per_second": rate,
        }


@dataclass(slots=True)
class _PipelineRunTelemetry:
    """Estado de métricas por execução de `run_pipeline()`."""

    stages: dict[str, _StageMetrics] = field(
        default_factory=lambda: {name: _StageMetrics() for name in _PIPELINE_STAGES}
    )
    partitions_skipped: int = 0


@dataclass(frozen=True, slots=True)
class _SinkLoadItem:
    """Descritor interno de uma partição Parquet pronta para consumo pelo DataSink."""

    partition_name: str
    table_name: str
    parquet_path: Path
    row_count: int


# A origem limita a velocidade de cada conexão, mas bloqueia por minutos quem faz pedidos demais.
DOWNLOAD_CONNECTIONS: Final = 4
DOWNLOAD_RETRY_POLICY: Final = RetryPolicy(
    max_attempts=8, base_delay_seconds=2.0, max_delay_seconds=120.0
)


def _default_pipeline_downloader(
    url: str,
    destination: Path,
    expected_size: int | None = None,
    budget: ConnectionBudget | None = None,
) -> Path:
    """Baixa partição da esteira exigindo assinatura binária ZIP válida."""
    if download_file is _canonical_download_file:
        return download_file(
            url,
            destination,
            verify_zip_signature=True,
            retry_policy=DOWNLOAD_RETRY_POLICY,
            budget=budget,
            expected_size=expected_size,
        )
    return download_file(url, destination)


class RfbPipelineOrchestrator:
    """Orquestra o ciclo de vida completo de descoberta, download, extração, conversão e descarte."""

    def __init__(
        self,
        output_directory: str | Path,
        working_directory: str | Path | None = None,
        retention_profile: DiskRetentionProfile = DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
        checkpoint_store: PipelineCheckpointStore | None = None,
        archive_extractor: RfbArchiveExtractor | None = None,
        cleanup_policy: DiskCleanupPolicy | None = None,
        downloader_fn: Callable[[str, Path], Path] | None = None,
        converter_fn: Callable[[str | Path, str | Path, str], int] | None = None,
        discovery_provider: PartitionDiscoveryProvider | None = None,
        crawler: WebDavCrawler | None = None,
        sink: DataSink | None = None,
    ) -> None:
        """Inicializa o orquestrador com injeção de dependências e configuração de diretórios."""
        self._output_dir: Path = Path(output_directory)
        self._work_dir: Path = (
            Path(working_directory)
            if working_directory
            else self._output_dir / ".tmp_work"
        )
        self._profile: DiskRetentionProfile = retention_profile

        self._checkpoint_store: PipelineCheckpointStore = (
            checkpoint_store
            or JsonCheckpointManifestStore(
                self._output_dir / "pipeline_checkpoint.json",
                output_directory=self._output_dir,
            )
        )
        self._extractor: RfbArchiveExtractor = (
            archive_extractor or StandardZipArchiveExtractor()
        )
        self._cleanup_policy: DiskCleanupPolicy = (
            cleanup_policy or create_disk_cleanup_policy(self._profile)
        )
        self._downloader_fn = downloader_fn
        self._budget = ConnectionBudget(DOWNLOAD_CONNECTIONS)
        self._converter_fn = converter_fn or cnpydge.to_parquet
        # Só há CSV em disco quando alguém precisa dele: etapa injetada ou perfil que o guarda.
        self._skips_csv: bool = (
            archive_extractor is None
            and converter_fn is None
            and retention_profile != DiskRetentionProfile.PERFORMANCE_BATCH_RETAIN
        )
        self._discovery_provider: PartitionDiscoveryProvider = (
            discovery_provider or WebDavPartitionDiscoveryProvider(crawler=crawler)
        )
        self._sink: DataSink | None = sink

        self._output_dir.mkdir(parents=True, exist_ok=True)
        self._work_dir.mkdir(parents=True, exist_ok=True)
        self._active_telemetry: _PipelineRunTelemetry | None = None

    def _record_stage(
        self,
        stage: str,
        duration_s: float,
        byte_count: int,
        row_count: int = 0,
        **extra_fields: Any,
    ) -> dict[str, Any]:
        """Acumula métricas na execução ativa e monta o dicionário estruturado do log."""
        if (
            self._active_telemetry is not None
            and stage in self._active_telemetry.stages
        ):
            self._active_telemetry.stages[stage].add(duration_s, byte_count, row_count)
        rows_per_s = round(row_count / duration_s, 2) if duration_s > 0 else 0.0
        return {
            "event": "stage_completed",
            "stage": stage,
            "duration_seconds": round(duration_s, 6),
            "bytes": byte_count,
            "rows": row_count,
            "rows_per_second": rows_per_s,
            **extra_fields,
        }

    def _prepare_download_path(self, partition: RfbTablePartition) -> Path:
        """Isola o download por versão remota para nunca retomar ou reusar outro mês.

        Downloads incompletos de outras versões são descartados; ZIPs completos ficam,
        porque o perfil de arquivamento os preserva de propósito.
        """
        name = partition.remote_filename
        key = hashlib.sha256(partition.fingerprint.encode()).hexdigest()[:12]
        current = self._work_dir / key
        for folder in (self._work_dir, *self._work_dir.glob("?" * 12)):
            if folder == current or not folder.is_dir():
                continue
            for stale_part in (folder / f"{name}.part", *folder.glob(f"{name}.*.part")):
                if stale_part.is_symlink():
                    raise ValueError(
                        f"Arquivo temporário recusado por ser link simbólico: '{stale_part}'."
                    )
                stale_part.unlink(missing_ok=True)
            if folder != self._work_dir and not any(folder.iterdir()):
                folder.rmdir()
        current.mkdir(parents=True, exist_ok=True)
        target_zip = current / name
        target_part = current / f"{name}.part"
        for candidate in (target_zip, target_part):
            if candidate.is_symlink():
                raise ValueError(
                    f"Destino de download recusado por ser link simbólico: '{candidate}'."
                )
        return target_zip

    def _download(self, partition: RfbTablePartition, destination: Path) -> None:
        """Usa o downloader injetado ou o padrão, que divide arquivos grandes em conexões."""
        if self._downloader_fn is not None:
            self._downloader_fn(partition.download_url, destination)
            return
        _default_pipeline_downloader(
            partition.download_url, destination, partition.size_bytes, self._budget
        )

    def _extract_csv(self, partition: RfbTablePartition, downloaded_zip: Path) -> Path:
        """Extrai o CSV do ZIP para o diretório de trabalho e registra a etapa."""
        LOGGER.info(
            "[%s] [2/3 EXTRAINDO] do arquivo compactado", partition.remote_filename
        )
        ext_start = time.perf_counter()
        extracted_csv = self._extractor.extract_csv_from_zip(
            downloaded_zip, self._work_dir
        )
        ext_elapsed = max(time.perf_counter() - ext_start, 1e-9)
        csv_bytes = extracted_csv.stat().st_size if extracted_csv.is_file() else 0
        LOGGER.info(
            "[%s] Extração concluída (%d bytes em %.3fs).",
            partition.remote_filename,
            csv_bytes,
            ext_elapsed,
            extra=self._record_stage(
                "extraction",
                ext_elapsed,
                csv_bytes,
                partition=partition.remote_filename,
                table=partition.table_canonical_name,
            ),
        )
        return extracted_csv

    def process_partition(
        self, partition: RfbTablePartition
    ) -> PartitionProcessingRecord:
        """Processa uma única partição através da esteira unitária com observabilidade pontual."""
        record = PartitionProcessingRecord(
            partition=partition,
            stage=RfbPartitionStage.PENDING_DOWNLOAD,
        )

        if self._checkpoint_store.is_current(partition):
            if self._active_telemetry is not None:
                self._active_telemetry.partitions_skipped += 1
            LOGGER.info(
                "Partição já concluída no manifesto [SKIP]: '%s'",
                partition.remote_filename,
                extra={
                    "event": "partition_skipped",
                    "partition": partition.remote_filename,
                    "table": partition.table_canonical_name,
                },
            )
            return self._resolve_skipped_record(partition, record)

        downloaded_zip: Path = self._prepare_download_path(partition)
        extracted_csv: Path | None = None

        try:
            # 1. Download
            LOGGER.info(
                "[%s] [1/3 BAIXANDO] -> '%s'",
                partition.remote_filename,
                downloaded_zip.name,
            )
            dl_start = time.perf_counter()
            self._download(partition, downloaded_zip)
            dl_elapsed = max(time.perf_counter() - dl_start, 1e-9)
            zip_bytes = (
                downloaded_zip.stat().st_size
                if downloaded_zip.is_file()
                else (partition.size_bytes or 0)
            )
            record.stage = RfbPartitionStage.DOWNLOAD_COMPLETED
            LOGGER.info(
                "[%s] Download concluído (%d bytes em %.3fs).",
                partition.remote_filename,
                zip_bytes,
                dl_elapsed,
                extra=self._record_stage(
                    "download",
                    dl_elapsed,
                    zip_bytes,
                    partition=partition.remote_filename,
                    table=partition.table_canonical_name,
                ),
            )

            if not self._skips_csv:
                extracted_csv = self._extract_csv(partition, downloaded_zip)
                record.stage = RfbPartitionStage.EXTRACTION_COMPLETED
                self._cleanup_policy.cleanup_downloaded_zip(downloaded_zip)

            # Conversão Parquet e descarte do arquivo de origem
            parquet_name = f"{Path(partition.remote_filename).stem.lower()}.parquet"
            target_parquet = self._output_dir / parquet_name
            if target_parquet.is_symlink():
                raise ValueError(
                    f"Destino Parquet recusado por ser link simbólico: '{target_parquet}'."
                )
            LOGGER.info(
                "[%s] [3/3 CONVERTENDO] -> '%s'",
                partition.remote_filename,
                target_parquet.name,
            )
            conv_start = time.perf_counter()
            if extracted_csv is None:
                rows, csv_bytes = convert_zip_to_parquet(
                    downloaded_zip, target_parquet, partition.table_canonical_name
                )
            else:
                csv_bytes = (
                    extracted_csv.stat().st_size if extracted_csv.is_file() else 0
                )
                rows = self._converter_fn(
                    extracted_csv, target_parquet, partition.table_canonical_name
                )
            conv_elapsed = max(time.perf_counter() - conv_start, 1e-9)
            parquet_bytes = (
                target_parquet.stat().st_size if target_parquet.is_file() else 0
            )

            record.stage = RfbPartitionStage.CONVERSION_COMPLETED
            record.rows_converted = rows
            record.parquet_output_path = target_parquet
            if extracted_csv is None:
                self._cleanup_policy.cleanup_downloaded_zip(downloaded_zip)
            else:
                self._cleanup_policy.cleanup_extracted_csv(extracted_csv)

            self._checkpoint_store.record_partition_progress(record)
            conv_extra = self._record_stage(
                "conversion",
                conv_elapsed,
                parquet_bytes,
                row_count=rows,
                input_bytes=csv_bytes,
                partition=partition.remote_filename,
                table=partition.table_canonical_name,
            )
            LOGGER.info(
                "[%s] [CONCLUÍDO] %d linhas gravadas com sucesso (%d bytes em %.3fs, %.1f linhas/s).",
                partition.remote_filename,
                rows,
                parquet_bytes,
                conv_elapsed,
                conv_extra["rows_per_second"],
                extra=conv_extra,
            )
            return record

        except Exception as err:
            LOGGER.exception(
                "[%s] [FALHA NA ESTEIRA]",
                partition.remote_filename,
            )
            record.stage = RfbPartitionStage.PROCESSING_FAILED
            record.error_message = str(err)
            self._checkpoint_store.record_partition_progress(record)

            # Limpeza defensiva de artefatos temporários em caso de exceção
            if not downloaded_zip.is_symlink():
                downloaded_zip.unlink(missing_ok=True)
            if extracted_csv is not None and not extracted_csv.is_symlink():
                extracted_csv.unlink(missing_ok=True)
            raise

    def run_pipeline(
        self,
        base_url: str = RFB_WEBDAV_URL,
        table_filter: list[str] | None = None,
        max_partitions: int | None = None,
    ) -> list[PartitionProcessingRecord]:
        """Descobre os recursos via provedor configurado e executa a esteira sequencial unitária."""
        pipeline_start = time.perf_counter()
        telemetry = _PipelineRunTelemetry()
        self._active_telemetry = telemetry
        sink_initialized = False

        try:
            LOGGER.info(
                "Iniciando descoberta de partições no endpoint/localização: '%s'",
                base_url,
            )
            partitions: list[RfbTablePartition] = (
                self._discovery_provider.discover_partitions(
                    target_location=base_url,
                    table_filter=table_filter,
                    max_partitions=max_partitions,
                )
            )
            if not partitions:
                raise ValueError(
                    f"Listagem remota vazia em '{base_url}': 0 partições selecionadas para processamento."
                )

            if self._sink is not None:
                self._sink.initialize(self._output_dir)
                sink_initialized = True

            LOGGER.info(
                "Total de partições selecionadas para ingestão: %d", len(partitions)
            )
            results: list[PartitionProcessingRecord] = []
            for partition in partitions:
                record = self.process_partition(partition)
                self._notify_sink_partition(record)
                results.append(record)

            if self._sink is not None:
                self._restore_sink_partitions(self._sink, results)

            fin_start = time.perf_counter()
            manifest = build_catalog_manifest(
                records=results,
                output_directory=self._output_dir,
                source_url=base_url,
                retention_profile=str(self._profile),
            )
            catalog_path = write_catalog_manifest(
                manifest,
                self._output_dir / "catalog.json",
            )
            if self._sink is not None:
                self._sink.finalize(manifest)
            fin_elapsed = max(time.perf_counter() - fin_start, 1e-9)
            fin_bytes = self._compute_finalization_bytes(catalog_path)
            fin_extra = self._record_stage(
                "finalization",
                fin_elapsed,
                fin_bytes,
                row_count=manifest.total_rows,
            )
            LOGGER.info(
                "Finalização concluída (%d linhas, %d bytes em %.3fs).",
                manifest.total_rows,
                fin_bytes,
                fin_elapsed,
                extra=fin_extra,
            )
        except Exception:
            if self._sink is not None and sink_initialized:
                self._sink.rollback()
            raise
        finally:
            self._active_telemetry = None

        total_elapsed = max(time.perf_counter() - pipeline_start, 1e-9)
        total_rows = manifest.total_rows
        total_bytes = manifest.total_parquet_bytes or fin_bytes
        rows_per_s = round(total_rows / total_elapsed, 2)
        LOGGER.info(
            "Esteira de ingestão concluída: %d partições processadas (%d linhas em %.3fs, %.1f linhas/s); catálogo salvo em '%s'.",
            len(results),
            total_rows,
            total_elapsed,
            rows_per_s,
            catalog_path,
            extra={
                "event": "pipeline_summary",
                "duration_seconds": round(total_elapsed, 6),
                "partitions_total": len(results),
                "partitions_skipped": telemetry.partitions_skipped,
                "bytes": total_bytes,
                "rows": total_rows,
                "rows_per_second": rows_per_s,
                "stages": {
                    stage_name: metrics.to_dict()
                    for stage_name, metrics in telemetry.stages.items()
                },
            },
        )
        return results

    def _compute_finalization_bytes(self, catalog_path: Path) -> int:
        """Soma os bytes gravados na etapa de finalização (catalog.json e arquivo do sink, quando aplicável)."""
        total = catalog_path.stat().st_size if catalog_path.is_file() else 0
        db_path = getattr(self._sink, "database_path", None)
        if isinstance(db_path, Path) and db_path.is_file():
            total += db_path.stat().st_size
        return total

    def _consume_with_telemetry(
        self,
        sink: DataSink,
        item: _SinkLoadItem,
    ) -> None:
        """Encaminha uma partição Parquet ao sink registrando métricas da etapa `sink_load`."""
        parquet_bytes = (
            item.parquet_path.stat().st_size if item.parquet_path.is_file() else 0
        )
        start = time.perf_counter()
        sink.consume_partition(item.table_name, item.parquet_path, item.row_count)
        elapsed = max(time.perf_counter() - start, 1e-9)
        extra = self._record_stage(
            "sink_load",
            elapsed,
            parquet_bytes,
            row_count=item.row_count,
            partition=item.partition_name,
            table=item.table_name,
        )
        LOGGER.info(
            "[%s] Carga no sink '%s' concluída (%d linhas, %d bytes em %.3fs).",
            item.partition_name,
            item.table_name,
            item.row_count,
            parquet_bytes,
            elapsed,
            extra=extra,
        )

    def _notify_sink_partition(self, record: PartitionProcessingRecord) -> None:
        """Notifica o DataSink injetado sobre uma partição concluída ou restaurada do checkpoint."""
        if self._sink is None or record.stage != RfbPartitionStage.CONVERSION_COMPLETED:
            return
        parquet_path = (
            record.parquet_output_path
            if record.parquet_output_path is not None
            else self._output_dir
            / f"{Path(record.partition.remote_filename).stem.lower()}.parquet"
        )
        validate_confined_parquet_path(parquet_path, self._output_dir)
        self._consume_with_telemetry(
            self._sink,
            _SinkLoadItem(
                partition_name=record.partition.remote_filename,
                table_name=record.partition.table_canonical_name,
                parquet_path=parquet_path,
                row_count=record.rows_converted,
            ),
        )

    def _restore_sink_partitions(
        self, sink: DataSink, records: list[PartitionProcessingRecord]
    ) -> None:
        """Devolve ao sink as partições antigas das tabelas tocadas nesta execução.

        O sink recria cada tabela do zero; sem isso, uma execução parcial a encolheria.
        """
        processed = {record.partition.remote_filename for record in records}
        touched = {record.partition.table_canonical_name for record in records}
        snapshots = {record.partition.snapshot for record in records}
        list_outputs = getattr(self._checkpoint_store, "list_completed_outputs", None)
        if not callable(list_outputs):
            return
        raw_outputs = list_outputs()
        if not isinstance(raw_outputs, (list, tuple)):
            return
        for (
            name,
            table,
            parquet,
            rows,
            snapshot,
        ) in raw_outputs:
            # Partições de outro mês ficam de fora: a tabela nunca mistura bases.
            if name in processed or table not in touched or snapshot not in snapshots:
                continue
            parquet_path = validate_confined_parquet_path(
                Path(parquet), self._output_dir
            )
            if not parquet_path.is_file():
                LOGGER.warning(
                    "Parquet de '%s' não existe mais; fora do banco: '%s'",
                    name,
                    parquet_path,
                )
                continue
            validate_completed_parquet(parquet_path, table)
            self._consume_with_telemetry(
                sink,
                _SinkLoadItem(
                    partition_name=name,
                    table_name=table,
                    parquet_path=parquet_path,
                    row_count=rows,
                ),
            )

    def _resolve_skipped_record(
        self,
        partition: RfbTablePartition,
        fallback_record: PartitionProcessingRecord,
    ) -> PartitionProcessingRecord:
        """Restaura e valida arquivo Parquet de partição já marcada como concluída no checkpoint."""
        default_parquet = (
            self._output_dir / f"{Path(partition.remote_filename).stem.lower()}.parquet"
        )
        completed_getter = getattr(self._checkpoint_store, "get_completed_record", None)
        if callable(completed_getter):
            completed_record = completed_getter(partition)
            if isinstance(completed_record, PartitionProcessingRecord):
                target_parquet = validate_confined_parquet_path(
                    completed_record.parquet_output_path or default_parquet,
                    self._output_dir,
                )
                validate_completed_parquet(
                    target_parquet, partition.table_canonical_name
                )
                completed_record.parquet_output_path = target_parquet
                return completed_record

        fallback_parquet = validate_confined_parquet_path(
            default_parquet,
            self._output_dir,
        )
        footer_rows = validate_completed_parquet(
            fallback_parquet, partition.table_canonical_name
        )
        fallback_record.stage = RfbPartitionStage.CONVERSION_COMPLETED
        fallback_record.parquet_output_path = fallback_parquet
        if fallback_record.rows_converted == 0 and footer_rows > 0:
            fallback_record.rows_converted = footer_rows
        return fallback_record
