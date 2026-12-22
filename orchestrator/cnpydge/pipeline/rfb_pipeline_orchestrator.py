"""Orquestrador da esteira unitária de ingestão e processamento da RFB."""

from collections.abc import Callable
from pathlib import Path

import cnpydge
from cnpydge.catalog import build_catalog_manifest, write_catalog_manifest
from cnpydge.logging import get_logger
from cnpydge.network import WebDavCrawler, download_file
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.disk_cleanup_policy import create_disk_cleanup_policy
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)
from cnpydge.pipeline.pipeline_contracts import (
    DiskCleanupPolicy,
    PartitionDiscoveryProvider,
    PipelineCheckpointStore,
    RfbArchiveExtractor,
)
from cnpydge.pipeline.webdav_partition_discovery import WebDavPartitionDiscoveryProvider
from cnpydge.pipeline.zip_archive_extractor import StandardZipArchiveExtractor
from cnpydge.sinks.base_sink import DataSink

LOGGER = get_logger("cnpydge.pipeline.orchestrator")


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
                self._output_dir / "pipeline_checkpoint.json"
            )
        )
        self._extractor: RfbArchiveExtractor = (
            archive_extractor or StandardZipArchiveExtractor()
        )
        self._cleanup_policy: DiskCleanupPolicy = (
            cleanup_policy or create_disk_cleanup_policy(self._profile)
        )
        self._downloader_fn = downloader_fn or download_file
        self._converter_fn = converter_fn or cnpydge.to_parquet
        self._discovery_provider: PartitionDiscoveryProvider = (
            discovery_provider or WebDavPartitionDiscoveryProvider(crawler=crawler)
        )
        self._sink: DataSink | None = sink

        self._output_dir.mkdir(parents=True, exist_ok=True)
        self._work_dir.mkdir(parents=True, exist_ok=True)

    def process_partition(
        self, partition: RfbTablePartition
    ) -> PartitionProcessingRecord:
        """Processa uma única partição através da esteira unitária com observabilidade pontual."""
        record = PartitionProcessingRecord(
            partition=partition,
            stage=RfbPartitionStage.PENDING_DOWNLOAD,
        )

        if self._checkpoint_store.is_partition_completed(partition.remote_filename):
            LOGGER.info(
                "Partição já concluída no manifesto [SKIP]: '%s'",
                partition.remote_filename,
            )
            return self._resolve_skipped_record(partition, record)

        downloaded_zip: Path = self._work_dir / partition.remote_filename
        extracted_csv: Path | None = None

        try:
            # 1. Download
            LOGGER.info(
                "[%s] [1/3 BAIXANDO] -> '%s'",
                partition.remote_filename,
                downloaded_zip.name,
            )
            self._downloader_fn(partition.download_url, downloaded_zip)
            record.stage = RfbPartitionStage.DOWNLOAD_COMPLETED

            # 2. Extração e descarte imediato do ZIP
            LOGGER.info(
                "[%s] [2/3 EXTRAINDO] do arquivo compactado", partition.remote_filename
            )
            extracted_csv = self._extractor.extract_csv_from_zip(
                downloaded_zip, self._work_dir
            )
            record.stage = RfbPartitionStage.EXTRACTION_COMPLETED
            self._cleanup_policy.cleanup_downloaded_zip(downloaded_zip)

            # 3. Conversão Parquet e descarte do CSV
            parquet_name = f"{Path(partition.remote_filename).stem.lower()}.parquet"
            target_parquet = self._output_dir / parquet_name
            LOGGER.info(
                "[%s] [3/3 CONVERTENDO] -> '%s'",
                partition.remote_filename,
                target_parquet.name,
            )
            rows = self._converter_fn(
                extracted_csv, target_parquet, partition.table_canonical_name
            )

            record.stage = RfbPartitionStage.CONVERSION_COMPLETED
            record.rows_converted = rows
            record.parquet_output_path = target_parquet
            self._cleanup_policy.cleanup_extracted_csv(extracted_csv)

            self._checkpoint_store.record_partition_progress(record)
            LOGGER.info(
                "[%s] [CONCLUÍDO] %d linhas gravadas com sucesso.",
                partition.remote_filename,
                rows,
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
            downloaded_zip.unlink(missing_ok=True)
            if extracted_csv is not None:
                extracted_csv.unlink(missing_ok=True)
            raise

    def run_pipeline(
        self,
        base_url: str = "https://dadosabertos.rfb.gov.br/CNPJ/",
        table_filter: list[str] | None = None,
        max_partitions: int | None = None,
    ) -> list[PartitionProcessingRecord]:
        """Descobre os recursos via provedor configurado e executa a esteira sequencial unitária."""
        if self._sink is not None:
            self._sink.initialize(self._output_dir)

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

            LOGGER.info(
                "Total de partições selecionadas para ingestão: %d", len(partitions)
            )
            results: list[PartitionProcessingRecord] = []
            for partition in partitions:
                record = self.process_partition(partition)
                self._notify_sink_partition(record)
                results.append(record)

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
                self._restore_sink_partitions(self._sink, results)
                self._sink.finalize(manifest)
        except Exception:
            if self._sink is not None:
                self._sink.rollback()
            raise

        LOGGER.info(
            "Esteira de ingestão concluída: %d partições processadas; catálogo salvo em '%s'.",
            len(results),
            catalog_path,
        )
        return results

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
        self._sink.consume_partition(
            record.partition.table_canonical_name,
            parquet_path,
            record.rows_converted,
        )

    def _restore_sink_partitions(
        self, sink: DataSink, records: list[PartitionProcessingRecord]
    ) -> None:
        """Devolve ao sink as partições antigas das tabelas tocadas nesta execução.

        O sink recria cada tabela do zero; sem isso, uma execução parcial a encolheria.
        """
        processed = {record.partition.remote_filename for record in records}
        touched = {record.partition.table_canonical_name for record in records}
        for (
            name,
            table,
            parquet,
            rows,
        ) in self._checkpoint_store.list_completed_outputs():
            if name in processed or table not in touched:
                continue
            parquet_path = self._output_dir / parquet.name
            if not parquet_path.is_file():
                LOGGER.warning(
                    "Parquet de '%s' não existe mais; fora do banco: '%s'",
                    name,
                    parquet_path,
                )
                continue
            sink.consume_partition(table, parquet_path, rows)

    def _resolve_skipped_record(
        self,
        partition: RfbTablePartition,
        fallback_record: PartitionProcessingRecord,
    ) -> PartitionProcessingRecord:
        """Restaura métricas e caminho Parquet de partição já concluída no checkpoint."""
        completed_getter = getattr(self._checkpoint_store, "get_completed_record", None)
        if callable(completed_getter):
            completed_record = completed_getter(partition)
            if isinstance(completed_record, PartitionProcessingRecord):
                return completed_record

        fallback_record.stage = RfbPartitionStage.CONVERSION_COMPLETED
        fallback_parquet = (
            self._output_dir / f"{Path(partition.remote_filename).stem.lower()}.parquet"
        )
        if fallback_parquet.is_file():
            fallback_record.parquet_output_path = fallback_parquet
        return fallback_record
