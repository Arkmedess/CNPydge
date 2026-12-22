"""Pacote de orquestração do CNPydge com motor nativo em Rust."""

from cnpydge._core import version
from cnpydge.api import TableKindStr, run_pipeline, to_parquet
from cnpydge.catalog import (
    DataCatalogManifest,
    build_catalog_manifest,
    write_catalog_manifest,
)
from cnpydge.logging import get_logger, setup_logging
from cnpydge.network import (
    NetworkPayloadError,
    RemoteFileMetadata,
    RetryPolicy,
    WebDavCrawler,
    download_file,
    download_files_concurrently,
)
from cnpydge.pipeline import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbPipelineOrchestrator,
    RfbTablePartition,
)
from cnpydge.sinks import DataSink, DuckDbSink, DuckDbSinkMode

__all__: list[str] = [
    "DataCatalogManifest",
    "DataSink",
    "DiskRetentionProfile",
    "DuckDbSink",
    "DuckDbSinkMode",
    "NetworkPayloadError",
    "PartitionProcessingRecord",
    "RemoteFileMetadata",
    "RetryPolicy",
    "RfbPartitionStage",
    "RfbPipelineOrchestrator",
    "RfbTablePartition",
    "TableKindStr",
    "WebDavCrawler",
    "build_catalog_manifest",
    "download_file",
    "download_files_concurrently",
    "get_logger",
    "run_pipeline",
    "setup_logging",
    "to_parquet",
    "version",
    "write_catalog_manifest",
]
