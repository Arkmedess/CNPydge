"""Testes de conformidade e integridade das fronteiras arquiteturais do orquestrador.

Valida a Issue #8:
- Submódulo canônico cnpydge.network (WebDavCrawler, download_file).
- Submódulo canônico cnpydge.api (to_parquet, run_pipeline).
- Submódulo cnpydge.catalog inicializado.
- Fachada pública cnpydge na raiz com 100% de retrocompatibilidade.
- Aliases legados cnpydge.crawler e cnpydge.downloader preservados.
"""

import sys
import types
from typing import Any
from unittest.mock import MagicMock


def _ensure_mocked_core() -> None:
    """Garante que cnpydge._core esteja disponível no ambiente de teste unitário puro."""
    if "cnpydge._core" not in sys.modules:
        core_mock: Any = types.ModuleType("cnpydge._core")
        core_mock.version = lambda: "0.2.0"
        core_mock.to_parquet = MagicMock(return_value=100)
        sys.modules["cnpydge._core"] = core_mock


def test_public_facade_exports_canonical_contracts() -> None:
    """Garante que cnpydge.__init__ mantenha todos os contratos públicos previstos."""
    _ensure_mocked_core()
    import cnpydge

    expected_symbols = [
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

    for symbol in expected_symbols:
        assert hasattr(cnpydge, symbol), (
            f"Fachada cnpydge perdeu o símbolo público: '{symbol}'"
        )
        assert symbol in cnpydge.__all__, (
            f"Símbolo '{symbol}' não está declarado em cnpydge.__all__"
        )


def test_network_submodule_exports_and_isolation() -> None:
    """Garante que cnpydge.network encapsule crawler e downloader."""
    _ensure_mocked_core()
    import cnpydge.network as net

    assert hasattr(net, "WebDavCrawler")
    assert hasattr(net, "RemoteFileMetadata")
    assert hasattr(net, "RetryPolicy")
    assert hasattr(net, "NetworkPayloadError")
    assert hasattr(net, "download_file")
    assert hasattr(net, "download_files_concurrently")
    assert "WebDavCrawler" in net.__all__
    assert "RetryPolicy" in net.__all__
    assert "NetworkPayloadError" in net.__all__
    assert "download_file" in net.__all__


def test_api_submodule_exports() -> None:
    """Garante que cnpydge.api concentre os pontos de entrada do pipeline e conversão."""
    _ensure_mocked_core()
    from cnpydge import api

    assert hasattr(api, "to_parquet")
    assert hasattr(api, "run_pipeline")
    assert hasattr(api, "VALID_KINDS")
    assert "to_parquet" in api.__all__
    assert "run_pipeline" in api.__all__


def test_catalog_submodule_initialization() -> None:
    """Garante que o submódulo cnpydge.catalog exponha os contratos do manifesto."""
    _ensure_mocked_core()
    from cnpydge import catalog

    assert hasattr(catalog, "CATALOG_SCHEMA_VERSION")
    assert hasattr(catalog, "CatalogPartitionEntry")
    assert hasattr(catalog, "CatalogTableSummary")
    assert hasattr(catalog, "DataCatalogManifest")
    assert hasattr(catalog, "build_catalog_manifest")
    assert hasattr(catalog, "write_catalog_manifest")
    assert "build_catalog_manifest" in catalog.__all__
    assert "write_catalog_manifest" in catalog.__all__


def test_cli_submodule_exports() -> None:
    """Garante que o submódulo cnpydge.cli exponha a aplicação Typer e o entrypoint main."""
    _ensure_mocked_core()
    from cnpydge import cli

    assert hasattr(cli, "app")
    assert hasattr(cli, "main")
    assert hasattr(cli, "CliFormat")
    assert hasattr(cli, "LogFormat")
    assert "app" in cli.__all__
    assert "main" in cli.__all__


def test_legacy_modules_backward_compatibility() -> None:
    """Garante que importações legadas cnpydge.crawler e cnpydge.downloader continuem funcionando."""
    _ensure_mocked_core()
    from cnpydge.crawler import RemoteFileMetadata as LegacyRemoteFileMetadata
    from cnpydge.crawler import WebDavCrawler as LegacyWebDavCrawler
    from cnpydge.downloader import download_file as legacy_download_file
    from cnpydge.downloader import (
        download_files_concurrently as legacy_download_files_concurrently,
    )
    from cnpydge.network import (
        RemoteFileMetadata,
        WebDavCrawler,
        download_file,
        download_files_concurrently,
    )

    assert LegacyWebDavCrawler is WebDavCrawler
    assert LegacyRemoteFileMetadata is RemoteFileMetadata
    assert legacy_download_file is download_file
    assert legacy_download_files_concurrently is download_files_concurrently


def test_sinks_submodule_exports() -> None:
    """Garante que cnpydge.sinks exponha DataSink, DuckDbSink e Mode."""
    _ensure_mocked_core()
    from cnpydge import sinks

    for symbol in ("DataSink", "DuckDbSink", "DuckDbSinkMode", "Mode"):
        assert hasattr(sinks, symbol)
        assert symbol in sinks.__all__
