"""Testes de integração e orquestração do pipeline completo da RFB."""

import zipfile
from pathlib import Path
from unittest.mock import MagicMock, patch

import cnpydge
import pytest
from cnpydge.network import RemoteFileMetadata
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.disk_cleanup_policy import BalancedRollingEvictionPolicy
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)
from cnpydge.pipeline.rfb_pipeline_orchestrator import RfbPipelineOrchestrator
from cnpydge.pipeline.zip_archive_extractor import StandardZipArchiveExtractor


def test_orchestrator_process_single_partition_rolling_eviction(tmp_path: Path) -> None:
    """Verifica a execução ponta a ponta de uma partição com esteira unitária e descarte imediato."""
    work_dir = tmp_path / "work"
    output_dir = tmp_path / "parquet_output"
    manifest_path = tmp_path / "checkpoint.json"

    # Downloader falso: grava o ZIP no destino escolhido pela esteira
    downloaded: list[Path] = []

    def mock_downloader(url: str, dest: Path) -> Path:
        with zipfile.ZipFile(dest, "w", compression=zipfile.ZIP_DEFLATED) as zf:
            zf.writestr("Empresas0.csv", '"12345678";"EMPRESA ALFA LTDA";"2062"\n')
        downloaded.append(dest)
        return dest

    # Mock do conversor nativo que simula a escrita do Parquet
    def mock_to_parquet(src: str | Path, dst: str | Path, kind: str) -> int:
        Path(dst).write_bytes(b"PARQUET_MAGIC_BYTES")
        return 100

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        retention_profile=DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
        checkpoint_store=JsonCheckpointManifestStore(manifest_path),
        archive_extractor=StandardZipArchiveExtractor(),
        cleanup_policy=BalancedRollingEvictionPolicy(),
        downloader_fn=mock_downloader,
        converter_fn=mock_to_parquet,
    )

    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
        size_bytes=1000,
    )

    record = orchestrator.process_partition(partition)

    assert record.stage == RfbPartitionStage.CONVERSION_COMPLETED
    assert record.rows_converted == 100
    assert record.parquet_output_path is not None
    assert record.parquet_output_path.is_file()

    # Na esteira unitária (rolling eviction), nem o ZIP nem o CSV devem sobrar no diretório de trabalho
    assert not downloaded[0].exists()
    assert not (work_dir / "Empresas0.csv").exists()


def test_orchestrator_skips_already_completed_partition(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Garante que partições já registradas como concluídas no manifesto sejam ignoradas."""
    output_dir = tmp_path / "output"
    output_dir.mkdir()
    manifest_path = output_dir / "pipeline_checkpoint.json"
    store = JsonCheckpointManifestStore(manifest_path)

    csv_path = tmp_path / "Empresas0.csv"
    csv_path.write_text(sample_empresa_csv_content, encoding="utf-8")
    valid_parquet = output_dir / "empresas0.parquet"
    rows = cnpydge.to_parquet(csv_path, valid_parquet, kind="empresas")

    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
    )

    # Registra no manifesto como concluído dentro do diretório de saída
    store.record_partition_progress(
        PartitionProcessingRecord(
            partition=partition,
            stage=RfbPartitionStage.CONVERSION_COMPLETED,
            parquet_output_path=valid_parquet,
            rows_converted=rows,
        )
    )

    mock_downloader = MagicMock()
    mock_converter = MagicMock()

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=tmp_path / "work",
        checkpoint_store=store,
        downloader_fn=mock_downloader,
        converter_fn=mock_converter,
    )

    record = orchestrator.process_partition(partition)

    assert record.stage == RfbPartitionStage.CONVERSION_COMPLETED
    mock_downloader.assert_not_called()
    mock_converter.assert_not_called()


def test_orchestrator_handles_exception_and_cleans_up(tmp_path: Path) -> None:
    """Verifica se uma falha de conversão registra PROCESSING_FAILED e limpa resíduos."""
    work_dir = tmp_path / "work"
    downloaded: list[Path] = []

    def mock_downloader(url: str, dest: Path) -> Path:
        dest.write_text("corrupted zip")
        downloaded.append(dest)
        return dest

    mock_extractor = MagicMock()
    mock_extractor.extract_csv_from_zip.side_effect = RuntimeError(
        "Falha de descompressão"
    )
    manifest_path = tmp_path / "checkpoint.json"
    store = JsonCheckpointManifestStore(manifest_path)

    orchestrator = RfbPipelineOrchestrator(
        output_directory=tmp_path / "output",
        working_directory=work_dir,
        checkpoint_store=store,
        archive_extractor=mock_extractor,
        downloader_fn=mock_downloader,
    )

    partition = RfbTablePartition(
        remote_filename="Socios0.zip",
        table_canonical_name="socios",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Socios0.zip",
    )

    with pytest.raises(RuntimeError, match="Falha de descompressão"):
        orchestrator.process_partition(partition)

    assert (
        store.get_partition_stage("Socios0.zip") == RfbPartitionStage.PROCESSING_FAILED
    )
    assert not downloaded[0].exists()


def test_orchestrator_run_pipeline_with_filter_and_limit(tmp_path: Path) -> None:
    """Verifica o método de conveniência run_pipeline com filtragem de tabelas e limite."""
    mock_crawler = MagicMock()
    mock_crawler.catalog.return_value = [
        RemoteFileMetadata(
            name="Empresas0.zip", url="http://test/Empresas0.zip", size_bytes=100
        ),
        RemoteFileMetadata(
            name="Empresas1.zip", url="http://test/Empresas1.zip", size_bytes=100
        ),
        RemoteFileMetadata(
            name="Socios0.zip", url="http://test/Socios0.zip", size_bytes=100
        ),
        RemoteFileMetadata(
            name="ignorado.txt", url="http://test/ignorado.txt", size_bytes=10
        ),
    ]

    orchestrator = RfbPipelineOrchestrator(
        output_directory=tmp_path / "output",
        crawler=mock_crawler,
    )
    with patch.object(orchestrator, "process_partition") as mock_process:
        records = orchestrator.run_pipeline(
            table_filter=["empresas"],
            max_partitions=1,
        )

        assert len(records) == 1
        mock_process.assert_called_once()


def test_public_run_pipeline_wrapper(tmp_path: Path) -> None:
    """Verifica a invocação da função pública cnpydge.run_pipeline."""
    with patch(
        "cnpydge.pipeline.rfb_pipeline_orchestrator.RfbPipelineOrchestrator.run_pipeline"
    ) as mock_run:
        mock_run.return_value = []
        res = cnpydge.run_pipeline(
            output_dir=tmp_path / "out",
            tables=["empresas"],
            max_partitions=2,
        )
        assert res == []
        mock_run.assert_called_once_with(
            base_url="https://arquivos.receitafederal.gov.br/public.php/webdav",
            table_filter=["empresas"],
            max_partitions=2,
        )


def test_orchestrator_sequential_multiple_partitions_end_to_end(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    sample_socio_csv_content: str,
) -> None:
    """Prevenção de bug: Valida execução sequencial de múltiplas partições, descarte e retomada idempotente."""
    output_dir = tmp_path / "output_parquet"
    work_dir = tmp_path / "work_temp"
    storage_dir = tmp_path / "remote_storage"
    storage_dir.mkdir(parents=True)

    # Cria dois arquivos ZIP sintéticos representando arquivos no WebDAV/HTTP
    emp_zip = storage_dir / "Empresas0.zip"
    with zipfile.ZipFile(emp_zip, "w") as zf:
        zf.writestr("Empresas0.csv", sample_empresa_csv_content)

    soc_zip = storage_dir / "Socios0.zip"
    with zipfile.ZipFile(soc_zip, "w") as zf:
        zf.writestr("Socios0.csv", sample_socio_csv_content)

    def mock_downloader(url: str, dest: Path) -> Path:
        source_name = Path(url).name
        dest.write_bytes((storage_dir / source_name).read_bytes())
        return dest

    mock_crawler = MagicMock()
    mock_crawler.catalog.return_value = [
        RemoteFileMetadata(
            name="Empresas0.zip",
            url="https://mock/Empresas0.zip",
            size_bytes=emp_zip.stat().st_size,
        ),
        RemoteFileMetadata(
            name="Socios0.zip",
            url="https://mock/Socios0.zip",
            size_bytes=soc_zip.stat().st_size,
        ),
    ]

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        downloader_fn=mock_downloader,
        crawler=mock_crawler,
    )

    # 1. Primeira execução: processa ambas as partições
    records = orchestrator.run_pipeline()
    assert len(records) == 2
    assert all(r.stage == RfbPartitionStage.CONVERSION_COMPLETED for r in records)

    # Invariante: arquivos Parquet gerados existem no destino
    emp_parquet = output_dir / "empresas0.parquet"
    soc_parquet = output_dir / "socios0.parquet"
    assert emp_parquet.is_file()
    assert soc_parquet.is_file()
    assert emp_parquet.read_bytes()[:4] == b"PAR1"
    assert soc_parquet.read_bytes()[:4] == b"PAR1"

    # Invariante: Rolling Eviction - nenhum ZIP ou CSV intermediário permanece no diretório de trabalho
    assert not (work_dir / "Empresas0.zip").exists()
    assert not (work_dir / "Empresas0.csv").exists()
    assert not (work_dir / "Socios0.zip").exists()
    assert not (work_dir / "Socios0.csv").exists()

    # 2. Segunda execução (Idempotência): ambas devem ser ignoradas pois já estão no manifesto
    second_records = orchestrator.run_pipeline()
    assert len(second_records) == 2
    assert all(
        r.stage == RfbPartitionStage.CONVERSION_COMPLETED for r in second_records
    )


def test_orchestrator_custom_discovery_provider_injection(tmp_path: Path) -> None:
    """Valida a injeção desacoplada de PartitionDiscoveryProvider direto no orquestrador (DIP)."""
    mock_provider = MagicMock()
    mock_provider.discover_partitions.return_value = [
        RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://fake/Empresas0.zip",
            size_bytes=1000,
        )
    ]

    orchestrator = RfbPipelineOrchestrator(
        output_directory=tmp_path / "out",
        discovery_provider=mock_provider,
    )
    with patch.object(orchestrator, "process_partition") as mock_process:
        orchestrator.run_pipeline(
            base_url="https://custom-repo/",
            table_filter=["empresas"],
            max_partitions=1,
        )
        mock_provider.discover_partitions.assert_called_once_with(
            target_location="https://custom-repo/",
            table_filter=["empresas"],
            max_partitions=1,
        )
        mock_process.assert_called_once()


def test_orchestrator_depends_only_on_abstract_datasink_contract(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Valida injeção polimórfica de qualquer DataSink no orquestrador e em cnpydge.run_pipeline (DIP)."""
    from typing import Any

    from cnpydge.sinks.base_sink import DataSink

    events: list[tuple[str, Any]] = []

    class RecordingSink(DataSink):
        def initialize(self, destination: str | Path, **kwargs: Any) -> None:
            events.append(("init", Path(destination)))

        def consume_partition(
            self, table_name: str, parquet_path: Path, row_count: int
        ) -> None:
            events.append(("consume", (table_name, parquet_path.name, row_count)))

        def finalize(self, catalog_manifest: Any) -> None:
            events.append(("finalize", catalog_manifest.total_rows))

        def rollback(self) -> None:
            events.append(("rollback", None))

    out_dir = tmp_path / "out_dip"
    out_dir.mkdir(parents=True)
    seed_csv = tmp_path / "seed_empresas.csv"
    seed_csv.write_text(sample_empresa_csv_content, encoding="utf-8")
    fallback_pq = out_dir / "empresas0.parquet"
    cnpydge.to_parquet(seed_csv, fallback_pq, kind="empresas")

    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://fake/Empresas0.zip",
        size_bytes=128,
    )
    mock_provider = MagicMock()
    mock_provider.discover_partitions.return_value = [partition]

    # Simula checkpoint antigo sem parquet_output_path explícito para exercitar resolução fallback
    mock_store = MagicMock()
    mock_store.is_partition_completed.return_value = True
    mock_store.get_completed_record.return_value = PartitionProcessingRecord(
        partition=partition,
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=None,
        rows_converted=7,
    )

    sink = RecordingSink()
    orchestrator = RfbPipelineOrchestrator(
        output_directory=out_dir,
        checkpoint_store=mock_store,
        discovery_provider=mock_provider,
        sink=sink,
    )
    records = orchestrator.run_pipeline()
    assert len(records) == 1
    assert events == [
        ("init", out_dir),
        ("consume", ("empresas", "empresas0.parquet", 7)),
        ("finalize", 7),
    ]


def test_pipeline_structured_json_logs_cover_all_stages_and_summary_without_secrets(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Garante logs JSON estruturados por etapa (duração, bytes, linhas, linhas/s), resumo e zero segredos."""
    import io
    import json
    import logging

    from cnpydge.logging import setup_logging
    from cnpydge.sinks import DuckDbSink

    remote_dir = tmp_path / "remote"
    remote_dir.mkdir(parents=True)
    emp_zip = remote_dir / "Empresas0.zip"
    with zipfile.ZipFile(emp_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("Empresas0.csv", sample_empresa_csv_content)

    def downloader(_url: str, dest: Path) -> Path:
        dest.write_bytes(emp_zip.read_bytes())
        return dest

    mock_crawler = MagicMock()
    mock_crawler.catalog.return_value = [
        RemoteFileMetadata(
            name="Empresas0.zip",
            url="https://operador:senha_super_secreta@mock-rfb.local/Empresas0.zip",
            size_bytes=emp_zip.stat().st_size,
        )
    ]

    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    setup_logging(level=logging.INFO, handler=handler, json_format=True)
    try:
        orchestrator = RfbPipelineOrchestrator(
            output_directory=tmp_path / "out",
            working_directory=tmp_path / "work",
            downloader_fn=downloader,
            crawler=mock_crawler,
            sink=DuckDbSink(mode=DuckDbSink.Mode.PHYSICAL_TABLES),
        )
        orchestrator.run_pipeline(
            base_url="https://operador:senha_super_secreta@mock-rfb.local/CNPJ/"
        )
    finally:
        setup_logging()

    raw_logs = stream.getvalue().strip()
    assert "senha_super_secreta" not in raw_logs

    entries = [json.loads(line) for line in raw_logs.splitlines() if line.strip()]
    # Sem "extraction": o caminho padrão converte o ZIP direto, sem CSV em disco.
    expected_stages = {
        "download",
        "conversion",
        "sink_load",
        "finalization",
    }

    stage_events = [
        entry
        for entry in entries
        if entry.get("event") == "stage_completed"
        and entry.get("stage") in expected_stages
    ]
    observed_stages = {str(entry["stage"]) for entry in stage_events}
    assert observed_stages == expected_stages

    for entry in stage_events:
        assert entry["duration_seconds"] > 0
        assert entry["bytes"] > 0
        assert isinstance(entry["rows"], int) and entry["rows"] >= 0
        assert isinstance(entry["rows_per_second"], (int, float))
        assert entry["rows_per_second"] >= 0
        if entry["stage"] in {"conversion", "sink_load", "finalization"}:
            assert entry["rows"] == 2
            assert entry["rows_per_second"] > 0

    sink_entries = [
        entry
        for entry in entries
        if entry.get("logger") == "cnpydge.sinks.duckdb"
        and entry.get("event") in {"sink_partition_loaded", "sink_finalized"}
    ]
    assert {entry["event"] for entry in sink_entries} == {
        "sink_partition_loaded",
        "sink_finalized",
    }
    for entry in sink_entries:
        assert entry["duration_seconds"] > 0
        assert entry["bytes"] > 0
        assert entry["rows"] == 2
        assert entry["rows_per_second"] > 0

    summaries = [entry for entry in entries if entry.get("event") == "pipeline_summary"]
    assert len(summaries) == 1
    summary = summaries[0]
    assert summary["duration_seconds"] > 0
    assert summary["bytes"] > 0
    assert summary["rows"] == 2
    assert summary["rows_per_second"] > 0
    assert set(summary["stages"].keys()) == expected_stages | {"extraction"}
    for stage_name in expected_stages:
        stage_stats = summary["stages"][stage_name]
        assert stage_stats["duration_seconds"] > 0
        assert stage_stats["bytes"] > 0
        assert isinstance(stage_stats["rows"], int)
        assert isinstance(stage_stats["rows_per_second"], (int, float))


def test_orchestrator_fails_on_zero_partitions_without_side_effects(
    tmp_path: Path,
) -> None:
    """Falha sem criar catalog.json nem cnpj.duckdb quando a descoberta retorna 0 partições."""
    from cnpydge.sinks import DuckDbSink

    output_dir = tmp_path / "out_empty"
    empty_provider = MagicMock()
    empty_provider.discover_partitions.return_value = []

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=tmp_path / "work",
        discovery_provider=empty_provider,
        sink=DuckDbSink(),
    )

    with pytest.raises(ValueError, match="partição|vazia"):
        orchestrator.run_pipeline()

    assert not (output_dir / "catalog.json").exists()
    assert not (output_dir / "cnpj.duckdb").exists()
    assert not (output_dir / "pipeline_checkpoint.json").exists()


def test_orchestrator_enforces_zip_signature_on_pipeline_download(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Ativa verify_zip_signature=True no download padrão da esteira para recusar payload não-ZIP."""
    import httpx
    from cnpydge.network import NetworkPayloadError, RetryPolicy
    from cnpydge.network.downloader import download_file as real_download_file

    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(
                200,
                content=b"PAYLOAD_BINARIO_SEM_ASSINATURA_PK",
                headers={"Content-Type": "application/octet-stream"},
            )
        )
    )
    monkeypatch.setattr(
        "cnpydge.network.downloader.httpx.Client",
        lambda **_kw: client,
    )
    monkeypatch.setattr(
        "cnpydge.pipeline.rfb_pipeline_orchestrator.DOWNLOAD_RETRY_POLICY",
        RetryPolicy(max_attempts=1),
    )
    assert real_download_file is not None

    provider = MagicMock()
    provider.discover_partitions.return_value = [
        RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/Empresas0.zip",
            size_bytes=33,
        )
    ]
    orchestrator = RfbPipelineOrchestrator(
        output_directory=tmp_path / "out",
        working_directory=tmp_path / "work",
        discovery_provider=provider,
    )

    with pytest.raises(NetworkPayloadError, match="ZIP|PK"):
        orchestrator.run_pipeline()


def test_orchestrator_rejects_external_parquet_from_custom_checkpoint_before_sink_or_catalog(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Impede leitura, catalogação ou vínculo no DuckDbSink de parquet_path fora de output_dir."""
    from cnpydge.sinks import DuckDbSink

    outside_dir = tmp_path / "outside"
    outside_dir.mkdir()
    csv_path = outside_dir / "Empresas0.csv"
    csv_path.write_text(sample_empresa_csv_content, encoding="utf-8")
    outside_pq = outside_dir / "empresas0.parquet"
    rows = cnpydge.to_parquet(csv_path, outside_pq, kind="empresas")

    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://mock/Empresas0.zip",
    )
    provider = MagicMock()
    provider.discover_partitions.return_value = [partition]

    tampered_store = MagicMock()
    tampered_store.is_current.return_value = True
    tampered_store.get_completed_record.return_value = PartitionProcessingRecord(
        partition=partition,
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=outside_pq,
        rows_converted=rows,
    )

    out_dir = tmp_path / "safe_out"
    orchestrator = RfbPipelineOrchestrator(
        output_directory=out_dir,
        working_directory=tmp_path / "work",
        checkpoint_store=tampered_store,
        discovery_provider=provider,
        sink=DuckDbSink(),
    )

    with pytest.raises(ValueError, match="fora do diretório"):
        orchestrator.run_pipeline()

    assert not (out_dir / "catalog.json").exists()
