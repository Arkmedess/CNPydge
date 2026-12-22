"""Suíte de testes TDD para o construtor e serializador do manifesto formal catalog.json."""

import hashlib
import json
import zipfile
from pathlib import Path
from unittest.mock import MagicMock

import cnpydge
import pytest
from cnpydge.catalog import (
    CatalogPartitionEntry,
    CatalogTableSummary,
    DataCatalogManifest,
    build_catalog_manifest,
    write_catalog_manifest,
)
from cnpydge.network import RemoteFileMetadata
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)
from cnpydge.pipeline.rfb_pipeline_orchestrator import RfbPipelineOrchestrator


def _create_sample_parquet(
    tmp_path: Path, stem: str, kind: str, csv_content: str
) -> tuple[Path, int]:
    """Gera um arquivo Parquet real em tmp_path usando o motor nativo e retorna (caminho, linhas)."""
    csv_path = tmp_path / f"{stem}.csv"
    parquet_path = tmp_path / f"{stem}.parquet"
    csv_path.write_text(csv_content, encoding="utf-8")
    rows = cnpydge.to_parquet(csv_path, parquet_path, kind=kind)
    return parquet_path, rows


def test_build_catalog_manifest_aggregates_tables_and_computes_sha256(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    sample_socio_csv_content: str,
) -> None:
    """Garante agregação por tabela, cálculo SHA-256 real e filtragem de partições com falha."""
    emp0_parquet, emp0_rows = _create_sample_parquet(
        tmp_path, "empresas0", "empresas", sample_empresa_csv_content
    )
    emp1_parquet, emp1_rows = _create_sample_parquet(
        tmp_path, "empresas1", "empresas", sample_empresa_csv_content
    )
    soc0_parquet, soc0_rows = _create_sample_parquet(
        tmp_path, "socios0", "socios", sample_socio_csv_content
    )

    records = [
        PartitionProcessingRecord(
            partition=RfbTablePartition(
                remote_filename="Empresas0.zip",
                table_canonical_name="empresas",
                download_url="https://dadosabertos.rfb.gov.br/CNPJ/2026-10/Empresas0.zip",
                size_bytes=2048,
            ),
            stage=RfbPartitionStage.CONVERSION_COMPLETED,
            parquet_output_path=emp0_parquet,
            rows_converted=emp0_rows,
        ),
        PartitionProcessingRecord(
            partition=RfbTablePartition(
                remote_filename="Socios0.zip",
                table_canonical_name="socios",
                download_url="https://dadosabertos.rfb.gov.br/CNPJ/2026-10/Socios0.zip",
                size_bytes=1024,
            ),
            stage=RfbPartitionStage.CONVERSION_COMPLETED,
            parquet_output_path=soc0_parquet,
            rows_converted=soc0_rows,
        ),
        PartitionProcessingRecord(
            partition=RfbTablePartition(
                remote_filename="Empresas1.zip",
                table_canonical_name="empresas",
                download_url="https://dadosabertos.rfb.gov.br/CNPJ/2026-10/Empresas1.zip",
                size_bytes=2048,
            ),
            stage=RfbPartitionStage.CONVERSION_COMPLETED,
            parquet_output_path=emp1_parquet,
            rows_converted=emp1_rows,
        ),
        PartitionProcessingRecord(
            partition=RfbTablePartition(
                remote_filename="Estabelecimentos0.zip",
                table_canonical_name="estabelecimentos",
                download_url="https://dadosabertos.rfb.gov.br/CNPJ/2026-10/Estabelecimentos0.zip",
                size_bytes=4096,
            ),
            stage=RfbPartitionStage.PROCESSING_FAILED,
            error_message="Timeout de rede",
        ),
    ]

    manifest = build_catalog_manifest(
        records,
        output_directory=tmp_path,
        source_url="https://dadosabertos.rfb.gov.br/CNPJ/2026-10/",
        retention_profile="balanced_rolling_eviction",
        generated_at="2026-11-14T21:00:00Z",
        engine_version="0.2.0",
    )

    expected_bytes = (
        emp0_parquet.stat().st_size
        + emp1_parquet.stat().st_size
        + soc0_parquet.stat().st_size
    )
    expected_rows = emp0_rows + emp1_rows + soc0_rows

    assert isinstance(manifest, DataCatalogManifest)
    assert manifest.schema_version == "1.0"
    assert manifest.engine_version == "0.2.0"
    assert manifest.generated_at == "2026-11-14T21:00:00Z"
    assert manifest.source_url == "https://dadosabertos.rfb.gov.br/CNPJ/2026-10/"
    assert manifest.retention_profile == "balanced_rolling_eviction"
    assert manifest.total_partitions == 3
    assert manifest.total_rows == expected_rows
    assert manifest.total_parquet_bytes == expected_bytes

    assert set(manifest.tables.keys()) == {"empresas", "socios"}
    emp_summary = manifest.tables["empresas"]
    soc_summary = manifest.tables["socios"]
    assert isinstance(emp_summary, CatalogTableSummary)
    assert emp_summary.partitions_count == 2
    assert emp_summary.total_rows == emp0_rows + emp1_rows
    assert emp_summary.total_parquet_bytes == (
        emp0_parquet.stat().st_size + emp1_parquet.stat().st_size
    )
    assert emp_summary.files == ["empresas0.parquet", "empresas1.parquet"]

    assert soc_summary.partitions_count == 1
    assert soc_summary.total_rows == soc0_rows
    assert soc_summary.files == ["socios0.parquet"]

    assert len(manifest.partitions) == 3
    expected_digests = {
        "empresas0.parquet": hashlib.sha256(emp0_parquet.read_bytes()).hexdigest(),
        "empresas1.parquet": hashlib.sha256(emp1_parquet.read_bytes()).hexdigest(),
        "socios0.parquet": hashlib.sha256(soc0_parquet.read_bytes()).hexdigest(),
    }
    for entry in manifest.partitions:
        assert isinstance(entry, CatalogPartitionEntry)
        assert len(entry.sha256) == 64
        assert entry.sha256 == expected_digests[entry.parquet_filename]


def test_write_catalog_manifest_persists_valid_json_atomically(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Garante persistência atômica de catalog.json sem resíduos temporários."""
    emp_parquet, emp_rows = _create_sample_parquet(
        tmp_path, "empresas0", "empresas", sample_empresa_csv_content
    )
    records = [
        PartitionProcessingRecord(
            partition=RfbTablePartition(
                remote_filename="Empresas0.zip",
                table_canonical_name="empresas",
                download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
                size_bytes=512,
            ),
            stage=RfbPartitionStage.CONVERSION_COMPLETED,
            parquet_output_path=emp_parquet,
            rows_converted=emp_rows,
        )
    ]

    manifest = build_catalog_manifest(
        records,
        output_directory=tmp_path,
        generated_at="2026-11-14T21:00:00Z",
        engine_version="0.2.0",
    )
    target_path = tmp_path / "nested" / "catalog.json"

    written_path = write_catalog_manifest(manifest, target_path)

    assert written_path == target_path
    assert written_path.is_file()
    assert not written_path.with_suffix(".tmp").exists()
    assert not (written_path.parent / "catalog.json.tmp").exists()

    parsed = json.loads(written_path.read_text(encoding="utf-8"))
    assert parsed == manifest.to_dict()


def test_orchestrator_run_pipeline_emits_catalog_json_and_preserves_checkpoint_metrics(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    sample_socio_csv_content: str,
) -> None:
    """Garante geração automática de catalog.json e preservação de métricas em skip idempotente."""
    output_dir = tmp_path / "output_parquet"
    work_dir = tmp_path / "work_temp"
    storage_dir = tmp_path / "remote_storage"
    storage_dir.mkdir(parents=True)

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

    first_records = orchestrator.run_pipeline(base_url="https://mock/")
    assert len(first_records) == 2

    catalog_file = output_dir / "catalog.json"
    assert catalog_file.is_file()
    first_catalog = json.loads(catalog_file.read_text(encoding="utf-8"))
    assert first_catalog["schema_version"] == "1.0"
    assert first_catalog["source_url"] == "https://mock/"
    assert first_catalog["total_partitions"] == 2
    assert first_catalog["total_rows"] == 3
    assert set(first_catalog["tables"].keys()) == {"empresas", "socios"}
    assert len(first_catalog["partitions"]) == 2
    assert all(len(p["sha256"]) == 64 for p in first_catalog["partitions"])

    # Segunda execução: partições são puladas pelo checkpoint, mas métricas no catálogo são preservadas
    second_records = orchestrator.run_pipeline(base_url="https://mock/")
    assert len(second_records) == 2
    assert all(r.rows_converted > 0 for r in second_records)

    second_catalog = json.loads(catalog_file.read_text(encoding="utf-8"))
    assert second_catalog["total_partitions"] == 2
    assert second_catalog["total_rows"] == 3
    assert second_catalog["tables"] == first_catalog["tables"]
    assert second_catalog["partitions"] == first_catalog["partitions"]


def test_build_catalog_manifest_raises_when_completed_parquet_is_missing(
    tmp_path: Path,
) -> None:
    """Garante erro explícito quando partição com linhas convertidas não possui Parquet no disco."""
    missing_record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=tmp_path / "inexistente.parquet",
        rows_converted=10,
    )

    with pytest.raises(FileNotFoundError, match="Arquivo Parquet ausente"):
        build_catalog_manifest([missing_record], output_directory=tmp_path)


def test_build_catalog_manifest_omits_zero_row_partition_without_file(
    tmp_path: Path,
) -> None:
    """Garante omissão segura de partição vazia (0 linhas) sem arquivo Parquet gerado."""
    empty_record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Cnaes.zip",
            table_canonical_name="cnaes",
            download_url="https://dadosabertos.rfb.gov.br/CNPJ/Cnaes.zip",
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=None,
        rows_converted=0,
    )

    manifest = build_catalog_manifest([empty_record], output_directory=tmp_path)

    assert manifest.total_partitions == 0
    assert manifest.total_rows == 0
    assert manifest.total_parquet_bytes == 0
    assert manifest.tables == {}
    assert manifest.partitions == []
    assert manifest.generated_at.endswith("Z")
    assert manifest.engine_version == cnpydge.version()


def test_build_catalog_manifest_handles_external_parquet_path_fallback(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Garante uso apenas do nome do arquivo quando o Parquet estiver fora de output_directory."""
    external_dir = tmp_path / "external"
    external_dir.mkdir()
    output_dir = tmp_path / "catalog_root"
    output_dir.mkdir()
    parquet_path, rows = _create_sample_parquet(
        external_dir, "empresas0", "empresas", sample_empresa_csv_content
    )

    record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=parquet_path,
        rows_converted=rows,
    )

    manifest = build_catalog_manifest([record], output_directory=output_dir)

    assert manifest.total_partitions == 1
    assert manifest.partitions[0].parquet_filename == "empresas0.parquet"


def test_orchestrator_skip_fallback_for_minimal_checkpoint_store(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Garante retrocompatibilidade quando um checkpoint customizado não implementa get_completed_record."""
    output_dir = tmp_path / "out"
    output_dir.mkdir()
    parquet_path, _ = _create_sample_parquet(
        output_dir, "empresas0", "empresas", sample_empresa_csv_content
    )

    class _MinimalStore:
        def get_partition_stage(self, partition_filename: str) -> RfbPartitionStage:
            return RfbPartitionStage.CONVERSION_COMPLETED

        def record_partition_progress(self, record: PartitionProcessingRecord) -> None:
            return None

        def is_partition_completed(self, partition_filename: str) -> bool:
            return True

        def is_current(self, partition: RfbTablePartition) -> bool:
            return True

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=tmp_path / "work",
        checkpoint_store=_MinimalStore(),
    )
    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://mock/Empresas0.zip",
    )

    skipped = orchestrator.process_partition(partition)

    assert skipped.stage == RfbPartitionStage.CONVERSION_COMPLETED
    assert skipped.parquet_output_path == parquet_path
