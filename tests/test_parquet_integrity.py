"""Testes de integridade e esquema de arquivos Parquet em partições marcadas como concluídas."""

from __future__ import annotations

import struct
import zipfile
from pathlib import Path
from unittest.mock import MagicMock

import cnpydge
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from cnpydge.catalog import build_catalog_manifest
from cnpydge.cli import app
from cnpydge.network import RemoteFileMetadata
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)
from cnpydge.pipeline.rfb_pipeline_orchestrator import RfbPipelineOrchestrator
from cnpydge.sinks import DuckDbSink
from typer.testing import CliRunner


def _setup_completed_empresas_run(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    *,
    partitions_count: int = 1,
    with_duckdb: bool = False,
) -> tuple[Path, Path, MagicMock]:
    """Executa uma carga inicial válida e retorna (output_dir, work_dir, mock_crawler)."""
    output_dir = tmp_path / "out"
    work_dir = tmp_path / "work"
    remote_dir = tmp_path / "remote"
    remote_dir.mkdir()

    names = [f"Empresas{i}.zip" for i in range(partitions_count)]
    metas: list[RemoteFileMetadata] = []
    for name in names:
        zp = remote_dir / name
        with zipfile.ZipFile(zp, "w") as zf:
            zf.writestr(f"{Path(name).stem}.csv", sample_empresa_csv_content)
        metas.append(
            RemoteFileMetadata(
                name=name,
                url=f"https://mock/2026-11/{name}",
                size_bytes=zp.stat().st_size,
                last_modified="2026-11-01",
            )
        )

    def downloader(url: str, dst: Path) -> Path:
        dst.write_bytes((remote_dir / Path(url).name).read_bytes())
        return dst

    crawler = MagicMock()
    crawler.catalog.return_value = metas

    sink = DuckDbSink() if with_duckdb else None
    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        downloader_fn=downloader,
        crawler=crawler,
        sink=sink,
    )
    orchestrator.run_pipeline()
    return output_dir, work_dir, crawler


def test_completed_partition_fails_when_parquet_is_missing(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Recusa partição marcada como concluída quando o arquivo Parquet não existe mais."""
    output_dir, work_dir, crawler = _setup_completed_empresas_run(
        tmp_path, sample_empresa_csv_content
    )
    (output_dir / "empresas0.parquet").unlink()

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        crawler=crawler,
    )
    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://mock/2026-11/Empresas0.zip",
        size_bytes=crawler.catalog.return_value[0].size_bytes,
        last_modified="2026-11-01",
    )
    with pytest.raises(FileNotFoundError, match="empresas0.parquet"):
        orchestrator.process_partition(partition)
    with pytest.raises(FileNotFoundError, match="empresas0.parquet"):
        orchestrator.run_pipeline()


def test_restore_sink_partitions_fails_when_older_completed_parquet_is_corrupted_or_wrong_schema(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    sample_socio_csv_content: str,
) -> None:
    """Recusa com rollback se Parquet restaurado de execução anterior estiver truncado ou com esquema errado."""
    output_dir, work_dir, crawler = _setup_completed_empresas_run(
        tmp_path,
        sample_empresa_csv_content,
        partitions_count=2,
        with_duckdb=True,
    )
    # Troca a 2ª partição concluída por um Parquet válido de 'socios' e roda max_partitions=1
    socio_csv = tmp_path / "Socios0.csv"
    socio_csv.write_text(sample_socio_csv_content, encoding="utf-8")
    cnpydge.to_parquet(socio_csv, output_dir / "empresas1.parquet", kind="socios")

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        crawler=crawler,
        sink=DuckDbSink(mode=DuckDbSink.Mode.EXTERNAL_VIEWS),
    )
    with pytest.raises(ValueError, match="Esquema Parquet inesperado|esquema"):
        orchestrator.run_pipeline(max_partitions=1)


@pytest.mark.parametrize(
    "corrupt_kind",
    [
        "four_bytes",
        "cut_in_half",
        "oversized_footer_len",
        "corrupt_thrift_footer",
        "stripped_row_groups",
    ],
)
def test_completed_partition_fails_when_parquet_is_truncated_or_corrupted(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    corrupt_kind: str,
) -> None:
    """Recusa Parquet truncado no cabeçalho, meio, tamanho de rodapé, Thrift ou row groups."""
    output_dir, work_dir, crawler = _setup_completed_empresas_run(
        tmp_path, sample_empresa_csv_content
    )
    pq_path = output_dir / "empresas0.parquet"
    original = pq_path.read_bytes()
    footer_len = struct.unpack("<I", original[-8:-4])[0]
    footer_bytes = original[-8 - footer_len : -8]

    if corrupt_kind == "four_bytes":
        pq_path.write_bytes(b"PAR1")
    elif corrupt_kind == "cut_in_half":
        pq_path.write_bytes(original[: len(original) // 2])
    elif corrupt_kind == "oversized_footer_len":
        pq_path.write_bytes(b"PAR1" + struct.pack("<I", 99999) + b"PAR1")
    elif corrupt_kind == "corrupt_thrift_footer":
        bad_footer = footer_bytes[:10]
        pq_path.write_bytes(
            b"PAR1" + bad_footer + struct.pack("<I", len(bad_footer)) + b"PAR1"
        )
    elif corrupt_kind == "stripped_row_groups":
        # Preserva cabeçalho PAR1 e rodapé Thrift real, mas remove os bytes dos row groups!
        pq_path.write_bytes(
            b"PAR1" + footer_bytes + struct.pack("<I", len(footer_bytes)) + b"PAR1"
        )

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        crawler=crawler,
    )
    with pytest.raises(ValueError, match="truncado|corrompido|Parquet"):
        orchestrator.run_pipeline()


def test_completed_partition_fails_when_parquet_has_unexpected_schema_for_table(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    sample_socio_csv_content: str,
) -> None:
    """Recusa Parquet íntegro porém com esquema de outra tabela ou tipos divergentes."""
    output_dir, work_dir, crawler = _setup_completed_empresas_run(
        tmp_path, sample_empresa_csv_content
    )
    pq_path = output_dir / "empresas0.parquet"

    # 1. Substitui empresas0.parquet por um Parquet válido de 'socios'
    socio_csv = tmp_path / "Socios0.csv"
    socio_csv.write_text(sample_socio_csv_content, encoding="utf-8")
    cnpydge.to_parquet(socio_csv, pq_path, kind="socios")

    orchestrator = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        crawler=crawler,
    )
    with pytest.raises(ValueError, match="Esquema Parquet inesperado|esquema"):
        orchestrator.run_pipeline()

    # 2. Mesmos nomes de colunas de empresas, mas tipo errado (capital_social como string em vez de float64)
    wrong_type_table = pa.table(
        {
            "cnpj_basico": pa.array(["12345678"], type=pa.string()),
            "razao_social": pa.array(["ALFA"], type=pa.string()),
            "natureza_juridica": pa.array([2062], type=pa.uint16()),
            "qualificacao_responsavel": pa.array([49], type=pa.uint16()),
            "capital_social": pa.array(["1000.00"], type=pa.string()),
            "porte": pa.array([3], type=pa.uint8()),
            "ente_federativo": pa.array([None], type=pa.string()),
        }
    )
    pq.write_table(wrong_type_table, pq_path)

    with pytest.raises(ValueError, match="Esquema Parquet inesperado|esquema"):
        orchestrator.run_pipeline()

    # 3. build_catalog_manifest também recusa Parquet com esquema inesperado
    record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/2026-11/Empresas0.zip",
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=pq_path,
        rows_converted=1,
    )
    with pytest.raises(ValueError, match="Esquema Parquet inesperado|esquema"):
        build_catalog_manifest([record], output_directory=output_dir)

    # 4. Diferencia tabelas de domínio uint32 (cnaes) vs uint16 (motivos)
    motivos_pq = output_dir / "cnaes.parquet"
    motivos_table = pa.table(
        {
            "codigo": pa.array([1], type=pa.uint16()),
            "descricao": pa.array(["TESTE"], type=pa.string()),
        }
    )
    pq.write_table(motivos_table, motivos_pq)
    cnaes_record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Cnaes.zip",
            table_canonical_name="cnaes",
            download_url="https://mock/2026-11/Cnaes.zip",
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=motivos_pq,
        rows_converted=1,
    )
    with pytest.raises(ValueError, match="Esquema Parquet inesperado|esquema"):
        build_catalog_manifest([cnaes_record], output_directory=output_dir)


def test_cli_run_fails_cleanly_without_traceback_on_truncated_completed_parquet(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    sample_empresa_csv_content: str,
) -> None:
    """Garante exit code 1 e zero traceback na CLI quando Parquet concluído está truncado."""
    output_dir, _work_dir, crawler = _setup_completed_empresas_run(
        tmp_path, sample_empresa_csv_content
    )
    (output_dir / "empresas0.parquet").write_bytes(b"PAR1_TRUNCADO")

    provider = MagicMock()
    provider.discover_partitions.return_value = [
        RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/2026-11/Empresas0.zip",
            size_bytes=crawler.catalog.return_value[0].size_bytes,
            last_modified="2026-11-01",
        )
    ]
    monkeypatch.setattr(
        "cnpydge.pipeline.rfb_pipeline_orchestrator.WebDavPartitionDiscoveryProvider",
        MagicMock(return_value=provider),
    )

    runner = CliRunner()
    res = runner.invoke(app, ["run", "--output-dir", str(output_dir)])
    assert res.exit_code == 1
    assert "Traceback" not in res.stderr
    assert not (output_dir / "cnpj.duckdb").exists()
    assert JsonCheckpointManifestStore(
        output_dir / "pipeline_checkpoint.json"
    ).is_partition_completed("Empresas0.zip")
    assert duckdb is not None
