"""Testes de proteção contra links simbólicos em destinos de escrita e preservação de spill prévio."""

from __future__ import annotations

import zipfile
from pathlib import Path

import cnpydge
import httpx
import pytest
from cnpydge.catalog import build_catalog_manifest, write_catalog_manifest
from cnpydge.network import download_file
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)
from cnpydge.pipeline.rfb_pipeline_orchestrator import RfbPipelineOrchestrator
from cnpydge.pipeline.zip_archive_extractor import StandardZipArchiveExtractor
from cnpydge.sinks import DuckDbSink


def _make_victim_file(tmp_path: Path, name: str = "victim.txt") -> Path:
    victim = tmp_path / name
    victim.write_bytes(b"CONTEUDO_ORIGINAL_INTACTO")
    return victim


@pytest.mark.parametrize("symlink_part", [True, False])
def test_downloader_refuses_symlink_in_part_or_destination_without_touching_target(
    tmp_path: Path,
    symlink_part: bool,
) -> None:
    """Recusa escrita quando .part ou destino final do download é link simbólico."""
    victim = _make_victim_file(tmp_path)
    out_dir = tmp_path / "dl"
    out_dir.mkdir()
    dest = out_dir / "Empresas0.zip"
    link_path = out_dir / "Empresas0.zip.part" if symlink_part else dest
    link_path.symlink_to(victim)

    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, content=b"PK\x03\x04dados")
        )
    )

    with pytest.raises((ValueError, OSError), match="link simbólico|symlink"):
        download_file("https://example.com/Empresas0.zip", dest, client=client)

    assert link_path.is_symlink()
    assert victim.is_file()
    assert victim.read_bytes() == b"CONTEUDO_ORIGINAL_INTACTO"


@pytest.mark.parametrize("suffix", [".csv.tmp", ".csv"])
def test_zip_extractor_refuses_symlink_in_csv_tmp_or_csv_without_touching_target(
    tmp_path: Path,
    suffix: str,
) -> None:
    """Recusa extração quando .csv.tmp ou .csv de destino é link simbólico."""
    victim = _make_victim_file(tmp_path)
    zip_path = tmp_path / "Empresas0.zip"
    with zipfile.ZipFile(zip_path, "w") as zf:
        zf.writestr("Empresas0.csv", '"12345678";"EMPRESA";"2062"\n')

    dest_dir = tmp_path / "extract_out"
    dest_dir.mkdir()
    link_path = dest_dir / f"Empresas0{suffix}"
    link_path.symlink_to(victim)

    extractor = StandardZipArchiveExtractor()
    with pytest.raises((ValueError, OSError), match="link simbólico"):
        extractor.extract_csv_from_zip(zip_path, dest_dir)

    assert link_path.is_symlink()
    assert victim.is_file()
    assert victim.read_bytes() == b"CONTEUDO_ORIGINAL_INTACTO"


def test_to_parquet_and_orchestrator_refuse_symlink_parquet_destination(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Recusa conversão quando o destino .parquet é um link simbólico (válido ou quebrado)."""
    victim = _make_victim_file(tmp_path)
    csv_path = tmp_path / "Empresas0.csv"
    csv_path.write_text(sample_empresa_csv_content, encoding="utf-8")

    out_dir = tmp_path / "out"
    out_dir.mkdir()
    parquet_link = out_dir / "empresas0.parquet"
    parquet_link.symlink_to(victim)

    with pytest.raises((ValueError, OSError), match="link simbólico"):
        cnpydge.to_parquet(csv_path, parquet_link, kind="empresas")

    assert parquet_link.is_symlink()
    assert victim.read_bytes() == b"CONTEUDO_ORIGINAL_INTACTO"

    # Também valida link simbólico quebrado (dangling symlink) via orquestrador com converter_fn customizado
    dangling_target = tmp_path / "nao_deve_ser_criado.parquet"
    parquet_link.unlink()
    parquet_link.symlink_to(dangling_target)

    def _download(_url: str, dst: Path) -> Path:
        with zipfile.ZipFile(dst, "w") as zf:
            zf.writestr("Empresas0.csv", sample_empresa_csv_content)
        return dst

    orchestrator = RfbPipelineOrchestrator(
        output_directory=out_dir,
        working_directory=tmp_path / "work",
        downloader_fn=_download,
        converter_fn=lambda _s, d, _k: Path(d).write_bytes(b"PAR1") or 1,
    )
    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://mock/Empresas0.zip",
    )
    with pytest.raises((ValueError, OSError), match="link simbólico"):
        orchestrator.process_partition(partition)

    assert parquet_link.is_symlink()
    assert not dangling_target.exists()


@pytest.mark.parametrize("filename", ["pipeline_checkpoint.json", "pipeline_checkpoint.tmp"])
def test_checkpoint_store_refuses_symlink_in_json_or_tmp(
    tmp_path: Path,
    filename: str,
) -> None:
    """Recusa carregar ou gravar checkpoint quando .json ou .tmp é link simbólico."""
    victim = _make_victim_file(tmp_path)
    victim.write_text('{"Empresas0.zip": {"stage": "pending_download"}}', encoding="utf-8")
    original = victim.read_bytes()

    out_dir = tmp_path / "cp"
    out_dir.mkdir()
    manifest_path = out_dir / "pipeline_checkpoint.json"
    (out_dir / filename).symlink_to(victim)

    with pytest.raises((ValueError, OSError), match="link simbólico"):
        JsonCheckpointManifestStore(manifest_path)

    assert (out_dir / filename).is_symlink()
    assert victim.read_bytes() == original

    # Se plantado após a inicialização, _persist também deve recusar sem tocar no alvo
    (out_dir / filename).unlink()
    store = JsonCheckpointManifestStore(manifest_path)
    (out_dir / filename).symlink_to(victim)

    record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/Empresas0.zip",
        ),
        stage=RfbPartitionStage.PROCESSING_FAILED,
        error_message="erro",
    )
    with pytest.raises((ValueError, OSError), match="link simbólico"):
        store.record_partition_progress(record)

    assert (out_dir / filename).is_symlink()
    assert victim.read_bytes() == original


@pytest.mark.parametrize("filename", ["catalog.json", "catalog.tmp"])
def test_catalog_writer_refuses_symlink_in_json_or_tmp(
    tmp_path: Path,
    filename: str,
) -> None:
    """Recusa gravar catalog.json quando catalog.json ou catalog.tmp é link simbólico."""
    victim = _make_victim_file(tmp_path)
    out_dir = tmp_path / "cat"
    out_dir.mkdir()
    (out_dir / filename).symlink_to(victim)

    manifest = build_catalog_manifest([], output_directory=out_dir)
    with pytest.raises((ValueError, OSError), match="link simbólico"):
        write_catalog_manifest(manifest, out_dir / "catalog.json")

    assert (out_dir / filename).is_symlink()
    assert victim.read_bytes() == b"CONTEUDO_ORIGINAL_INTACTO"


@pytest.mark.parametrize("filename", ["cnpj.duckdb", "cnpj.duckdb.tmp"])
def test_duckdb_sink_refuses_symlink_in_db_or_spill_dir(
    tmp_path: Path,
    filename: str,
) -> None:
    """Recusa inicializar DuckDbSink quando cnpj.duckdb ou cnpj.duckdb.tmp é link simbólico."""
    victim_dir = tmp_path / "victim_dir"
    victim_dir.mkdir()
    sentinel = victim_dir / "importante.txt"
    sentinel.write_bytes(b"NAO_APAGAR")
    victim_file = _make_victim_file(tmp_path)

    out_dir = tmp_path / "db_out"
    out_dir.mkdir()
    link_target = victim_dir if filename.endswith(".tmp") else victim_file
    link_path = out_dir / filename
    link_path.symlink_to(link_target)

    sink = DuckDbSink()
    with pytest.raises((ValueError, OSError), match="link simbólico"):
        sink.initialize(out_dir)

    assert link_path.is_symlink()
    assert sentinel.read_bytes() == b"NAO_APAGAR"
    assert victim_file.read_bytes() == b"CONTEUDO_ORIGINAL_INTACTO"


def test_duckdb_sink_preserves_preexisting_db_tmp_directory(tmp_path: Path) -> None:
    """Não apaga <banco>.tmp que já existia antes da inicialização do DuckDbSink."""
    out_dir = tmp_path / "db_keep_tmp"
    out_dir.mkdir()
    preexisting_tmp = out_dir / "cnpj.duckdb.tmp"
    preexisting_tmp.mkdir()
    preexisting_file = preexisting_tmp / "em_uso_por_outro_processo.block"
    preexisting_file.write_bytes(b"DADOS_ATIVOS")

    # 1. Mesmo em falha na inicialização, o diretório pré-existente permanece intacto
    bad_sink = DuckDbSink(memory_limit="limite_invalido_xyz")
    with pytest.raises(RuntimeError):
        bad_sink.initialize(out_dir)
    assert preexisting_file.is_file()
    assert preexisting_file.read_bytes() == b"DADOS_ATIVOS"

    # 2. Mesmo após initialize + finalize e initialize + rollback, <banco>.tmp prévio não é apagado
    good_sink = DuckDbSink()
    good_sink.initialize(out_dir)
    good_sink.finalize(None)
    assert preexisting_file.is_file()
    assert preexisting_file.read_bytes() == b"DADOS_ATIVOS"

    rb_sink = DuckDbSink()
    rb_sink.initialize(out_dir)
    rb_sink.rollback()
    assert preexisting_file.is_file()
    assert preexisting_file.read_bytes() == b"DADOS_ATIVOS"
