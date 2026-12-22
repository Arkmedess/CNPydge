"""Suíte de testes TDD para a interface de linha de comando (CLI) do CNPydge.

Valida a árvore de subcomandos (run, convert, download, catalog, inspect),
renderização dual (Rich vs --format json), separação estrita stdout/stderr,
respeito a NO_COLOR/--no-color, logs estruturados (--log-format json),
exit codes POSIX (0, 1, 2, 130) e limpeza em interrupções SIGINT/SIGTERM.
"""

from __future__ import annotations

import json
import os
import re
import signal
from pathlib import Path
from unittest.mock import MagicMock

import cnpydge
import pytest
from cnpydge.cli import app, main
from cnpydge.network import RemoteFileMetadata
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)
from typer.testing import CliRunner

ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")


def test_cli_version_text_and_json() -> None:
    """Garante que --version exiba a versão em stdout com exit code 0 nos dois formatos."""
    runner = CliRunner()

    text_result = runner.invoke(app, ["--version"])
    assert text_result.exit_code == 0
    assert f"CNPydge v{cnpydge.version()}" in text_result.stdout

    json_result = runner.invoke(app, ["--format", "json", "--version"])
    assert json_result.exit_code == 0
    payload = json.loads(json_result.stdout)
    assert payload == {"version": cnpydge.version()}


def test_cli_no_args_displays_help_and_subcommands() -> None:
    """Garante que executar sem argumentos exiba a ajuda com todos os subcomandos e retorne 0."""
    runner = CliRunner()
    result = runner.invoke(app, [])

    assert result.exit_code == 0
    for cmd_name in ("run", "convert", "download", "catalog", "inspect"):
        assert cmd_name in result.stdout


def test_cli_invalid_arguments_return_exit_code_2() -> None:
    """Garante exit code 2 (erro de sintaxe/parâmetro) ao omitir opção obrigatória."""
    runner = CliRunner()
    result = runner.invoke(app, ["run"])

    assert result.exit_code == 2


def test_cli_run_subcommand_json_output_and_stderr_log_isolation(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Valida --format json limpo em stdout e logs estruturados isolados em stderr."""
    output_dir = tmp_path / "out"
    sample_partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://mock/Empresas0.zip",
        size_bytes=100,
    )
    sample_record = PartitionProcessingRecord(
        partition=sample_partition,
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=output_dir / "empresas0.parquet",
        rows_converted=42,
    )
    mock_run = MagicMock(return_value=[sample_record])
    monkeypatch.setattr("cnpydge.run_pipeline", mock_run)

    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "--format",
            "json",
            "--log-format",
            "json",
            "--no-color",
            "run",
            "--output-dir",
            str(output_dir),
            "--tables",
            "empresas,socios",
            "--profile",
            "balanced_rolling_eviction",
            "--max-partitions",
            "1",
        ],
    )

    assert result.exit_code == 0
    assert ANSI_ESCAPE_RE.search(result.stdout) is None

    payload = json.loads(result.stdout)
    assert payload["status"] == "ok"
    assert payload["total_partitions"] == 1
    assert payload["total_rows"] == 42
    assert payload["partitions"][0]["remote_filename"] == "Empresas0.zip"
    assert payload["partitions"][0]["rows_converted"] == 42

    mock_run.assert_called_once_with(
        output_dir=str(output_dir),
        tables=["empresas", "socios"],
        profile=DiskRetentionProfile.BALANCED_ROLLING_EVICTION.value,
        max_partitions=1,
    )


def test_cli_run_handles_runtime_error_with_exit_code_1(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Valida que erros de execução retornam exit code 1 e mensagem limpa em stderr."""
    monkeypatch.setattr(
        "cnpydge.run_pipeline",
        MagicMock(side_effect=RuntimeError("Erro de conexão RFB")),
    )
    runner = CliRunner()
    result = runner.invoke(app, ["run", "--output-dir", str(tmp_path)])

    assert result.exit_code == 1
    assert "Erro de conexão RFB" in result.stderr
    assert "Traceback" not in result.stderr


def test_cli_convert_real_csv_to_parquet_json_and_error(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Valida conversão avulsa via subcomando convert e falha com exit code 1 em erro."""
    csv_path = tmp_path / "empresas.csv"
    parquet_path = tmp_path / "empresas.parquet"
    csv_path.write_text(sample_empresa_csv_content, encoding="utf-8")

    runner = CliRunner()
    ok_result = runner.invoke(
        app,
        [
            "--format",
            "json",
            "convert",
            str(csv_path),
            str(parquet_path),
            "--kind",
            "empresas",
        ],
    )

    assert ok_result.exit_code == 0
    payload = json.loads(ok_result.stdout)
    assert payload["status"] == "ok"
    assert payload["kind"] == "empresas"
    assert payload["rows_converted"] == 2
    assert parquet_path.is_file()
    assert parquet_path.read_bytes()[:4] == b"PAR1"

    err_result = runner.invoke(
        app,
        [
            "convert",
            str(tmp_path / "nao_existe.csv"),
            str(parquet_path),
            "--kind",
            "empresas",
        ],
    )
    assert err_result.exit_code == 1
    assert "não encontrado" in err_result.stderr


def test_cli_download_subcommand_json_and_rich(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Valida descoberta + download concorrente via subcomando download."""
    discovered = [
        RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/Empresas0.zip",
            size_bytes=256,
        )
    ]
    saved_file = tmp_path / "Empresas0.zip"
    saved_file.write_bytes(b"zipbytes")

    mock_provider = MagicMock()
    mock_provider.discover_partitions.return_value = discovered
    monkeypatch.setattr(
        "cnpydge.cli.commands.WebDavPartitionDiscoveryProvider",
        MagicMock(return_value=mock_provider),
    )
    mock_dl = MagicMock(return_value=[saved_file])
    monkeypatch.setattr("cnpydge.download_files_concurrently", mock_dl)

    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "--format",
            "json",
            "download",
            "--output-dir",
            str(tmp_path),
            "--tables",
            "empresas",
            "--max-workers",
            "2",
            "--max-partitions",
            "1",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.stdout)
    assert payload["status"] == "ok"
    assert payload["downloaded_count"] == 1
    assert payload["files"] == [str(saved_file)]
    mock_dl.assert_called_once()


def test_cli_catalog_subcommand_lists_remote_partitions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valida listagem remota WebDAV via subcomando catalog em modo json e rich."""
    mock_crawler_instance = MagicMock()
    mock_crawler_instance.catalog.return_value = [
        RemoteFileMetadata(
            name="Empresas0.zip",
            url="https://mock/Empresas0.zip",
            size_bytes=1024,
            last_modified="2026-11-01",
        ),
        RemoteFileMetadata(
            name="Socios0.zip",
            url="https://mock/Socios0.zip",
            size_bytes=512,
            last_modified="2026-11-01",
        ),
    ]
    monkeypatch.setattr(
        "cnpydge.cli.commands.WebDavCrawler",
        MagicMock(return_value=mock_crawler_instance),
    )

    runner = CliRunner()
    json_result = runner.invoke(
        app,
        ["--format", "json", "catalog", "--tables", "empresas"],
    )
    assert json_result.exit_code == 0
    payload = json.loads(json_result.stdout)
    assert payload["total_files"] == 1
    assert payload["files"][0]["name"] == "Empresas0.zip"
    assert payload["files"][0]["table"] == "empresas"

    rich_result = runner.invoke(
        app,
        ["--no-color", "catalog"],
        env={"NO_COLOR": "1"},
    )
    assert rich_result.exit_code == 0
    assert ANSI_ESCAPE_RE.search(rich_result.stdout) is None
    assert "Empresas0.zip" in rich_result.stdout
    assert "Socios0.zip" in rich_result.stdout


def test_cli_inspect_subcommand_validates_manifest_and_checksums(
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Valida inspeção de catalog.json local e verificação SHA-256 com --verify-checksums."""
    from cnpydge.catalog import build_catalog_manifest, write_catalog_manifest

    csv_path = tmp_path / "Empresas0.csv"
    parquet_path = tmp_path / "empresas0.parquet"
    csv_path.write_text(sample_empresa_csv_content, encoding="utf-8")
    rows = cnpydge.to_parquet(csv_path, parquet_path, kind="empresas")

    record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/Empresas0.zip",
            size_bytes=200,
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=parquet_path,
        rows_converted=rows,
    )
    manifest = build_catalog_manifest([record], output_directory=tmp_path)
    write_catalog_manifest(manifest, tmp_path / "catalog.json")

    runner = CliRunner()
    ok_res = runner.invoke(
        app,
        ["--format", "json", "inspect", str(tmp_path), "--verify-checksums"],
    )
    assert ok_res.exit_code == 0
    ok_payload = json.loads(ok_res.stdout)
    assert ok_payload["total_partitions"] == 1
    assert ok_payload["checksum_verification"]["valid"] is True

    # Corrompe o arquivo Parquet e confirma falha de integridade (exit code 1)
    parquet_path.write_bytes(b"CORRUPTED")
    bad_res = runner.invoke(
        app,
        [
            "--format",
            "json",
            "inspect",
            str(tmp_path / "catalog.json"),
            "--verify-checksums",
        ],
    )
    assert bad_res.exit_code == 1
    assert "Divergência de checksum" in bad_res.stderr

    # Diretório sem catalog.json retorna exit code 1
    missing_res = runner.invoke(app, ["inspect", str(tmp_path / "vazio")])
    assert missing_res.exit_code == 1


@pytest.mark.parametrize("sig", [signal.SIGINT, signal.SIGTERM])
def test_cli_graceful_signal_cleanup_and_exit_130(
    sig: signal.Signals,
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Garante exit code 130, ausência de stacktrace e limpeza de .part/.tmp em SIGINT/SIGTERM."""
    output_dir = tmp_path / "out"
    work_dir = output_dir / ".tmp_work"
    work_dir.mkdir(parents=True)
    part_file = work_dir / "Empresas0.zip.part"
    tmp_file = work_dir / "checkpoint.tmp"
    final_parquet = output_dir / "empresas0.parquet"
    part_file.write_bytes(b"partial")
    tmp_file.write_bytes(b"temp")
    final_parquet.write_bytes(b"PAR1finalPAR1")

    def simulate_signal(**_kwargs: object) -> list[PartitionProcessingRecord]:
        os.kill(os.getpid(), sig)
        return []

    monkeypatch.setattr("cnpydge.run_pipeline", simulate_signal)

    exit_code = main(["run", "--output-dir", str(output_dir)])
    captured = capsys.readouterr()

    assert exit_code == 130
    assert "interrompida" in captured.err.lower()
    assert "Traceback" not in captured.err
    assert not part_file.exists()
    assert not tmp_file.exists()
    assert final_parquet.exists()


def test_cli_rich_rendering_across_subcommands(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Valida renderização Rich sem cores (NO_COLOR) para run, convert, download e inspect."""
    from cnpydge.catalog import build_catalog_manifest, write_catalog_manifest

    output_dir = tmp_path / "out"
    output_dir.mkdir()
    csv_path = tmp_path / "Empresas0.csv"
    parquet_path = output_dir / "empresas0.parquet"
    csv_path.write_text(sample_empresa_csv_content, encoding="utf-8")

    runner = CliRunner()
    convert_res = runner.invoke(
        app,
        [
            "--no-color",
            "convert",
            str(csv_path),
            str(parquet_path),
            "--kind",
            "empresas",
        ],
    )
    assert convert_res.exit_code == 0
    assert "Conversão Parquet" in convert_res.stdout
    assert ANSI_ESCAPE_RE.search(convert_res.stdout) is None

    sample_record = PartitionProcessingRecord(
        partition=RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://custom/Empresas0.zip",
            size_bytes=120,
        ),
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=parquet_path,
        rows_converted=2,
    )
    monkeypatch.setattr("cnpydge.run_pipeline", MagicMock(return_value=[sample_record]))
    run_res = runner.invoke(
        app,
        [
            "--no-color",
            "--verbose",
            "run",
            "--output-dir",
            str(output_dir),
            "--base-url",
            "https://custom/",
        ],
    )
    assert run_res.exit_code == 0
    assert "Empresas0.zip" in run_res.stdout

    saved_zip = tmp_path / "Empresas0.zip"
    saved_zip.write_bytes(b"zip")
    mock_provider = MagicMock()
    mock_provider.discover_partitions.return_value = [sample_record.partition]
    monkeypatch.setattr(
        "cnpydge.cli.commands.WebDavPartitionDiscoveryProvider",
        MagicMock(return_value=mock_provider),
    )
    monkeypatch.setattr(
        "cnpydge.download_files_concurrently",
        MagicMock(return_value=[saved_zip]),
    )
    dl_res = runner.invoke(app, ["--no-color", "download", "-o", str(tmp_path)])
    assert dl_res.exit_code == 0
    assert "Downloads Concluídos" in dl_res.stdout

    manifest = build_catalog_manifest([sample_record], output_directory=output_dir)
    write_catalog_manifest(manifest, output_dir / "catalog.json")
    inspect_res = runner.invoke(app, ["--no-color", "inspect", str(output_dir)])
    assert inspect_res.exit_code == 0
    assert "Inspeção de Manifesto" in inspect_res.stdout


def test_cli_error_paths_and_main_usage_exit_code_2(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Valida tratamento de falhas em download, catalog, inspect e main() com erro de sintaxe."""
    runner = CliRunner()

    # main() com argumento faltando retorna exit code 2
    assert main(["run"]) == 2
    err_out = capsys.readouterr().err
    assert "Missing option" in err_out or "output-dir" in err_out

    # download falhando retorna exit code 1
    mock_provider = MagicMock()
    mock_provider.discover_partitions.side_effect = RuntimeError("Erro WebDAV")
    monkeypatch.setattr(
        "cnpydge.cli.commands.WebDavPartitionDiscoveryProvider",
        MagicMock(return_value=mock_provider),
    )
    dl_err = runner.invoke(app, ["download", "-o", str(tmp_path)])
    assert dl_err.exit_code == 1
    assert "Falha ao baixar partições" in dl_err.stderr

    # catalog falhando retorna exit code 1
    mock_crawler = MagicMock()
    mock_crawler.catalog.side_effect = OSError("Timeout remoto")
    monkeypatch.setattr(
        "cnpydge.cli.commands.WebDavCrawler",
        MagicMock(return_value=mock_crawler),
    )
    cat_err = runner.invoke(app, ["catalog"])
    assert cat_err.exit_code == 1
    assert "Falha ao consultar catálogo remoto" in cat_err.stderr

    # inspect com JSON corrompido, estrutura não-dict e arquivo Parquet ausente
    corrupted = tmp_path / "corrupted.json"
    corrupted.write_text("{invalido", encoding="utf-8")
    assert runner.invoke(app, ["inspect", str(corrupted)]).exit_code == 1

    not_dict = tmp_path / "list.json"
    not_dict.write_text("[1, 2, 3]", encoding="utf-8")
    assert runner.invoke(app, ["inspect", str(not_dict)]).exit_code == 1

    missing_parquet = tmp_path / "missing_parquet.json"
    missing_parquet.write_text(
        json.dumps(
            {
                "partitions": [
                    {"parquet_filename": "nao_existe.parquet", "sha256": "abc"}
                ]
            }
        ),
        encoding="utf-8",
    )
    missing_res = runner.invoke(
        app, ["inspect", str(missing_parquet), "--verify-checksums"]
    )
    assert missing_res.exit_code == 1
    assert "Arquivo Parquet ausente" in missing_res.stderr


def test_cli_run_with_sink_duckdb_creates_database(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    sample_empresa_csv_content: str,
) -> None:
    """Valida integração da flag --sink duckdb na CLI gerando cnpj.duckdb ponta a ponta."""
    import zipfile

    import duckdb

    output_dir = tmp_path / "out_cli_duckdb"
    remote_dir = tmp_path / "remote_cli"
    remote_dir.mkdir(parents=True)
    emp_zip = remote_dir / "Empresas0.zip"
    with zipfile.ZipFile(emp_zip, "w") as zf:
        zf.writestr("Empresas0.csv", sample_empresa_csv_content)

    mock_provider = MagicMock()
    mock_provider.discover_partitions.return_value = [
        RfbTablePartition(
            remote_filename="Empresas0.zip",
            table_canonical_name="empresas",
            download_url="https://mock/Empresas0.zip",
            size_bytes=emp_zip.stat().st_size,
        )
    ]
    monkeypatch.setattr(
        "cnpydge.pipeline.rfb_pipeline_orchestrator.WebDavPartitionDiscoveryProvider",
        MagicMock(return_value=mock_provider),
    )

    def fake_download(url: str, dest: Path) -> Path:
        dest.write_bytes(emp_zip.read_bytes())
        return dest

    monkeypatch.setattr(
        "cnpydge.pipeline.rfb_pipeline_orchestrator.download_file",
        fake_download,
    )

    runner = CliRunner()
    result = runner.invoke(
        app,
        [
            "--format",
            "json",
            "run",
            "--output-dir",
            str(output_dir),
            "--sink",
            "duckdb",
        ],
    )

    assert result.exit_code == 0
    payload = json.loads(result.stdout)
    assert payload["status"] == "ok"
    assert payload["total_rows"] == 2

    db_path = output_dir / "cnpj.duckdb"
    assert db_path.is_file()
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT COUNT(*) FROM empresas").fetchone() == (2,)


def test_cli_run_with_sink_duckdb_without_optional_dependency_fails_clearly(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Garante que --sink duckdb falhe com mensagem clara em stderr e exit != 0 sem duckdb."""
    import sys

    monkeypatch.setitem(sys.modules, "duckdb", None)
    mock_run = MagicMock()
    monkeypatch.setattr("cnpydge.run_pipeline", mock_run)

    runner = CliRunner()
    result = runner.invoke(
        app,
        ["run", "--output-dir", str(tmp_path / "out"), "--sink", "duckdb"],
    )

    assert result.exit_code != 0
    assert "duckdb" in result.stderr.lower()
    assert "Traceback" not in result.stderr
    mock_run.assert_not_called()


def test_cli_catalog_fails_when_table_filter_matches_nothing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garante exit != 0 e erro limpo em cnpydge catalog quando --tables não casa com nada."""
    mock_crawler_instance = MagicMock()
    mock_crawler_instance.catalog.return_value = [
        RemoteFileMetadata(
            name="Empresas0.zip",
            url="https://mock/Empresas0.zip",
            size_bytes=1024,
        )
    ]
    monkeypatch.setattr(
        "cnpydge.cli.commands.WebDavCrawler",
        MagicMock(return_value=mock_crawler_instance),
    )

    runner = CliRunner()
    res = runner.invoke(app, ["catalog", "--tables", "inexistente"])
    assert res.exit_code == 1
    assert "Traceback" not in res.stderr
    assert "inexistente" in res.stderr


def test_cli_run_handles_bad_zip_file_without_traceback(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """Garante exit != 0 e ausência de traceback quando o extrator levanta BadZipFile."""
    import zipfile

    def raise_bad_zip(**_kwargs: object) -> list[PartitionProcessingRecord]:
        raise zipfile.BadZipFile("arquivo ZIP truncado")

    monkeypatch.setattr("cnpydge.run_pipeline", raise_bad_zip)
    runner = CliRunner()
    res = runner.invoke(app, ["run", "--output-dir", str(tmp_path / "out")])

    assert res.exit_code == 1
    assert "Traceback" not in res.stderr
    assert "ZIP" in res.stderr
