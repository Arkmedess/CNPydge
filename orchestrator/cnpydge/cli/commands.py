"""Aplicação Typer e despachador principal da interface CLI do CNPydge."""

from __future__ import annotations

import json
import logging
import os
import sys
import zipfile
from dataclasses import dataclass, field
from enum import StrEnum
from pathlib import Path
from typing import Annotated, Any, Final

import httpx
import typer

import cnpydge
from cnpydge.catalog.manifest_builder import compute_file_sha256
from cnpydge.changes import compare_months
from cnpydge.cli.renderers import (
    CliFormat,
    LogFormat,
    emit_error,
    emit_json,
    is_no_color_enabled,
    render_catalog_table,
    render_convert_summary,
    render_download_summary,
    render_inspect_summary,
    render_run_summary,
)
from cnpydge.cli.signals import (
    GracefulShutdownError,
    cleanup_temporary_artifacts,
    graceful_signal_scope,
)
from cnpydge.logging import setup_logging
from cnpydge.network.crawler import WebDavCrawler
from cnpydge.network.rfb_source import RFB_WEBDAV_URL
from cnpydge.object_storage import upload_month
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
)
from cnpydge.pipeline.webdav_partition_discovery import WebDavPartitionDiscoveryProvider
from cnpydge.sinks import DuckDbSink, DuckDbSinkMode

DEFAULT_RFB_BASE_URL: Final[str] = RFB_WEBDAV_URL
_COMMANDS_PANEL: Final[str] = "Comandos disponíveis:"


class CliSink(StrEnum):
    """Conectores analíticos suportados pela opção --sink do subcomando run."""

    DUCKDB = "duckdb"


app = typer.Typer(
    name="cnpydge",
    help="CNPydge - Pipeline de alta vazão para Dados Públicos de CNPJ da Receita Federal.",
    epilog="Execute 'cnpydge <comando> --help' para detalhes sobre subcomandos específicos.",
    add_completion=False,
    no_args_is_help=False,
    rich_markup_mode="rich",
)


@dataclass(slots=True)
class CliState:
    """Estado compartilhado da invocação CLI entre callback global e subcomandos."""

    output_format: CliFormat = CliFormat.RICH
    log_format: LogFormat = LogFormat.TEXT
    no_color: bool = False
    verbose: bool = False
    cleanup_dirs: list[Path] = field(default_factory=list)


def _get_state(ctx: typer.Context) -> CliState:
    """Obtém ou inicializa o estado compartilhado no contexto Typer."""
    if isinstance(ctx.obj, CliState):
        return ctx.obj
    state = CliState()
    ctx.obj = state
    return state


def _parse_tables_csv(raw_tables: str | None) -> list[str] | None:
    """Converte lista de tabelas separadas por vírgula em lista normalizada."""
    if not raw_tables:
        return None
    parsed = [item.strip() for item in raw_tables.split(",") if item.strip()]
    return parsed or None


def _resolve_manifest_path(target: Path) -> Path:
    """Resolve o caminho do manifesto catalog.json a partir de arquivo ou diretório."""
    if target.is_dir():
        return target / "catalog.json"
    return target


def _verify_manifest_checksums(
    manifest_path: Path,
    manifest_data: dict[str, Any],
) -> tuple[bool, list[str]]:
    """Valida existência e digest SHA-256 de todas as partições listadas no manifesto."""
    base_dir = manifest_path.parent
    raw_partitions = manifest_data.get("partitions", [])
    if not isinstance(raw_partitions, list):
        return False, ["Campo 'partitions' inválido no manifesto catalog.json."]

    errors: list[str] = []
    for entry in raw_partitions:
        if not isinstance(entry, dict):
            continue
        parquet_rel = str(entry.get("parquet_filename", ""))
        expected_sha = str(entry.get("sha256", ""))
        parquet_file = base_dir / parquet_rel
        if not parquet_file.is_file():
            errors.append(f"Arquivo Parquet ausente: '{parquet_file}'.")
            continue
        actual_sha = compute_file_sha256(parquet_file)
        if actual_sha != expected_sha:
            errors.append(
                f"Divergência de checksum SHA-256 em '{parquet_rel}': "
                f"esperado '{expected_sha}', obtido '{actual_sha}'."
            )

    return len(errors) == 0, errors


def _serialize_run_payload(
    output_dir: Path,
    records: list[PartitionProcessingRecord],
) -> dict[str, Any]:
    """Serializa o resultado do subcomando run para saída estruturada --format json."""
    return {
        "status": "ok",
        "output_dir": str(output_dir),
        "total_partitions": len(records),
        "total_rows": sum(record.rows_converted for record in records),
        "partitions": [
            {
                "remote_filename": record.partition.remote_filename,
                "table": record.partition.table_canonical_name,
                "stage": str(record.stage),
                "rows_converted": record.rows_converted,
                "parquet_output_path": (
                    str(record.parquet_output_path)
                    if record.parquet_output_path is not None
                    else None
                ),
            }
            for record in records
        ],
    }


@app.callback(invoke_without_command=True)
def root_callback(
    ctx: typer.Context,
    version: Annotated[
        bool,
        typer.Option(
            "-v",
            "--version",
            help="Exibe a versão atual do sistema e encerra.",
        ),
    ] = False,
    output_format: Annotated[
        CliFormat,
        typer.Option(
            "--format",
            case_sensitive=False,
            help="Formato de saída em stdout ('rich' ou 'json').",
        ),
    ] = CliFormat.RICH,
    log_format: Annotated[
        LogFormat,
        typer.Option(
            "--log-format",
            case_sensitive=False,
            help="Formato dos logs operacionais em stderr ('text' ou 'json').",
        ),
    ] = LogFormat.TEXT,
    no_color: Annotated[
        bool,
        typer.Option(
            "--no-color",
            help="Desativa cores ANSI na renderização do terminal.",
        ),
    ] = False,
    verbose: Annotated[
        bool,
        typer.Option(
            "--verbose",
            "--debug",
            help="Habilita logs detalhados de diagnóstico (DEBUG) em stderr.",
        ),
    ] = False,
) -> None:
    """Configura formato global, logging em stderr e despacha --version ou ajuda."""
    state = _get_state(ctx)
    state.output_format = output_format
    state.log_format = log_format
    state.no_color = is_no_color_enabled(no_color)
    state.verbose = verbose

    log_level = logging.DEBUG if verbose else logging.INFO
    setup_logging(level=log_level, json_format=(log_format == LogFormat.JSON))

    if version:
        current_version = cnpydge.version()
        if output_format == CliFormat.JSON:
            emit_json({"version": current_version})
        else:
            sys.stdout.write(f"CNPydge v{current_version}\n")
        raise typer.Exit(code=0)

    if ctx.invoked_subcommand is None:
        sys.stdout.write(f"{ctx.get_help()}\n")
        raise typer.Exit(code=0)


@app.command("run", rich_help_panel=_COMMANDS_PANEL)
def run_command(
    ctx: typer.Context,
    output_dir: Annotated[
        Path,
        typer.Option(
            "-o",
            "--output-dir",
            help="Diretório de destino para armazenamento dos arquivos Parquet e catalog.json.",
        ),
    ],
    tables: Annotated[
        str | None,
        typer.Option(
            "-t",
            "--tables",
            help="Lista de tabelas separadas por vírgula (ex.: 'empresas,socios').",
        ),
    ] = None,
    profile: Annotated[
        DiskRetentionProfile,
        typer.Option(
            "-p",
            "--profile",
            case_sensitive=False,
            help="Perfil declarativo de retenção em disco temporário.",
        ),
    ] = DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
    base_url: Annotated[
        str,
        typer.Option(
            "--base-url",
            help="URL base do repositório WebDAV da Receita Federal.",
        ),
    ] = DEFAULT_RFB_BASE_URL,
    max_partitions: Annotated[
        int | None,
        typer.Option(
            "--max-partitions",
            min=1,
            help="Limite opcional de partições a processar.",
        ),
    ] = None,
    sink: Annotated[
        CliSink | None,
        typer.Option(
            "--sink",
            case_sensitive=False,
            help="Conector opcional de destino analítico (ex.: 'duckdb').",
        ),
    ] = None,
    sink_mode: Annotated[
        DuckDbSinkMode,
        typer.Option(
            "--sink-mode",
            case_sensitive=False,
            help="Modo de materialização para o conector DuckDB ('external_views', 'physical_tables' ou 'serving', base de consulta de empresas ativas com arquivo de fichas).",
        ),
    ] = DuckDbSinkMode.EXTERNAL_VIEWS,
) -> None:
    """Executa a esteira completa de download, extração atômica e conversão para Parquet."""
    state = _get_state(ctx)
    state.cleanup_dirs.extend([output_dir, output_dir / ".tmp_work"])
    parsed_tables = _parse_tables_csv(tables)

    run_kwargs: dict[str, Any] = {
        "output_dir": str(output_dir),
        "tables": parsed_tables,
        "profile": profile.value,
    }
    if base_url != DEFAULT_RFB_BASE_URL:
        run_kwargs["base_url"] = base_url
    if max_partitions is not None:
        run_kwargs["max_partitions"] = max_partitions

    try:
        if sink == CliSink.DUCKDB:
            run_kwargs["sink"] = DuckDbSink(mode=sink_mode)
        records = cnpydge.run_pipeline(**run_kwargs)
    except (
        RuntimeError,
        ValueError,
        OSError,
        TimeoutError,
        httpx.HTTPError,
        zipfile.BadZipFile,
    ) as exc:
        emit_error(
            f"Erro durante a execução do pipeline: {exc}",
            no_color=state.no_color,
        )
        raise typer.Exit(code=1) from None

    if state.output_format == CliFormat.JSON:
        emit_json(_serialize_run_payload(output_dir, records))
        return

    render_run_summary(records, str(output_dir), no_color=state.no_color)


@app.command("convert", rich_help_panel=_COMMANDS_PANEL)
def convert_command(
    ctx: typer.Context,
    src: Annotated[
        Path,
        typer.Argument(help="Caminho do arquivo CSV de origem."),
    ],
    dst: Annotated[
        Path,
        typer.Argument(help="Caminho do arquivo Parquet de destino."),
    ],
    kind: Annotated[
        str,
        typer.Option(
            "-k",
            "--kind",
            help="Tipo canônico da tabela do CNPJ (ex.: empresas, socios, estabelecimentos).",
        ),
    ] = "empresas",
) -> None:
    """Converte um arquivo CSV local do CNPJ diretamente para Apache Parquet."""
    state = _get_state(ctx)
    try:
        rows_converted = cnpydge.to_parquet(src, dst, kind=kind)
    except (FileNotFoundError, ValueError, RuntimeError, OSError) as exc:
        emit_error(str(exc), no_color=state.no_color)
        raise typer.Exit(code=1) from None

    if state.output_format == CliFormat.JSON:
        emit_json(
            {
                "status": "ok",
                "src": str(src),
                "dst": str(dst),
                "kind": kind.lower(),
                "rows_converted": rows_converted,
            }
        )
        return

    render_convert_summary(
        str(src),
        str(dst),
        kind.lower(),
        rows_converted,
        no_color=state.no_color,
    )


@app.command("download", rich_help_panel=_COMMANDS_PANEL)
def download_command(
    ctx: typer.Context,
    output_dir: Annotated[
        Path,
        typer.Option(
            "-o",
            "--output-dir",
            help="Diretório local onde os arquivos compactados .zip serão salvos.",
        ),
    ],
    tables: Annotated[
        str | None,
        typer.Option(
            "-t",
            "--tables",
            help="Lista de tabelas separadas por vírgula para filtrar downloads.",
        ),
    ] = None,
    base_url: Annotated[
        str,
        typer.Option(
            "--base-url",
            help="URL base do repositório WebDAV da Receita Federal.",
        ),
    ] = DEFAULT_RFB_BASE_URL,
    max_workers: Annotated[
        int,
        typer.Option(
            "-w",
            "--max-workers",
            min=1,
            max=16,
            help="Número máximo de downloads simultâneos.",
        ),
    ] = 4,
    max_partitions: Annotated[
        int | None,
        typer.Option(
            "--max-partitions",
            min=1,
            help="Limite opcional de partições a baixar.",
        ),
    ] = None,
) -> None:
    """Descobre e baixa partições remotas da RFB via HTTP streaming resumable."""
    state = _get_state(ctx)
    state.cleanup_dirs.append(output_dir)
    parsed_tables = _parse_tables_csv(tables)

    try:
        provider = WebDavPartitionDiscoveryProvider()
        partitions = provider.discover_partitions(
            target_location=base_url,
            table_filter=parsed_tables,
            max_partitions=max_partitions,
        )
        items = [
            (partition.download_url, output_dir / partition.remote_filename)
            for partition in partitions
        ]
        downloaded_paths = cnpydge.download_files_concurrently(
            items, max_workers=max_workers, verify_zip_signature=True
        )
    except (
        RuntimeError,
        ValueError,
        OSError,
        TimeoutError,
        httpx.HTTPError,
        zipfile.BadZipFile,
    ) as exc:
        emit_error(f"Falha ao baixar partições: {exc}", no_color=state.no_color)
        raise typer.Exit(code=1) from None

    rendered_files = [str(path) for path in downloaded_paths]
    if state.output_format == CliFormat.JSON:
        emit_json(
            {
                "status": "ok",
                "output_dir": str(output_dir),
                "downloaded_count": len(rendered_files),
                "files": rendered_files,
            }
        )
        return

    render_download_summary(rendered_files, str(output_dir), no_color=state.no_color)


@app.command("catalog", rich_help_panel=_COMMANDS_PANEL)
def catalog_command(
    ctx: typer.Context,
    base_url: Annotated[
        str,
        typer.Option(
            "--base-url",
            help="URL base do repositório WebDAV da Receita Federal.",
        ),
    ] = DEFAULT_RFB_BASE_URL,
    pattern: Annotated[
        str,
        typer.Option(
            "--pattern",
            help="Padrão glob para filtragem dos arquivos remotos.",
        ),
    ] = "*.zip",
    tables: Annotated[
        str | None,
        typer.Option(
            "-t",
            "--tables",
            help="Lista de tabelas canônicas separadas por vírgula para filtro.",
        ),
    ] = None,
) -> None:
    """Lista os arquivos e partições disponíveis no repositório remoto WebDAV da RFB."""
    state = _get_state(ctx)
    parsed_tables = _parse_tables_csv(tables)

    try:
        crawler = WebDavCrawler()
        discovered = crawler.catalog(base_url, pattern=pattern)
    except (RuntimeError, ValueError, OSError, TimeoutError, httpx.HTTPError) as exc:
        emit_error(
            f"Falha ao consultar catálogo remoto: {exc}",
            no_color=state.no_color,
        )
        raise typer.Exit(code=1) from None

    if parsed_tables is not None:
        allowed = {name.lower() for name in parsed_tables}
        available = sorted(
            {item.table_kind for item in discovered if item.table_kind is not None}
        )
        discovered = [
            item
            for item in discovered
            if item.table_kind is not None and item.table_kind in allowed
        ]
        if not discovered:
            emit_error(
                f"Nenhum arquivo remoto corresponde ao filtro de tabelas {parsed_tables}. "
                f"Tabelas disponíveis na origem: {available}.",
                no_color=state.no_color,
            )
            raise typer.Exit(code=1)

    if state.output_format == CliFormat.JSON:
        emit_json(
            {
                "status": "ok",
                "base_url": base_url,
                "total_files": len(discovered),
                "files": [
                    {
                        "name": item.name,
                        "table": item.table_kind,
                        "size_bytes": item.size_bytes,
                        "url": item.url,
                        "last_modified": item.last_modified,
                    }
                    for item in discovered
                ],
            }
        )
        return

    render_catalog_table(discovered, base_url, no_color=state.no_color)


def _load_manifest_dict(manifest_path: Path, *, no_color: bool) -> dict[str, Any]:
    """Lê e valida a estrutura JSON de um arquivo catalog.json local."""
    if not manifest_path.is_file():
        emit_error(f"Manifesto não encontrado em '{manifest_path}'.", no_color=no_color)
        raise typer.Exit(code=1)

    try:
        manifest_data = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError) as exc:
        emit_error(
            f"Falha ao ler manifesto '{manifest_path}': {exc}",
            no_color=no_color,
        )
        raise typer.Exit(code=1) from None

    if not isinstance(manifest_data, dict):
        emit_error(f"Estrutura JSON inválida em '{manifest_path}'.", no_color=no_color)
        raise typer.Exit(code=1)

    return manifest_data


@app.command("inspect", rich_help_panel=_COMMANDS_PANEL)
def inspect_command(
    ctx: typer.Context,
    target: Annotated[
        Path,
        typer.Argument(
            help="Caminho para catalog.json ou diretório contendo o manifesto.",
        ),
    ] = Path("."),
    verify_checksums: Annotated[
        bool,
        typer.Option(
            "--verify-checksums",
            help="Valida existência física e hash SHA-256 de cada arquivo Parquet listado.",
        ),
    ] = False,
) -> None:
    """Inspeciona um manifesto local catalog.json e valida integridade opcionalmente."""
    state = _get_state(ctx)
    manifest_path = _resolve_manifest_path(target)
    manifest_data = _load_manifest_dict(manifest_path, no_color=state.no_color)

    if verify_checksums:
        valid, checksum_errors = _verify_manifest_checksums(
            manifest_path, manifest_data
        )
        if not valid:
            for err in checksum_errors:
                emit_error(err, no_color=state.no_color)
            raise typer.Exit(code=1)
        manifest_data["checksum_verification"] = {
            "valid": True,
            "checked_partitions": len(manifest_data.get("partitions", [])),
        }

    if state.output_format == CliFormat.JSON:
        emit_json(manifest_data)
        return

    render_inspect_summary(manifest_data, no_color=state.no_color)


@app.command("compare", rich_help_panel=_COMMANDS_PANEL)
def compare_command(
    ctx: typer.Context,
    old_dir: Annotated[Path, typer.Argument(help="Pasta do mês anterior.")],
    new_dir: Annotated[Path, typer.Argument(help="Pasta do mês novo.")],
    output: Annotated[
        Path,
        typer.Option("-o", "--output", help="Parquet de mudanças a gravar."),
    ],
) -> None:
    """Grava o que mudou entre dois meses montados no modo 'serving'."""
    state = _get_state(ctx)
    try:
        summary = compare_months(old_dir, new_dir, output)
    except (RuntimeError, ValueError, OSError) as exc:
        emit_error(str(exc), no_color=state.no_color)
        raise typer.Exit(code=1) from None

    if state.output_format == CliFormat.JSON:
        emit_json({"status": "ok", "output": str(output), **summary})
        return
    for table, counts in summary["tabelas"].items():
        totals = ", ".join(f"{total} {kind}" for kind, total in counts.items())
        sys.stdout.write(f"{table}: {totals}\n")


@app.command("upload", rich_help_panel=_COMMANDS_PANEL)
def upload_command(
    ctx: typer.Context,
    month_dir: Annotated[
        Path, typer.Argument(help="Pasta do mês publicado (ex.: dados/atual).")
    ],
    url: Annotated[str, typer.Argument(help="Destino: s3://bucket/prefixo.")],
    parquet: Annotated[
        bool, typer.Option("--parquet", help="Envia também as tabelas em Parquet.")
    ] = False,
) -> None:
    """Envia um mês pronto para S3, Cloudflare R2 ou MinIO (credenciais em AWS_*)."""
    state = _get_state(ctx)
    try:
        pointer = upload_month(month_dir, url, parquets=parquet)
    except (RuntimeError, ValueError, OSError) as exc:
        emit_error(str(exc), no_color=state.no_color)
        raise typer.Exit(code=1) from None

    if state.output_format == CliFormat.JSON:
        emit_json({"status": "ok", **pointer})
        return
    sys.stdout.write(
        f"{pointer['mes']}: {len(pointer['arquivos'])} arquivo(s) no bucket.\n"
    )


@app.command("serve", rich_help_panel=_COMMANDS_PANEL)
def serve_command(
    ctx: typer.Context,
    base_dir: Annotated[
        Path, typer.Argument(help="Pasta publicada (ex.: dados/atual).")
    ],
    host: Annotated[
        str, typer.Option(help="Endereço; fora de 127.0.0.1 exige CNPYDGE_API_KEY.")
    ] = "127.0.0.1",
    port: Annotated[int, typer.Option(min=1, max=65535)] = 8000,
) -> None:
    """Sobe a API HTTP de consulta, somente leitura."""
    state = _get_state(ctx)
    try:
        # Import tardio: a API é uma dependência opcional.
        from cnpydge.server import serve

        serve(
            base_dir, host=host, port=port, api_key=os.getenv("CNPYDGE_API_KEY") or None
        )
    except (GracefulShutdownError, KeyboardInterrupt):
        return
    except (RuntimeError, ValueError, OSError) as exc:
        emit_error(str(exc), no_color=state.no_color)
        raise typer.Exit(code=1) from None


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada programático da CLI com mapeamento estrito de exit codes.

    Args:
        argv: Lista opcional de argumentos de linha de comando (padrão: sys.argv[1:]).

    Returns:
        Código de saída POSIX (0 sucesso, 1 erro de runtime, 2 sintaxe, 130 sinal).
    """
    args = sys.argv[1:] if argv is None else argv
    state = CliState()

    try:
        with graceful_signal_scope():
            result = app(
                args=args,
                prog_name="cnpydge",
                standalone_mode=False,
                obj=state,
            )
        if isinstance(result, int):
            if result == 130:
                cleanup_temporary_artifacts(state.cleanup_dirs)
                sys.stderr.write(
                    "Execução interrompida pelo usuário. Artefatos temporários limpos.\n"
                )
            return result
        return 0
    except typer.Exit as exc:
        return int(exc.exit_code)
    except typer.TyperException as exc:
        emit_error(exc.format_message(), no_color=state.no_color)
        return int(exc.exit_code)
    except (GracefulShutdownError, KeyboardInterrupt):
        cleanup_temporary_artifacts(state.cleanup_dirs)
        sys.stderr.write(
            "Execução interrompida pelo usuário. Artefatos temporários limpos.\n"
        )
        return 130
