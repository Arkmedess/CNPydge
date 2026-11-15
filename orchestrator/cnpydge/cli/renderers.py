"""Utilitários de renderização dual (Rich vs JSON) e separação de canais stdout/stderr."""

from __future__ import annotations

import json
import os
import sys
from collections.abc import Sequence
from enum import StrEnum
from typing import Any

from rich.console import Console
from rich.table import Table

from cnpydge.network.crawler import RemoteFileMetadata
from cnpydge.pipeline.partition_models import PartitionProcessingRecord


class CliFormat(StrEnum):
    """Formato de renderização dos dados de negócio emitidos em stdout."""

    RICH = "rich"
    JSON = "json"


class LogFormat(StrEnum):
    """Formato de emissão dos logs operacionais direcionados a stderr."""

    TEXT = "text"
    JSON = "json"


def is_no_color_enabled(no_color_flag: bool) -> bool:
    """Retorna True se a flag --no-color ou a variável de ambiente NO_COLOR estiver ativa."""
    return no_color_flag or bool(os.environ.get("NO_COLOR", ""))


def create_console(*, stderr: bool = False, no_color: bool = False) -> Console:
    """Cria instância Rich Console vinculada ao stream atual com suporte a NO_COLOR."""
    disable_color = is_no_color_enabled(no_color)
    target_stream = sys.stderr if stderr else sys.stdout
    return Console(
        file=target_stream,
        stderr=stderr,
        no_color=disable_color,
        highlight=not disable_color,
    )


def emit_json(payload: dict[str, Any]) -> None:
    """Serializa payload estruturado em JSON puro diretamente para stdout."""
    sys.stdout.write(f"{json.dumps(payload, ensure_ascii=False, indent=2)}\n")


def emit_error(message: str, *, no_color: bool = False) -> None:
    """Emite mensagem de erro higienizada estritamente no canal stderr."""
    if is_no_color_enabled(no_color):
        sys.stderr.write(f"Erro: {message}\n")
        return
    console = create_console(stderr=True, no_color=no_color)
    console.print(f"[bold red]Erro:[/bold red] {message}")


def render_run_summary(
    records: Sequence[PartitionProcessingRecord],
    output_dir: str,
    *,
    no_color: bool = False,
) -> None:
    """Renderiza tabela resumo das partições processadas pelo subcomando run em stdout."""
    console = create_console(stderr=False, no_color=no_color)
    table = Table(title=f"CNPydge - Resumo da Execução ({output_dir})")
    table.add_column("Arquivo", style="cyan")
    table.add_column("Tabela", style="magenta")
    table.add_column("Estágio", style="green")
    table.add_column("Linhas", justify="right")

    total_rows = 0
    for record in records:
        total_rows += record.rows_converted
        table.add_row(
            record.partition.remote_filename,
            record.partition.table_canonical_name,
            str(record.stage),
            f"{record.rows_converted:,}",
        )

    console.print(table)
    console.print(
        f"Total: {len(records)} partição(ões) | {total_rows:,} registro(s) convertido(s)."
    )


def render_convert_summary(
    src: str,
    dst: str,
    kind: str,
    rows_converted: int,
    *,
    no_color: bool = False,
) -> None:
    """Renderiza resumo de conversão avulsa CSV -> Parquet em stdout."""
    console = create_console(stderr=False, no_color=no_color)
    table = Table(title="CNPydge - Conversão Parquet")
    table.add_column("Campo", style="cyan")
    table.add_column("Valor")
    table.add_row("Origem", src)
    table.add_row("Destino", dst)
    table.add_row("Tabela", kind)
    table.add_row("Linhas Convertidas", f"{rows_converted:,}")
    console.print(table)


def render_download_summary(
    files: Sequence[str],
    output_dir: str,
    *,
    no_color: bool = False,
) -> None:
    """Renderiza resumo dos arquivos baixados pelo subcomando download em stdout."""
    console = create_console(stderr=False, no_color=no_color)
    table = Table(title=f"CNPydge - Downloads Concluídos ({output_dir})")
    table.add_column("#", justify="right", style="cyan")
    table.add_column("Arquivo Local")
    for idx, file_path in enumerate(files, start=1):
        table.add_row(str(idx), file_path)
    console.print(table)
    console.print(f"Total baixado: {len(files)} arquivo(s).")


def render_catalog_table(
    items: Sequence[RemoteFileMetadata],
    base_url: str,
    *,
    no_color: bool = False,
) -> None:
    """Renderiza tabela dos arquivos remotos descobertos no repositório WebDAV."""
    console = create_console(stderr=False, no_color=no_color)
    table = Table(title=f"CNPydge - Catálogo Remoto ({base_url})")
    table.add_column("Arquivo", style="cyan")
    table.add_column("Tabela", style="magenta")
    table.add_column("Tamanho (bytes)", justify="right")
    table.add_column("Modificado")

    for item in items:
        table.add_row(
            item.name,
            item.table_kind or "-",
            f"{item.size_bytes:,}",
            item.last_modified or "-",
        )
    console.print(table)
    console.print(f"Total listado: {len(items)} recurso(s).")


def render_inspect_summary(
    manifest_data: dict[str, Any],
    *,
    no_color: bool = False,
) -> None:
    """Renderiza os metadados agregados de um manifesto local catalog.json."""
    console = create_console(stderr=False, no_color=no_color)
    table = Table(title="CNPydge - Inspeção de Manifesto (catalog.json)")
    table.add_column("Tabela", style="cyan")
    table.add_column("Partições", justify="right")
    table.add_column("Linhas", justify="right")
    table.add_column("Tamanho Parquet (bytes)", justify="right")

    tables_map = manifest_data.get("tables", {})
    if isinstance(tables_map, dict):
        for name, summary in tables_map.items():
            if not isinstance(summary, dict):
                continue
            table.add_row(
                str(name),
                str(summary.get("partitions_count", 0)),
                f"{int(summary.get('total_rows', 0)):,}",
                f"{int(summary.get('total_parquet_bytes', 0)):,}",
            )

    console.print(table)
    console.print(
        f"Schema v{manifest_data.get('schema_version', '?')} | "
        f"Motor v{manifest_data.get('engine_version', '?')} | "
        f"Partições: {manifest_data.get('total_partitions', 0)} | "
        f"Linhas: {int(manifest_data.get('total_rows', 0)):,}"
    )
