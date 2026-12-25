"""Limpeza segura de caches de desenvolvimento e temporários de benchmark do CNPydge."""

from __future__ import annotations

import argparse
import json
import os
import sys
import tempfile
from collections.abc import Sequence
from enum import StrEnum
from pathlib import Path
from typing import Any, Final, NamedTuple

PROTECTED_NAMES: Final[frozenset[str]] = frozenset({".venv", "venv", ".git", ".serena"})
CACHE_DIR_NAMES: Final[frozenset[str]] = frozenset(
    {".pytest_cache", ".ruff_cache", ".mypy_cache", "__pycache__"}
)
BENCH_TEMP_PREFIX: Final[str] = "cnpydge_"


class ExecutionMode(StrEnum):
    """Modo de execução do relatório de limpeza."""

    DRY_RUN = "dry_run"
    APPLIED = "applied"


class CleanupScope(NamedTuple):
    """Escopo validado de busca de artefatos descartáveis."""

    root_dir: Path
    temp_dir: Path
    target_policy: str = "benchmarks_only"


class ArtifactEntry(NamedTuple):
    """Item descartável identificado com tamanho calculado sem seguir links simbólicos."""

    path: Path
    category: str
    size_bytes: int


def _is_coverage_filename(name: str) -> bool:
    return name == ".coverage" or name.startswith(".coverage.")


def _stays_within_boundary(path: Path, boundary: Path) -> bool:
    """Confirma que o item reside dentro de `boundary` e não aponta para fora via symlink."""
    resolved_boundary = boundary.resolve()
    try:
        if path.resolve() == resolved_boundary and not path.is_symlink():
            return True
        parent_ok = path.parent.resolve().is_relative_to(resolved_boundary)
    except OSError:
        return False
    if not parent_ok:
        return False
    if not path.is_symlink():
        return True
    try:
        resolved_target = path.resolve()
    except OSError:
        return False
    return resolved_target.is_relative_to(resolved_boundary)


def _measure_bytes_no_follow(path: Path) -> int:
    """Calcula o tamanho total em bytes usando `lstat` e sem atravessar links simbólicos."""
    try:
        if path.is_symlink() or not path.is_dir():
            return path.lstat().st_size
    except OSError:
        return 0

    total = 0
    try:
        with os.scandir(path) as entries:
            for entry in entries:
                if entry.is_dir(follow_symlinks=False):
                    total += _measure_bytes_no_follow(Path(entry.path))
                else:
                    total += entry.stat(follow_symlinks=False).st_size
    except OSError:
        return total
    return total


def _delete_no_follow(path: Path) -> None:
    """Remove arquivo, symlink ou árvore de diretórios sem jamais seguir symlinks."""
    if path.is_symlink() or not path.is_dir():
        path.unlink(missing_ok=True)
        return

    with os.scandir(path) as entries:
        for entry in entries:
            entry_path = Path(entry.path)
            if entry.is_dir(follow_symlinks=False):
                _delete_no_follow(entry_path)
            else:
                os.unlink(entry.path)
    os.rmdir(path)


def _build_entry(path: Path, boundary: Path, category: str) -> ArtifactEntry | None:
    if not _stays_within_boundary(path, boundary):
        return None
    return ArtifactEntry(
        path=path,
        category=category,
        size_bytes=_measure_bytes_no_follow(path),
    )


def _collect_repo_caches(root_dir: Path) -> list[ArtifactEntry]:
    """Percorre o repositório sem entrar em pastas protegidas, `target/` ou symlinks."""
    found: list[ArtifactEntry] = []
    for dirpath, dirnames, filenames in os.walk(
        root_dir, topdown=True, followlinks=False
    ):
        current = Path(dirpath)
        kept_dirs: list[str] = []
        for dirname in sorted(dirnames):
            candidate = current / dirname
            if dirname in PROTECTED_NAMES:
                continue
            if current == root_dir and dirname == "target":
                continue
            if dirname in CACHE_DIR_NAMES:
                entry = _build_entry(candidate, root_dir, "cache")
                if entry is not None:
                    found.append(entry)
                continue
            if candidate.is_symlink():
                continue
            kept_dirs.append(dirname)
        dirnames[:] = kept_dirs

        for filename in sorted(filenames):
            if filename in PROTECTED_NAMES or not _is_coverage_filename(filename):
                continue
            entry = _build_entry(current / filename, root_dir, "coverage")
            if entry is not None:
                found.append(entry)
    return found


def _collect_prefixed_children(
    container: Path,
    boundary: Path,
    category: str,
) -> list[ArtifactEntry]:
    """Coleta filhos diretos com prefixo `cnpydge_` dentro de um diretório contêiner seguro."""
    if not container.exists() or container.is_symlink() or not container.is_dir():
        return []
    if not _stays_within_boundary(container, boundary):
        return []

    found: list[ArtifactEntry] = []
    for child in sorted(container.iterdir()):
        if not child.name.startswith(BENCH_TEMP_PREFIX):
            continue
        entry = _build_entry(child, boundary, category)
        if entry is not None:
            found.append(entry)
    return found


def _collect_target_artifacts(scope: CleanupScope) -> list[ArtifactEntry]:
    """Coleta temporários `cnpydge_` em `target/` ou o `target/` inteiro se autorizado."""
    target_dir = scope.root_dir / "target"
    if not target_dir.exists() or target_dir.is_symlink() or not target_dir.is_dir():
        return []

    if scope.target_policy == "full_cargo_target":
        entry = _build_entry(target_dir, scope.root_dir, "cargo_target")
        return [entry] if entry is not None else []

    entries = _collect_prefixed_children(target_dir, scope.root_dir, "benchmark_temp")
    entries.extend(
        _collect_prefixed_children(target_dir / "tmp", scope.root_dir, "benchmark_temp")
    )
    return entries


def discover_artifacts(scope: CleanupScope) -> list[ArtifactEntry]:
    """Descobre caches, arquivos `.coverage*` e temporários de benchmark elegíveis para limpeza."""
    entries = _collect_repo_caches(scope.root_dir)
    entries.extend(_collect_target_artifacts(scope))
    if scope.temp_dir.exists() and scope.temp_dir != scope.root_dir:
        entries.extend(
            _collect_prefixed_children(scope.temp_dir, scope.temp_dir, "system_temp")
        )
    return entries


def delete_artifacts(entries: Sequence[ArtifactEntry]) -> None:
    """Remove os itens previamente validados sem seguir links simbólicos."""
    for item in entries:
        if item.path.exists() or item.path.is_symlink():
            _delete_no_follow(item.path)


def _format_bytes(num_bytes: int) -> str:
    value = float(num_bytes)
    for unit in ("B", "KiB", "MiB", "GiB"):
        if value < 1024.0 or unit == "GiB":
            return f"{value:.2f} {unit}" if unit != "B" else f"{int(value)} B"
        value /= 1024.0
    return f"{num_bytes} B"


def _build_report_payload(
    entries: Sequence[ArtifactEntry],
    mode: ExecutionMode,
) -> dict[str, Any]:
    total_bytes = sum(item.size_bytes for item in entries)
    return {
        "applied": mode == ExecutionMode.APPLIED,
        "count": len(entries),
        "total_bytes": total_bytes,
        "total_human": _format_bytes(total_bytes),
        "items": [
            {
                "path": str(item.path),
                "category": item.category,
                "size_bytes": item.size_bytes,
                "size_human": _format_bytes(item.size_bytes),
            }
            for item in entries
        ],
    }


def _format_human_report(payload: dict[str, Any]) -> str:
    mode_label = "REMOVIDOS" if payload["applied"] else "SIMULAÇÃO (nada foi apagado)"
    lines = [
        f"[{mode_label}] {payload['count']} item(ns) | total={payload['total_human']} ({payload['total_bytes']} bytes)"
    ]
    for item in payload["items"]:
        lines.append(
            f"  - [{item['category']:<14}] {item['size_human']:>10}  {item['path']}"
        )
    if not payload["applied"] and payload["count"] > 0:
        lines.append("Passe --apply para executar a remoção.")
    return "\n".join(lines)


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    default_root = Path(__file__).resolve().parent.parent
    parser = argparse.ArgumentParser(
        description=(
            "Lista (padrão) ou remove (--apply) caches de teste/lint e temporários de benchmark "
            "com prefixo cnpydge_, preservando .venv, .git, .serena e dados do usuário."
        )
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=default_root,
        help="Raiz do repositório a inspecionar (padrão: raiz do projeto).",
    )
    parser.add_argument(
        "--temp-dir",
        type=Path,
        default=Path(tempfile.gettempdir()),
        help="Diretório temporário do sistema para buscar prefixos cnpydge_.",
    )
    parser.add_argument(
        "--cargo-target",
        action="store_true",
        help="Inclui o diretório completo target/ de compilação do Cargo.",
    )
    parser.add_argument(
        "--apply",
        action="store_true",
        help="Efetiva a exclusão dos artefatos listados (padrão: apenas lista).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emite o relatório estruturado em JSON no stdout.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada CLI do utilitário de limpeza de artefatos."""
    args = _parse_args(argv)
    if not args.root.is_dir():
        print(
            f"Erro: '--root' não existe ou não é diretório: {args.root}",
            file=sys.stderr,
        )
        return 2

    scope = CleanupScope(
        root_dir=args.root,
        temp_dir=args.temp_dir,
        target_policy=("full_cargo_target" if args.cargo_target else "benchmarks_only"),
    )
    mode = ExecutionMode.APPLIED if args.apply else ExecutionMode.DRY_RUN
    try:
        entries = discover_artifacts(scope)
        if mode == ExecutionMode.APPLIED:
            delete_artifacts(entries)
    except KeyboardInterrupt:
        print("Operação interrompida pelo usuário.", file=sys.stderr)
        return 130

    payload = _build_report_payload(entries, mode=mode)
    if args.json:
        print(json.dumps(payload, ensure_ascii=False, indent=2))
    else:
        print(_format_human_report(payload))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
