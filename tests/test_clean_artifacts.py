"""Testes do script de limpeza segura de caches e artefatos temporários de benchmark."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

CLEAN_SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "clean_artifacts.py"


def _populate_synthetic_workspace(root: Path, temp_dir: Path) -> dict[str, Path]:
    """Cria estrutura realista contendo caches descartáveis, diretórios protegidos e dados do usuário."""
    # Protegidos: nunca podem ser alterados
    venv_pyc = root / ".venv" / "lib" / "__pycache__" / "mod.cpython-313.pyc"
    venv_cov = root / ".venv" / ".coverage"
    git_file = root / ".git"
    serena_cache = root / ".serena" / "__pycache__" / "idx.pyc"
    user_parquet = root / "saida_usuario" / "empresas0.parquet"
    root_parquet = root / "estabelecimentos0.parquet"
    user_duckdb = root / "saida_usuario" / "cnpj.duckdb"
    root_duckdb = root / "cnpj.duckdb"
    user_checkpoint = root / "saida_usuario" / "pipeline_checkpoint.json"
    user_catalog = root / "saida_usuario" / "catalog.json"
    cargo_release = root / "target" / "release" / "lib_core.so"
    cargo_tag = root / "target" / "CACHEDIR.TAG"
    unrelated_tmp = temp_dir / "outro_processo_123" / "dados.txt"

    protected = {
        "venv_pyc": venv_pyc,
        "venv_cov": venv_cov,
        "git_file": git_file,
        "serena_cache": serena_cache,
        "user_parquet": user_parquet,
        "root_parquet": root_parquet,
        "user_duckdb": user_duckdb,
        "root_duckdb": root_duckdb,
        "user_checkpoint": user_checkpoint,
        "user_catalog": user_catalog,
        "cargo_release": cargo_release,
        "cargo_tag": cargo_tag,
        "unrelated_tmp": unrelated_tmp,
    }
    for path in protected.values():
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"dado-protegido-do-usuario")

    # Descartáveis: caches de ferramentas + temporários cnpydge_
    pytest_cache = root / ".pytest_cache" / "v" / "cache" / "nodeids"
    ruff_cache = root / ".ruff_cache" / "0.9.0" / "blob"
    mypy_cache = root / ".mypy_cache" / "3.13" / "meta.json"
    pkg_pycache = root / "orchestrator" / "cnpydge" / "__pycache__" / "api.pyc"
    coverage_main = root / ".coverage"
    coverage_shard = root / ".coverage.worker1"
    target_bench = root / "target" / "cnpydge_query_bench_01" / "bench.duckdb"
    target_tmp_bench = root / "target" / "tmp" / "cnpydge_bench_02" / "part.parquet"
    sys_tmp_bench = temp_dir / "cnpydge_bench_03" / "estabelecimentos.csv"

    removable = [
        pytest_cache,
        ruff_cache,
        mypy_cache,
        pkg_pycache,
        coverage_main,
        coverage_shard,
        target_bench,
        target_tmp_bench,
        sys_tmp_bench,
    ]
    for path in removable:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(b"x" * 128)

    return protected


def test_clean_artifacts_dry_run_lists_sizes_without_deleting(tmp_path: Path) -> None:
    """Por padrão apenas lista o que apagaria com os tamanhos, sem remover nenhum arquivo."""
    workspace = tmp_path / "repo"
    fake_tmp = tmp_path / "sys_tmp"
    protected = _populate_synthetic_workspace(workspace, fake_tmp)

    completed = subprocess.run(
        [
            sys.executable,
            str(CLEAN_SCRIPT),
            "--root",
            str(workspace),
            "--temp-dir",
            str(fake_tmp),
            "--json",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)
    assert payload["applied"] is False
    assert payload["total_bytes"] >= 9 * 128
    assert len(payload["items"]) == 9

    # Nada foi apagado no dry-run
    assert (workspace / ".pytest_cache").is_dir()
    assert (workspace / ".coverage").is_file()
    assert (fake_tmp / "cnpydge_bench_03").is_dir()
    for path in protected.values():
        assert path.is_file()


def test_clean_artifacts_apply_removes_caches_and_preserves_user_and_cargo_files(
    tmp_path: Path,
) -> None:
    """Com --apply remove apenas caches e prefixos cnpydge_, preservando dados do usuário e Cargo."""
    workspace = tmp_path / "repo"
    fake_tmp = tmp_path / "sys_tmp"
    protected = _populate_synthetic_workspace(workspace, fake_tmp)

    completed = subprocess.run(
        [
            sys.executable,
            str(CLEAN_SCRIPT),
            "--root",
            str(workspace),
            "--temp-dir",
            str(fake_tmp),
            "--apply",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )

    assert completed.returncode == 0, completed.stderr
    assert not (workspace / ".pytest_cache").exists()
    assert not (workspace / ".ruff_cache").exists()
    assert not (workspace / ".mypy_cache").exists()
    assert not (workspace / "orchestrator" / "cnpydge" / "__pycache__").exists()
    assert not (workspace / ".coverage").exists()
    assert not (workspace / ".coverage.worker1").exists()
    assert not (workspace / "target" / "cnpydge_query_bench_01").exists()
    assert not (workspace / "target" / "tmp" / "cnpydge_bench_02").exists()
    assert not (fake_tmp / "cnpydge_bench_03").exists()

    # Todos os arquivos protegidos, dados do usuário e build do Cargo sobrevivem intactos
    for name, path in protected.items():
        assert path.is_file(), (
            f"Arquivo protegido removido indevidamente: {name} ({path})"
        )


def test_clean_artifacts_removes_cargo_target_only_with_explicit_flag(
    tmp_path: Path,
) -> None:
    """O diretório target/ de compilação do Cargo só é removido com --cargo-target explícito."""
    workspace = tmp_path / "repo"
    fake_tmp = tmp_path / "sys_tmp"
    protected = _populate_synthetic_workspace(workspace, fake_tmp)

    completed = subprocess.run(
        [
            sys.executable,
            str(CLEAN_SCRIPT),
            "--root",
            str(workspace),
            "--temp-dir",
            str(fake_tmp),
            "--cargo-target",
            "--apply",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )

    assert completed.returncode == 0, completed.stderr
    assert not (workspace / "target").exists()

    for name, path in protected.items():
        if name in {"cargo_release", "cargo_tag"}:
            continue
        assert path.is_file(), f"Dado do usuário afetado com --cargo-target: {name}"


def test_clean_artifacts_never_follows_symlinks_outside_boundaries(
    tmp_path: Path,
) -> None:
    """Nunca segue links simbólicos para fora do repositório ou do diretório temporário."""
    outside = tmp_path / "cofre_externo"
    outside_db = outside / "cnpj.duckdb"
    outside_cache = outside / "__pycache__" / "importante.pyc"
    outside_cov = outside / ".coverage"
    for item in (outside_db, outside_cache, outside_cov):
        item.parent.mkdir(parents=True, exist_ok=True)
        item.write_bytes(b"intocavel")

    workspace = tmp_path / "repo"
    fake_tmp = tmp_path / "sys_tmp"
    workspace.mkdir(parents=True)
    fake_tmp.mkdir(parents=True)

    # 1. Symlink de pasta comum apontando para fora (não pode ser percorrido na busca)
    (workspace / "atalho_dados").symlink_to(outside, target_is_directory=True)
    # 2. Symlink com nome de cache apontando para fora
    (workspace / ".pytest_cache").symlink_to(outside, target_is_directory=True)
    # 3. Symlink com prefixo cnpydge_ no temp apontando para fora
    (fake_tmp / "cnpydge_armadilha").symlink_to(outside, target_is_directory=True)
    # 4. Symlink dentro de um __pycache__ real apontando para fora
    real_pycache = workspace / "pkg" / "__pycache__"
    real_pycache.mkdir(parents=True)
    (real_pycache / "mod.pyc").write_bytes(b"cache")
    (real_pycache / "escape_link").symlink_to(outside, target_is_directory=True)

    completed = subprocess.run(
        [
            sys.executable,
            str(CLEAN_SCRIPT),
            "--root",
            str(workspace),
            "--temp-dir",
            str(fake_tmp),
            "--apply",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )

    assert completed.returncode == 0, completed.stderr
    assert not real_pycache.exists()
    assert outside_db.is_file()
    assert outside_cache.is_file()
    assert outside_cov.is_file()
