"""Rodada mensal: só publica uma base completa e nunca estraga a que está em uso."""

import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import duckdb
import pytest
from cnpydge.network import RemoteFileMetadata

SCRIPT = Path(__file__).resolve().parent.parent / "scripts" / "run_monthly.py"


def _load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location("run_monthly", SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules["run_monthly"] = module
    spec.loader.exec_module(module)
    return module


monthly = _load_script()


def _files(size: int = 10, missing: str = "") -> list[RemoteFileMetadata]:
    return [
        RemoteFileMetadata(
            name=name, url=f"https://x/{name}", size_bytes=size, last_modified="d"
        )
        for name in sorted(monthly.EXPECTED_FILES)
        if name != missing
    ]


def _build_ok(build_dir: Path, period: str) -> None:
    build_dir.mkdir(parents=True, exist_ok=True)
    (build_dir / ".tmp_work").mkdir(exist_ok=True)
    (build_dir / ".tmp_work" / "resto.zip").write_text("z", encoding="utf-8")
    with duckdb.connect(str(build_dir / "cnpj.duckdb")) as conn:
        for table in monthly.EXPECTED_TABLES:
            conn.execute(f"CREATE OR REPLACE TABLE {table} (x INTEGER)")


def _run(data: Path, period: str, *flags: str, files=None, build=_build_ok) -> int:
    return monthly.main(
        ["--data-dir", str(data), "--min-free-gb", "0", *flags],
        list_latest=lambda: (period, _files() if files is None else files),
        build=build,
    )


def test_primeira_rodada_publica_o_mes_e_limpa_temporarios(tmp_path: Path) -> None:
    assert _run(tmp_path, "2026-12", "--now") == 0
    current = tmp_path / "atual"
    assert current.is_symlink() and os.readlink(current) == "2026-12"
    assert (current / "cnpj.duckdb").is_file()
    assert not (tmp_path / "2026-12" / ".tmp_work").exists()
    assert (tmp_path / "2026-12").stat().st_mode & 0o077 == 0
    assert (current / "cnpj.duckdb").stat().st_mode & 0o077 == 0


def test_sem_now_espera_duas_checagens_iguais(tmp_path: Path) -> None:
    assert _run(tmp_path, "2026-12") == 0
    assert not (tmp_path / "atual").exists()
    assert _run(tmp_path, "2026-12", files=_files(size=11)) == 0
    assert not (tmp_path / "atual").exists()
    assert _run(tmp_path, "2026-12", files=_files(size=11)) == 0
    assert (tmp_path / "atual").is_symlink()


@pytest.mark.parametrize("flags", [("--now",), ("--check-only",)])
def test_mes_incompleto_nao_processa(tmp_path: Path, flags: tuple[str, ...]) -> None:
    files = _files(missing="Estabelecimentos9.zip")
    assert _run(tmp_path, "2026-12", *flags, files=files) == 0
    assert not (tmp_path / "2026-12").exists()


def test_check_only_nao_processa(tmp_path: Path) -> None:
    assert _run(tmp_path, "2026-12", "--now", "--check-only") == 0
    assert not (tmp_path / "2026-12").exists()


def test_base_ja_publicada_nao_e_refeita_e_republicacao_vai_para_outra_pasta(
    tmp_path: Path,
) -> None:
    assert _run(tmp_path, "2026-12", "--now") == 0

    def _fail(*_: object) -> None:
        raise AssertionError("não deveria processar")

    assert _run(tmp_path, "2026-12", "--now", build=_fail) == 0
    assert _run(tmp_path, "2026-12", "--now", files=_files(size=99)) == 0
    assert os.readlink(tmp_path / "atual") == "2026-12-r2"


def test_falha_mantem_a_base_em_uso(tmp_path: Path) -> None:
    assert _run(tmp_path, "2026-11", "--now") == 0

    def _boom(build_dir: Path, period: str) -> None:
        build_dir.mkdir()
        raise RuntimeError("rede caiu")

    assert _run(tmp_path, "2026-12", "--now", build=_boom) == 1
    assert os.readlink(tmp_path / "atual") == "2026-11"


def test_base_sem_todas_as_tabelas_nao_e_publicada(tmp_path: Path) -> None:
    def _partial(build_dir: Path, period: str) -> None:
        build_dir.mkdir()
        duckdb.connect(str(build_dir / "cnpj.duckdb")).close()

    assert _run(tmp_path, "2026-12", "--now", build=_partial) == 1
    assert not (tmp_path / "atual").exists()


def test_mantem_so_o_mes_atual_e_o_anterior_sem_seguir_links(tmp_path: Path) -> None:
    data = tmp_path / "dados"
    outside = tmp_path / "fora"
    outside.mkdir()
    (outside / "importante.txt").write_text("x", encoding="utf-8")
    data.mkdir()
    (data / "2020-01").symlink_to(outside)
    (data / "anotacoes").mkdir()
    for period in ("2026-10", "2026-11", "2026-12"):
        assert _run(data, period, "--now") == 0
    assert sorted(
        p.name for p in data.iterdir() if p.is_dir() and not p.is_symlink()
    ) == [
        "2026-11",
        "2026-12",
        "anotacoes",
    ]
    assert (outside / "importante.txt").is_file()


def test_pouco_espaco_em_disco_falha_antes_de_processar(tmp_path: Path) -> None:
    assert _run(tmp_path, "2026-12", "--now", "--min-free-gb", "100000000") == 1
    assert not (tmp_path / "2026-12").exists()


def test_segunda_execucao_simultanea_e_recusada(tmp_path: Path) -> None:
    with monthly.exclusive_lock(tmp_path):
        assert _run(tmp_path, "2026-12", "--now") == 1
