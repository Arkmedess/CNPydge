"""Testes do benchmark versionado do DuckDbSink e consultas."""

from __future__ import annotations

import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType

import duckdb
import pytest

BENCH_SCRIPT = (
    Path(__file__).resolve().parent.parent / "benchmarks" / "run_duckdb_query_bench.py"
)


def _load_query_bench_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("duckdb_query_bench", BENCH_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_duckdb_query_bench_cli_json_and_cleanup(tmp_path: Path) -> None:
    """Executa o benchmark via CLI em JSON, mede carga/RSS/banco/4 queries e limpa o disco."""
    completed = subprocess.run(
        [
            sys.executable,
            str(BENCH_SCRIPT),
            "--rows",
            "400",
            "--partitions",
            "2",
            "--runs",
            "1",
            "--memory-limit",
            "256MB",
            "--work-dir",
            str(tmp_path),
            "--json",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)

    assert payload["rows"] == 400
    assert payload["partitions"] == 2
    assert payload["runs"] == 1
    assert payload["memory_limit"] == "256MB"
    assert payload["residual_temp_bytes"] == 0

    median = payload["median"]
    assert median["load_seconds"] > 0
    assert median["peak_rss_mb"] > 0
    assert median["db_size_bytes"] > 0
    assert median["db_size_mb"] > 0

    queries = median["queries_ms"]
    expected_queries = {
        "cnpj_basico",
        "contagem_uf_cnae_situacao",
        "lista_municipio",
        "painel_cnae_uf",
    }
    assert set(queries.keys()) == expected_queries
    for key in expected_queries:
        assert queries[key] >= 0.0

    assert len(payload["measurements"]) == 1
    assert list(tmp_path.iterdir()) == []


def test_duckdb_query_bench_shuffled_cnpjs_and_uses_duckdb_sink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Garante que os CNPJs sintéticos saem embaralhados e a carga delega ao DuckDbSink."""
    bench = _load_query_bench_module()

    part_files = bench.generate_synthetic_partitions(
        work_dir=tmp_path,
        rows=120,
        partitions=2,
    )
    assert len(part_files) == 2

    with duckdb.connect() as conn:
        first_cnpjs = [
            row[0]
            for row in conn.execute(
                f"SELECT cnpj_basico FROM read_parquet('{part_files[0][0].as_posix()}') LIMIT 10"
            ).fetchall()
        ]
    assert len(first_cnpjs) == 10
    assert first_cnpjs != sorted(first_cnpjs)

    calls: list[str] = []
    real_sink_cls = bench.DuckDbSink

    class SpySink(real_sink_cls):  # type: ignore[valid-type,misc]
        def initialize(self, destination: str | Path, **kwargs: object) -> None:
            calls.append("initialize")
            super().initialize(destination, **kwargs)

        def consume_partition(
            self, table_name: str, parquet_path: Path, row_count: int
        ) -> None:
            calls.append(f"consume:{table_name}:{row_count}")
            super().consume_partition(table_name, parquet_path, row_count)

        def finalize(self, catalog_manifest: object) -> None:
            calls.append("finalize")
            super().finalize(catalog_manifest)

    monkeypatch.setattr(bench, "DuckDbSink", SpySink)
    metrics = bench.measure_single_run(
        work_dir=tmp_path,
        partitions=part_files,
        total_rows=120,
        memory_limit="256MB",
    )

    assert calls == [
        "initialize",
        "consume:estabelecimentos:60",
        "consume:estabelecimentos:60",
        "finalize",
    ]
    assert metrics["db_size_bytes"] > 0
    assert not any(tmp_path.glob("*.duckdb"))


def test_duckdb_query_bench_cleans_up_on_error_and_ctrl_c(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Apaga todos os arquivos criados mesmo quando ocorre falha ou KeyboardInterrupt (Ctrl+C)."""
    bench = _load_query_bench_module()

    def _boom(*_args: object, **_kwargs: object) -> dict[str, object]:
        raise RuntimeError("falha simulada no worker")

    monkeypatch.setattr(bench, "_run_worker_subprocess", _boom)
    with pytest.raises(RuntimeError, match="falha simulada no worker"):
        bench.run_query_benchmark(
            rows=100,
            partitions=2,
            runs=1,
            memory_limit=None,
            work_root=tmp_path,
        )
    assert list(tmp_path.iterdir()) == []

    def _interrupt(*_args: object, **_kwargs: object) -> dict[str, object]:
        raise KeyboardInterrupt

    monkeypatch.setattr(bench, "_run_worker_subprocess", _interrupt)
    exit_code = bench.main(
        [
            "--rows",
            "100",
            "--partitions",
            "2",
            "--runs",
            "1",
            "--work-dir",
            str(tmp_path),
        ]
    )
    assert exit_code == 130
    assert list(tmp_path.iterdir()) == []


def test_duckdb_query_bench_rejects_invalid_cli_args(tmp_path: Path) -> None:
    """Retorna código 2 em argumentos inválidos sem deixar resíduos."""
    completed = subprocess.run(
        [
            sys.executable,
            str(BENCH_SCRIPT),
            "--rows",
            "2",
            "--partitions",
            "4",
            "--work-dir",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=15,
    )
    assert completed.returncode == 2
    assert "Erro:" in completed.stderr
    assert list(tmp_path.iterdir()) == []
