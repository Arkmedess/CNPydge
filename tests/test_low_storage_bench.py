"""Testes unitários do runner de benchmark efêmero de baixo uso de disco."""

import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

BENCH_SCRIPT = (
    Path(__file__).resolve().parent.parent / "benchmarks" / "run_low_storage_bench.py"
)


def test_low_storage_bench_json_output_and_zero_residual_disk() -> None:
    """Garante execução com saída JSON válida, métricas positivas e zero resíduos no disco."""
    completed = subprocess.run(
        [
            sys.executable,
            str(BENCH_SCRIPT),
            "--rows",
            "1000",
            "--tables",
            "empresas,estabelecimentos",
            "--warmup",
            "0",
            "--runs",
            "1",
            "--json",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    payload = json.loads(completed.stdout)

    results = payload["results"]
    assert isinstance(results, list)
    assert len(results) == 2

    for entry in results:
        assert entry["table"] in {"empresas", "estabelecimentos"}
        assert entry["rows"] == 1000
        assert entry["csv_bytes"] > 0
        assert entry["parquet_bytes"] > 0
        assert entry["rows_per_second"] > 0
        assert entry["mb_per_second"] > 0
        assert entry["peak_temp_disk_mb"] > 0

    assert payload["peak_rss_mb"] > 0
    assert payload["peak_temp_disk_mb"] > 0
    assert payload["residual_temp_bytes"] == 0
    assert isinstance(payload["sla_targets"], dict)


def test_low_storage_bench_rejects_unknown_table() -> None:
    """Garante falha explícita com código diferente de zero para tabela desconhecida."""
    completed = subprocess.run(
        [
            sys.executable,
            str(BENCH_SCRIPT),
            "--rows",
            "100",
            "--tables",
            "tabela_inexistente",
            "--warmup",
            "0",
            "--runs",
            "1",
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )

    assert completed.returncode != 0


def _load_bench_module() -> ModuleType:
    spec = importlib.util.spec_from_file_location("low_storage_bench", BENCH_SCRIPT)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_bench_imports_without_resource_module(monkeypatch) -> None:
    """Windows não tem o módulo `resource`: o runner precisa importar mesmo assim."""
    monkeypatch.setitem(sys.modules, "resource", None)

    bench = _load_bench_module()

    assert bench.resource is None


def test_peak_rss_on_macos_reads_ru_maxrss_as_bytes(monkeypatch) -> None:
    bench = _load_bench_module()
    usage = SimpleNamespace(ru_maxrss=200 * 1024 * 1024)
    fake_resource = SimpleNamespace(RUSAGE_SELF=0, getrusage=lambda _who: usage)
    monkeypatch.setattr(bench, "resource", fake_resource)
    monkeypatch.setattr(bench.sys, "platform", "darwin")
    monkeypatch.setattr(bench.Path, "is_file", lambda _self: False)

    assert bench.read_peak_rss_mb() == 200.0


def test_failed_csv_generation_leaves_no_partial_file(tmp_path, monkeypatch) -> None:
    bench = _load_bench_module()

    def _failing_row(idx: int) -> str:
        if idx == 5000:
            raise OSError("disco cheio")
        return '"1";"X"\n'

    monkeypatch.setitem(bench.ROW_GENERATORS, "cnaes", _failing_row)

    with pytest.raises(OSError, match="disco cheio"):
        bench._benchmark_table(tmp_path, "cnaes", rows=6000, warmup=0, runs=1)

    assert list(tmp_path.iterdir()) == []


def test_sla_limits_use_decimal_gigabytes() -> None:
    """A issue #15 define os tetos em GB (10^9 bytes), não em MiB."""
    bench = _load_bench_module()

    assert bench.SLA_MAX_RSS_MB * bench.BYTES_PER_MB == 1_500_000_000
    assert bench.SLA_MAX_TEMP_DISK_MB * bench.BYTES_PER_MB == 3_000_000_000


def test_human_report_shows_sla_and_uses_work_dir(tmp_path) -> None:
    completed = subprocess.run(
        [
            sys.executable,
            str(BENCH_SCRIPT),
            "--rows",
            "100",
            "--tables",
            "cnaes",
            "--warmup",
            "0",
            "--runs",
            "1",
            "--work-dir",
            str(tmp_path),
        ],
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )

    assert completed.returncode == 0, completed.stderr
    assert "SLA" in completed.stdout
    assert list(tmp_path.iterdir()) == []
