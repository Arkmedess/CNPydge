"""Testes unitários do runner de benchmark efêmero de baixo uso de disco."""

import json
import subprocess
import sys
from pathlib import Path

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
