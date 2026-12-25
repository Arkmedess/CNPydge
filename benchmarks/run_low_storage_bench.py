"""Runner de benchmark efêmero e de baixo consumo de disco para o motor CNPydge."""

from __future__ import annotations

import argparse
import json
import statistics
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import cnpydge

try:
    import resource
except ImportError:  # Windows não tem o módulo
    resource = None

BYTES_PER_MB = 1024 * 1024
SLA_MIN_ROWS_PER_SECOND = 150_000.0
# Os tetos da issue #15 são em GB (10^9 bytes); as métricas são em MiB.
SLA_MAX_RSS_MB = 1_500_000_000 / BYTES_PER_MB
SLA_MAX_TEMP_DISK_MB = 3_000_000_000 / BYTES_PER_MB


def _empresa_row(idx: int) -> str:
    return (
        f'"{idx:08}";"COMÉRCIO SÃO PAULO E PARTICIPAÇÕES {idx}";'
        '"2062";"49";"15000,50";"03";""\n'
    )


def _socio_row(idx: int) -> str:
    return (
        f'"{idx:08}";"2";"JOÃO DA CONCEIÇÃO {idx}";"***123456**";'
        '"49";"20200115";"";"***000000**";"JOSÉ SILVA";"05";"5"\n'
    )


def _estabelecimento_row(idx: int) -> str:
    return (
        f'"{idx:08}";"0001";"95";"1";"CAFÉ SÃO JOSÉ {idx}";"02";"20210510";"00";'
        '"";"";"20210510";"6201501";"";"PRAÇA";"DA SÉ";"10";"SALA 2";"CENTRO";'
        '"01001000";"SP";"7107";"11";"33334444";"";"";"";"";"contato@exemplo.com.br";"";""\n'
    )


def _simples_row(idx: int) -> str:
    return f'"{idx:08}";"S";"20200101";"";"N";"";""\n'


def _municipio_row(idx: int) -> str:
    code = (idx % 9999) + 1
    return f'"{code}";"SÃO JOSÉ DOS CAMPOS {idx}"\n'


def _cnae_row(idx: int) -> str:
    code = 1000000 + (idx % 8_999_999)
    return f'"{code}";"DESENVOLVIMENTO E MANUTENÇÃO DE PROGRAMAS {idx}"\n'


ROW_GENERATORS: dict[str, Callable[[int], str]] = {
    "empresas": _empresa_row,
    "socios": _socio_row,
    "estabelecimentos": _estabelecimento_row,
    "simples": _simples_row,
    "municipios": _municipio_row,
    "cnaes": _cnae_row,
}


def read_peak_rss_mb() -> float | None:
    """Lê o pico de memória residente do processo em MiB; `None` se indisponível."""
    status_path = Path("/proc/self/status")
    if status_path.is_file():
        for line in status_path.read_text(
            encoding="utf-8", errors="ignore"
        ).splitlines():
            if line.startswith("VmHWM:"):
                parts = line.split()
                if len(parts) >= 2 and parts[1].isdigit():
                    return int(parts[1]) / 1024.0
    if resource is None:
        return None
    max_rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    # macOS informa bytes; Linux e BSD informam KiB.
    units_per_mb = BYTES_PER_MB if sys.platform == "darwin" else 1024
    return max_rss / units_per_mb


def _write_synthetic_latin1_csv(path: Path, table: str, rows: int) -> int:
    """Gera um CSV sintético em ISO-8859-1 gravado em blocos para evitar pico de RAM."""
    generator = ROW_GENERATORS[table]
    chunk_lines: list[str] = []
    batch_size = 4096

    with path.open("wb") as handle:
        for idx in range(rows):
            chunk_lines.append(generator(idx))
            if len(chunk_lines) >= batch_size:
                handle.write("".join(chunk_lines).encode("latin-1"))
                chunk_lines.clear()
        if chunk_lines:
            handle.write("".join(chunk_lines).encode("latin-1"))
            chunk_lines.clear()

    return path.stat().st_size


def _benchmark_table(
    work_dir: Path,
    table: str,
    rows: int,
    warmup: int,
    runs: int,
) -> dict[str, Any]:
    """Executa aquecimento e medições para uma tabela e remove os artefatos ao final."""
    csv_path = work_dir / f"{table}.csv"
    parquet_path = work_dir / f"{table}.parquet"
    durations_s: list[float] = []
    parquet_bytes = 0

    try:
        csv_bytes = _write_synthetic_latin1_csv(csv_path, table, rows)
        peak_temp_bytes = csv_bytes
        for _ in range(warmup):
            converted = cnpydge.to_parquet(csv_path, parquet_path, kind=table)
            if converted != rows:
                raise RuntimeError(
                    f"Contagem divergente no warmup de '{table}': {converted} != {rows}"
                )
            if parquet_path.exists():
                peak_temp_bytes = max(
                    peak_temp_bytes, csv_bytes + parquet_path.stat().st_size
                )
                parquet_path.unlink()

        for _ in range(runs):
            start = time.perf_counter()
            converted = cnpydge.to_parquet(csv_path, parquet_path, kind=table)
            elapsed = time.perf_counter() - start
            if converted != rows:
                raise RuntimeError(
                    f"Contagem divergente em '{table}': {converted} != {rows}"
                )
            durations_s.append(max(elapsed, 1e-9))
            parquet_bytes = parquet_path.stat().st_size
            peak_temp_bytes = max(peak_temp_bytes, csv_bytes + parquet_bytes)
            parquet_path.unlink()
    finally:
        parquet_path.unlink(missing_ok=True)
        csv_path.unlink(missing_ok=True)

    median_s = statistics.median(durations_s)
    mean_s = statistics.fmean(durations_s)
    rows_per_second = rows / median_s
    mb_per_second = (csv_bytes / BYTES_PER_MB) / median_s
    compression_ratio = csv_bytes / max(parquet_bytes, 1)

    return {
        "table": table,
        "rows": rows,
        "runs": runs,
        "csv_bytes": csv_bytes,
        "parquet_bytes": parquet_bytes,
        "compression_ratio": round(compression_ratio, 2),
        "median_seconds": round(median_s, 4),
        "mean_seconds": round(mean_s, 4),
        "rows_per_second": round(rows_per_second, 2),
        "mb_per_second": round(mb_per_second, 2),
        "peak_temp_disk_mb": round(peak_temp_bytes / BYTES_PER_MB, 2),
    }


def run_benchmark_suite(
    tables: list[str],
    rows: int,
    warmup: int,
    runs: int,
    work_root: Path | None = None,
) -> dict[str, Any]:
    """Executa a suíte de benchmarks efêmeros mantendo apenas 1 tabela por vez em disco."""
    results: list[dict[str, Any]] = []
    peak_temp_disk_mb = 0.0

    with tempfile.TemporaryDirectory(prefix="cnpydge_bench_", dir=work_root) as tmp_dir:
        work_dir = Path(tmp_dir)
        for table in tables:
            entry = _benchmark_table(
                work_dir=work_dir,
                table=table,
                rows=rows,
                warmup=warmup,
                runs=runs,
            )
            results.append(entry)
            peak_temp_disk_mb = max(
                peak_temp_disk_mb, float(entry["peak_temp_disk_mb"])
            )

        residual_temp_bytes = sum(
            item.stat().st_size for item in work_dir.rglob("*") if item.is_file()
        )

    peak_rss_mb = read_peak_rss_mb()
    min_rows_per_second = min(float(item["rows_per_second"]) for item in results)

    return {
        "engine_version": cnpydge.version(),
        "rows_per_table": rows,
        "warmup": warmup,
        "runs": runs,
        "peak_rss_mb": None if peak_rss_mb is None else round(peak_rss_mb, 2),
        "peak_temp_disk_mb": round(peak_temp_disk_mb, 2),
        "residual_temp_bytes": residual_temp_bytes,
        "results": results,
        "sla_targets": {
            "throughput_gt_150k_rows_s": min_rows_per_second > SLA_MIN_ROWS_PER_SECOND,
            "rss_le_1_5_gb": (
                None if peak_rss_mb is None else peak_rss_mb <= SLA_MAX_RSS_MB
            ),
            "disk_le_3_gb": peak_temp_disk_mb <= SLA_MAX_TEMP_DISK_MB,
        },
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Executa benchmark efêmero e de baixo uso de disco no motor CNPydge."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=100_000,
        help="Quantidade de registros sintéticos por tabela (padrão: 100000).",
    )
    parser.add_argument(
        "--tables",
        type=str,
        default="empresas,socios,estabelecimentos,simples,municipios,cnaes",
        help="Lista de tabelas separadas por vírgula.",
    )
    parser.add_argument(
        "--warmup",
        type=int,
        default=1,
        help="Número de execuções de aquecimento por tabela (padrão: 1).",
    )
    parser.add_argument(
        "--runs",
        type=int,
        default=3,
        help="Número de execuções medidas por tabela (padrão: 3).",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emite resultado estruturado em JSON para stdout.",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Diretório existente para os temporários (o /tmp costuma ficar em RAM).",
    )
    return parser.parse_args(argv)


def _format_human_report(summary: dict[str, Any]) -> str:
    lines = [
        (
            f"CNPydge v{summary['engine_version']} | "
            f"rows={summary['rows_per_table']} | "
            f"peak_rss={summary['peak_rss_mb']} MiB | "
            f"peak_temp_disk={summary['peak_temp_disk_mb']} MiB | "
            f"residual_bytes={summary['residual_temp_bytes']}"
        ),
        f"{'Tabela':<18} {'Mediana (s)':>11} {'Reg/s':>12} {'MiB/s':>9} {'Compressão':>11} {'Pico Disco (MiB)':>17}",
    ]
    for item in summary["results"]:
        lines.append(
            f"{item['table']:<18} {item['median_seconds']:>11.4f} "
            f"{item['rows_per_second']:>12.2f} {item['mb_per_second']:>9.2f} "
            f"{item['compression_ratio']:>10.2f}x {item['peak_temp_disk_mb']:>17.2f}"
        )
    labels = {True: "ok", False: "FALHOU", None: "não medido"}
    checks = " | ".join(
        f"{name}={labels[passed]}" for name, passed in summary["sla_targets"].items()
    )
    lines.append(f"SLA: {checks}")
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada do runner de benchmark efêmero."""
    args = _parse_args(argv)
    if args.rows <= 0 or args.runs <= 0 or args.warmup < 0:
        print(
            "Erro: '--rows' e '--runs' devem ser > 0 e '--warmup' >= 0.",
            file=sys.stderr,
        )
        return 2

    tables = [item.strip().lower() for item in args.tables.split(",") if item.strip()]
    unknown = [table for table in tables if table not in ROW_GENERATORS]
    if not tables or unknown:
        print(
            f"Erro: tabela(s) inválida(s): {', '.join(unknown) or '(vazia)'}. "
            f"Opções válidas: {', '.join(sorted(ROW_GENERATORS))}.",
            file=sys.stderr,
        )
        return 2

    if args.work_dir is not None and not args.work_dir.is_dir():
        print(f"Erro: '--work-dir' não existe: {args.work_dir}", file=sys.stderr)
        return 2

    summary = run_benchmark_suite(
        tables=tables,
        rows=args.rows,
        warmup=args.warmup,
        runs=args.runs,
        work_root=args.work_dir,
    )
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print(_format_human_report(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
