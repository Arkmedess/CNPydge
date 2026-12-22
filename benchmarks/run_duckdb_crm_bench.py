"""Benchmark efêmero do DuckDbSink e consultas analíticas/pontuais de CRM."""

from __future__ import annotations

import argparse
import inspect
import itertools
import json
import math
import random
import shutil
import signal
import statistics
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from types import FrameType
from typing import Any, NamedTuple

import cnpydge
from cnpydge.sinks.duckdb_sink import DuckDbSink, Mode

try:
    from benchmarks.run_low_storage_bench import BYTES_PER_MB, read_peak_rss_mb
except ModuleNotFoundError:
    from run_low_storage_bench import (  # type: ignore[no-redef]
        BYTES_PER_MB,
        read_peak_rss_mb,
    )

UFS: tuple[str, ...] = (
    "SP",
    "MG",
    "RJ",
    "RS",
    "PR",
    "SC",
    "BA",
    "GO",
    "PE",
    "CE",
    "DF",
    "ES",
    "PA",
    "MT",
    "MA",
    "MS",
    "PB",
    "AM",
    "RN",
    "PI",
    "AL",
    "RO",
    "TO",
    "SE",
    "AC",
    "AP",
    "RR",
)
_UF_INDICES: tuple[int, ...] = tuple(range(len(UFS)))
_UF_CUM_WEIGHTS: tuple[float, ...] = tuple(
    itertools.accumulate(1.0 / (idx + 1) for idx in _UF_INDICES)
)
_SITUACOES: tuple[str, ...] = ("02", "08", "04", "03")
_SIT_CUM_WEIGHTS: tuple[int, ...] = (55, 90, 97, 100)
_CSV_BATCH_ROWS = 8192
_QUERY_SAMPLES = 15


def _coprime_stride(total_rows: int) -> int:
    """Retorna um multiplicador coprimo com `total_rows` que embaralhe os CNPJs."""
    if total_rows <= 2:
        return 1
    stride = 2654435761
    if math.gcd(stride, total_rows) == 1 and 1 < (stride % total_rows) < total_rows - 1:
        return stride
    candidate = max(2, int(total_rows * 0.6180339887498949))
    while math.gcd(candidate, total_rows) != 1 or candidate % total_rows in (
        0,
        1,
        total_rows - 1,
    ):
        candidate += 1
    return candidate


class _PartitionSlice(NamedTuple):
    """Faixa de registros de uma partição sintética de estabelecimentos."""

    start_index: int
    part_rows: int
    total_rows: int
    stride: int


def _write_estabelecimentos_partition_csv(
    csv_path: Path,
    part_slice: _PartitionSlice,
    rnd: random.Random,
) -> None:
    """Grava uma partição CSV Latin-1 de estabelecimentos com CNPJ embaralhado em blocos."""
    written = 0
    with csv_path.open("wb") as handle:
        while written < part_slice.part_rows:
            batch_len = min(_CSV_BATCH_ROWS, part_slice.part_rows - written)
            ufs = rnd.choices(_UF_INDICES, cum_weights=_UF_CUM_WEIGHTS, k=batch_len)
            sits = rnd.choices(_SITUACOES, cum_weights=_SIT_CUM_WEIGHTS, k=batch_len)
            lines: list[str] = []
            for offset in range(batch_len):
                global_idx = part_slice.start_index + written + offset
                cnpj_num = (global_idx * part_slice.stride) % part_slice.total_rows
                uf_idx = ufs[offset]
                mun = uf_idx * 200 + int(rnd.paretovariate(1.2)) % 200 + 1
                cnae = 6200000 + int(rnd.paretovariate(0.6)) % 1300
                sit = sits[offset]
                lines.append(
                    f'"{cnpj_num:08}";"0001";"95";"1";"LOJA {cnpj_num}";"{sit}";'
                    f'"20210510";"00";"";"";"20210510";"{cnae}";"";"RUA";'
                    f'"DA SE {cnpj_num % 5000}";"{cnpj_num % 900}";"";"CENTRO";'
                    f'"01001000";"{UFS[uf_idx]}";"{mun}";"11";"33334444";"";"";"";"";'
                    f'"c{cnpj_num}@ex.com.br";"";""\n'
                )
            handle.write("".join(lines).encode("latin-1"))
            written += batch_len


def generate_synthetic_partitions(
    work_dir: Path,
    rows: int,
    partitions: int,
) -> list[tuple[Path, int]]:
    """Gera partições Parquet sintéticas de estabelecimentos removendo cada CSV intermediário."""
    rnd = random.Random(7)
    stride = _coprime_stride(rows)
    base_rows, remainder = divmod(rows, partitions)
    generated: list[tuple[Path, int]] = []
    cursor = 0

    for part_idx in range(partitions):
        part_rows = base_rows + (1 if part_idx < remainder else 0)
        csv_path = work_dir / f"part_{part_idx}.csv"
        parquet_path = work_dir / f"estabelecimentos_{part_idx}.parquet"
        part_slice = _PartitionSlice(
            start_index=cursor,
            part_rows=part_rows,
            total_rows=rows,
            stride=stride,
        )
        try:
            _write_estabelecimentos_partition_csv(
                csv_path=csv_path,
                part_slice=part_slice,
                rnd=rnd,
            )
            converted = cnpydge.to_parquet(
                csv_path, parquet_path, kind="estabelecimentos"
            )
            if converted != part_rows:
                raise RuntimeError(
                    f"Contagem divergente na partição {part_idx}: {converted} != {part_rows}"
                )
        finally:
            csv_path.unlink(missing_ok=True)

        generated.append((parquet_path, part_rows))
        cursor += part_rows

    return generated


def _sink_accepts_memory_limit() -> bool:
    return "memory_limit" in inspect.signature(DuckDbSink.__init__).parameters


def _build_sink(mode: Mode, memory_limit: str | None) -> DuckDbSink:
    """Instancia o DuckDbSink respeitando o suporte nativo a `memory_limit` no construtor."""
    if not _sink_accepts_memory_limit() or memory_limit is None:
        return DuckDbSink(mode=mode)

    normalized: str | None = (
        None if memory_limit.strip().lower() == "none" else memory_limit.strip()
    )
    return DuckDbSink(mode=mode, memory_limit=normalized)  # type: ignore[call-arg]


def _build_crm_queries(total_rows: int) -> dict[str, list[str]]:
    """Monta os 4 grupos de consultas representativas de CRM para `estabelecimentos`."""
    rnd = random.Random(1)
    sample_ufs = UFS[:_QUERY_SAMPLES]
    return {
        "cnpj_basico": [
            f"SELECT * FROM estabelecimentos WHERE cnpj_basico = '{rnd.randrange(total_rows):08}'"
            for _ in range(_QUERY_SAMPLES)
        ],
        "contagem_uf_cnae_situacao": [
            "SELECT count(*) FROM estabelecimentos "
            f"WHERE uf = '{uf}' AND cnae_fiscal_principal = 6200001 AND situacao_cadastral = 2"
            for uf in sample_ufs
        ],
        "lista_municipio": [
            "SELECT cnpj_basico, nome_fantasia FROM estabelecimentos "
            f"WHERE uf = '{uf}' AND municipio = {idx * 200 + 2} AND situacao_cadastral = 2 LIMIT 50"
            for idx, uf in enumerate(sample_ufs)
        ],
        "painel_cnae_uf": [
            "SELECT uf, count(*) FROM estabelecimentos "
            f"WHERE cnae_fiscal_principal = {6200001 + idx} GROUP BY uf"
            for idx in range(_QUERY_SAMPLES)
        ],
    }


def _measure_queries_ms(db_path: Path, total_rows: int) -> dict[str, float]:
    """Abre o banco em modo somente leitura e calcula a latência mediana (ms) de cada consulta."""
    import duckdb

    queries = _build_crm_queries(total_rows)
    medians_ms: dict[str, float] = {}
    with duckdb.connect(str(db_path), read_only=True) as conn:
        for name, sql_list in queries.items():
            conn.execute(sql_list[0]).fetchall()
            latencies_ms: list[float] = []
            for sql in sql_list:
                start = time.perf_counter()
                conn.execute(sql).fetchall()
                latencies_ms.append((time.perf_counter() - start) * 1000.0)
            medians_ms[name] = round(statistics.median(latencies_ms), 2)
    return medians_ms


def _cleanup_db_artifacts(work_dir: Path, db_path: Path) -> None:
    """Remove o banco DuckDB e eventuais arquivos laterais (.wal, .tmp) do diretório de trabalho."""
    db_path.unlink(missing_ok=True)
    for extra in work_dir.glob(f"{db_path.name}*"):
        if extra.is_dir():
            shutil.rmtree(extra, ignore_errors=True)
        else:
            extra.unlink(missing_ok=True)


def measure_single_run(
    work_dir: Path,
    partitions: list[tuple[Path, int]],
    total_rows: int,
    memory_limit: str | None,
    mode: Mode = Mode.PHYSICAL_TABLES,
) -> dict[str, Any]:
    """Executa uma carga completa pelo DuckDbSink seguida das consultas de CRM e apaga o banco."""
    db_path = work_dir / "bench_crm.duckdb"
    _cleanup_db_artifacts(work_dir, db_path)
    sink = _build_sink(mode=mode, memory_limit=memory_limit)

    try:
        start = time.perf_counter()
        sink.initialize(db_path)
        try:
            if (
                not _sink_accepts_memory_limit()
                and memory_limit is not None
                and memory_limit.strip().lower() != "none"
            ):
                escaped_limit = memory_limit.strip().replace("'", "''")
                conn = getattr(sink, "_conn", None)
                if conn is not None:
                    conn.execute(f"SET memory_limit = '{escaped_limit}'")

            for parquet_path, row_count in partitions:
                sink.consume_partition("estabelecimentos", parquet_path, row_count)
            sink.finalize(None)
        except BaseException:
            sink.rollback()
            raise
        load_seconds = max(time.perf_counter() - start, 1e-9)

        load_rss_mb = read_peak_rss_mb()
        db_size_bytes = db_path.stat().st_size
        queries_ms = _measure_queries_ms(db_path=db_path, total_rows=total_rows)
        final_rss_mb = read_peak_rss_mb()
    finally:
        _cleanup_db_artifacts(work_dir, db_path)

    rss_candidates = [val for val in (load_rss_mb, final_rss_mb) if val is not None]
    peak_rss_mb = round(max(rss_candidates), 2) if rss_candidates else None

    return {
        "load_seconds": round(load_seconds, 4),
        "rows_per_second": round(total_rows / load_seconds, 2),
        "peak_rss_mb": peak_rss_mb,
        "db_size_bytes": db_size_bytes,
        "db_size_mb": round(db_size_bytes / BYTES_PER_MB, 2),
        "queries_ms": queries_ms,
    }


def _run_worker_subprocess(
    manifest_path: Path,
    memory_limit: str | None,
    mode: Mode,
) -> dict[str, Any]:
    """Dispara um processo isolado para medir o VmHWM (RSS) exclusivo de uma repetição."""
    cmd = [
        sys.executable,
        str(Path(__file__).resolve()),
        "--_worker-manifest",
        str(manifest_path),
        "--mode",
        mode.value,
    ]
    if memory_limit is not None:
        cmd.extend(["--memory-limit", memory_limit])

    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        stdout, stderr = proc.communicate()
    except BaseException:
        proc.kill()
        proc.wait()
        raise

    if proc.returncode != 0:
        raise RuntimeError(
            f"Worker de benchmark falhou (exit={proc.returncode}): {stderr.strip()}"
        )
    return dict(json.loads(stdout))


@contextmanager
def _sigterm_as_keyboard_interrupt() -> Iterator[None]:
    """Converte SIGTERM em KeyboardInterrupt na thread principal para acionar limpeza `finally`."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    previous = signal.getsignal(signal.SIGTERM)

    def _raise_interrupt(_signum: int, _frame: FrameType | None) -> None:
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, _raise_interrupt)
    try:
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def _aggregate_measurements(measurements: list[dict[str, Any]]) -> dict[str, Any]:
    """Calcula a mediana das métricas de carga, RSS, tamanho do banco e latência das 4 queries."""
    rss_values = [
        float(m["peak_rss_mb"]) for m in measurements if m["peak_rss_mb"] is not None
    ]
    query_names = list(measurements[0]["queries_ms"].keys())
    median_queries = {
        name: round(
            statistics.median(float(m["queries_ms"][name]) for m in measurements), 2
        )
        for name in query_names
    }
    median_db_bytes = round(
        statistics.median(int(m["db_size_bytes"]) for m in measurements)
    )
    median_load_s = statistics.median(float(m["load_seconds"]) for m in measurements)
    return {
        "load_seconds": round(median_load_s, 4),
        "rows_per_second": round(
            statistics.median(float(m["rows_per_second"]) for m in measurements), 2
        ),
        "peak_rss_mb": round(statistics.median(rss_values), 2) if rss_values else None,
        "db_size_bytes": median_db_bytes,
        "db_size_mb": round(median_db_bytes / BYTES_PER_MB, 2),
        "queries_ms": median_queries,
    }


def run_crm_benchmark(
    rows: int,
    partitions: int,
    runs: int,
    memory_limit: str | None = None,
    work_root: Path | None = None,
    mode: Mode = Mode.PHYSICAL_TABLES,
) -> dict[str, Any]:
    """Gera dados sintéticos, executa `runs` processos isolados e remove todos os artefatos."""
    work_dir = Path(tempfile.mkdtemp(prefix="cnpydge_crm_bench_", dir=work_root))
    try:
        with _sigterm_as_keyboard_interrupt():
            part_entries = generate_synthetic_partitions(
                work_dir=work_dir,
                rows=rows,
                partitions=partitions,
            )
            parquet_bytes = sum(path.stat().st_size for path, _ in part_entries)
            manifest_path = work_dir / "worker_manifest.json"
            manifest_path.write_text(
                json.dumps(
                    {
                        "work_dir": str(work_dir),
                        "total_rows": rows,
                        "partitions": [
                            {"path": str(path), "rows": count}
                            for path, count in part_entries
                        ],
                    }
                ),
                encoding="utf-8",
            )

            measurements = [
                _run_worker_subprocess(
                    manifest_path=manifest_path,
                    memory_limit=memory_limit,
                    mode=mode,
                )
                for _ in range(runs)
            ]
    finally:
        shutil.rmtree(work_dir, ignore_errors=True)

    residual_temp_bytes = (
        sum(item.stat().st_size for item in work_dir.rglob("*") if item.is_file())
        if work_dir.exists()
        else 0
    )
    return {
        "engine_version": cnpydge.version(),
        "mode": mode.value,
        "rows": rows,
        "partitions": partitions,
        "runs": runs,
        "memory_limit": memory_limit,
        "parquet_input_mb": round(parquet_bytes / BYTES_PER_MB, 2),
        "residual_temp_bytes": residual_temp_bytes,
        "median": _aggregate_measurements(measurements),
        "measurements": measurements,
    }


def _format_human_report(summary: dict[str, Any]) -> str:
    """Formata um resumo tabular legível para terminal."""
    med = summary["median"]
    q = med["queries_ms"]
    mem_label = summary["memory_limit"] or "padrão do sink"
    return "\n".join(
        [
            (
                f"CNPydge v{summary['engine_version']} | modo={summary['mode']} | "
                f"rows={summary['rows']} | partitions={summary['partitions']} | "
                f"runs={summary['runs']} | memory_limit={mem_label}"
            ),
            (
                f"Carga: {med['load_seconds']:.3f}s ({med['rows_per_second']:.0f} reg/s) | "
                f"Pico RSS: {med['peak_rss_mb']} MiB | "
                f"Banco: {med['db_size_mb']:.2f} MiB (Parquet entrada: {summary['parquet_input_mb']:.2f} MiB)"
            ),
            (
                "Latência mediana (ms): "
                f"cnpj_basico={q['cnpj_basico']:.2f} | "
                f"contagem_uf_cnae_situacao={q['contagem_uf_cnae_situacao']:.2f} | "
                f"lista_municipio={q['lista_municipio']:.2f} | "
                f"painel_cnae_uf={q['painel_cnae_uf']:.2f}"
            ),
        ]
    )


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Benchmark efêmero do DuckDbSink e consultas de CRM sobre estabelecimentos."
    )
    parser.add_argument(
        "--rows",
        type=int,
        default=100_000,
        help="Total de linhas sintéticas somando todas as partições (padrão: 100000).",
    )
    parser.add_argument(
        "--partitions",
        type=int,
        default=4,
        help="Quantidade de partições Parquet geradas (padrão: 4).",
    )
    parser.add_argument(
        "--runs",
        "--repetitions",
        dest="runs",
        type=int,
        default=2,
        help="Número de repetições isoladas em subprocesso (padrão: 2).",
    )
    parser.add_argument(
        "--memory-limit",
        type=str,
        default=None,
        help="Limite de memória do DuckDB (ex.: 800MB, 1GB ou 'none' para ilimitado).",
    )
    parser.add_argument(
        "--mode",
        type=str,
        choices=[m.value for m in Mode],
        default=Mode.PHYSICAL_TABLES.value,
        help="Modo do DuckDbSink (padrão: physical_tables).",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        default=None,
        help="Diretório existente em disco para arquivos temporários.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Emite resultado estruturado em JSON no stdout.",
    )
    parser.add_argument(
        "--_worker-manifest",
        dest="worker_manifest",
        type=Path,
        default=None,
        help=argparse.SUPPRESS,
    )
    return parser.parse_args(argv)


def _run_worker_entry(manifest_path: Path, memory_limit: str | None, mode: Mode) -> int:
    payload = json.loads(manifest_path.read_text(encoding="utf-8"))
    partitions = [
        (Path(item["path"]), int(item["rows"])) for item in payload["partitions"]
    ]
    result = measure_single_run(
        work_dir=Path(payload["work_dir"]),
        partitions=partitions,
        total_rows=int(payload["total_rows"]),
        memory_limit=memory_limit,
        mode=mode,
    )
    print(json.dumps(result, ensure_ascii=False), flush=True)
    return 0


def main(argv: list[str] | None = None) -> int:
    """Ponto de entrada CLI do benchmark do DuckDbSink para CRM."""
    args = _parse_args(argv)
    mode = Mode(args.mode)

    try:
        if args.worker_manifest is not None:
            return _run_worker_entry(
                manifest_path=args.worker_manifest,
                memory_limit=args.memory_limit,
                mode=mode,
            )

        if args.rows <= 0 or args.partitions <= 0 or args.runs <= 0:
            print(
                "Erro: '--rows', '--partitions' e '--runs' devem ser maiores que zero.",
                file=sys.stderr,
            )
            return 2
        if args.rows < args.partitions:
            print(
                "Erro: '--rows' deve ser maior ou igual a '--partitions'.",
                file=sys.stderr,
            )
            return 2
        if args.work_dir is not None and not args.work_dir.is_dir():
            print(
                f"Erro: '--work-dir' não existe: {args.work_dir}",
                file=sys.stderr,
            )
            return 2

        summary = run_crm_benchmark(
            rows=args.rows,
            partitions=args.partitions,
            runs=args.runs,
            memory_limit=args.memory_limit,
            work_root=args.work_dir,
            mode=mode,
        )
    except KeyboardInterrupt:
        print(
            "Execução interrompida pelo usuário; temporários removidos.",
            file=sys.stderr,
        )
        return 130

    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))
    else:
        print(_format_human_report(summary))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
