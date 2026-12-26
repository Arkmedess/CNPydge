"""Simula o uso de uma base de consulta (modo `serving`) e mostra onde está o consumo.

Uso, limitando a máquina como em um servidor pequeno:
    systemd-run --user --scope -p MemoryMax=2G -p MemorySwapMax=0 -p CPUQuota=200% \\
        python benchmarks/run_usage_simulation.py dados/atual
"""

from __future__ import annotations

import argparse
import os
import random
import statistics
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from cnpydge.query import open_company_store, open_readonly, search_by_name

STATES = ("SP", "MG", "RJ", "BA", "RS", "AC", "PE", "GO")
ACTIVITIES = (4711302, 4744005, 5611201, 6920601, 9602501, 4781400, 4520001, 8630504)
NAMES = (
    "padaria sao jorge",
    "mercado silva",
    "auto pecas central",
    "clinica odonto",
    "construtora alian",
    "petrobras",
    "farmacia pop",
    "maria silva",
)


@dataclass
class Usage:
    """Medições de uma operação: latência, CPU e leitura física de disco."""

    latencies_ms: list[float] = field(default_factory=list)
    cpu_ms: float = 0.0
    read_mb: float = 0.0


def _physical_read_bytes() -> int:
    for line in Path("/proc/self/io").read_text().splitlines():
        if line.startswith("read_bytes:"):
            return int(line.split()[1])
    return 0


def _drop_file_cache(path: Path) -> None:
    """Tira o arquivo do cache do sistema, para medir como em um servidor recém-ligado."""
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.posix_fadvise(descriptor, 0, 0, os.POSIX_FADV_DONTNEED)
    finally:
        os.close(descriptor)


def filtered_list(conn: Any, state: str, activity: int) -> None:
    """Primeira página de uma busca com filtros, com o total de resultados."""
    where = (
        "WHERE uf = ? AND cnae_fiscal_principal = ? AND NOT mei "
        "AND tem_telefone AND telefone_empresas < 5"
    )
    conn.execute(f"SELECT count(*) FROM busca {where}", [state, activity]).fetchone()
    conn.execute(
        f"SELECT * FROM busca {where} ORDER BY cnpj_basico LIMIT 50", [state, activity]
    ).fetchall()


def national_count(conn: Any, minimum_capital: float) -> None:
    """Contagem sem estado nem atividade: o pior caso dos filtros."""
    conn.execute(
        "SELECT count(*) FROM busca WHERE NOT mei AND capital_social > ? AND tem_email",
        [minimum_capital],
    ).fetchone()


def market_summary(conn: Any, activity: int) -> None:
    """Análise pronta: municípios com mais empresas de uma atividade."""
    conn.execute(
        "SELECT uf, municipio, sum(estabelecimentos) AS total FROM resumo "
        "WHERE cnae_fiscal_principal = ? GROUP BY uf, municipio "
        "ORDER BY total DESC LIMIT 20",
        [activity],
    ).fetchall()


def measure(operation: Callable[[], object], usage: Usage) -> None:
    """Executa a operação e soma latência, CPU e leitura."""
    read, cpu, start = (
        _physical_read_bytes(),
        time.process_time(),
        time.perf_counter(),
    )
    operation()
    usage.latencies_ms.append((time.perf_counter() - start) * 1000)
    usage.cpu_ms += (time.process_time() - cpu) * 1000
    usage.read_mb += (_physical_read_bytes() - read) / 1e6


def simulate(conn: Any, store: Any, requests: int) -> dict[str, Usage]:
    """Sorteia pedidos na proporção de um uso típico e mede cada um."""
    rng = random.Random(7)
    active = sample_active(conn, requests)

    operations: dict[str, tuple[int, Callable[[], object]]] = {
        "ficha de ativa": (45, lambda: store.get(rng.choice(active))),
        "lista com filtros": (
            30,
            lambda: filtered_list(conn, rng.choice(STATES), rng.choice(ACTIVITIES)),
        ),
        "busca por nome": (
            10,
            lambda: search_by_name(conn, rng.choice(NAMES), store=store),
        ),
        "análise pronta": (8, lambda: market_summary(conn, rng.choice(ACTIVITIES))),
        # CNPJ sorteado entre todos: na maioria, empresa inativa.
        "ficha de qualquer empresa": (
            5,
            lambda: store.get(f"{rng.randrange(60_000_000):08d}"),
        ),
        "contagem nacional": (
            2,
            lambda: national_count(conn, rng.choice((0, 5e4, 1e6))),
        ),
    }
    usages = {name: Usage() for name in operations}
    weights = [weight for weight, _ in operations.values()]
    for name in rng.choices(list(operations), weights, k=requests):
        measure(operations[name][1], usages[name])
    return usages


def sample_active(conn: Any, size: int) -> list[str]:
    """Sorteia empresas ativas espalhadas por toda a base."""
    total = conn.execute("SELECT count(*) FROM busca").fetchone()[0]
    rng = random.Random(size)
    rows = ", ".join(str(rng.randrange(total)) for _ in range(size))
    return [
        row[0]
        for row in conn.execute(
            f"SELECT cnpj_basico FROM busca WHERE rowid IN ({rows})"
        ).fetchall()
    ]


def measure_throughput(
    operation: Callable[[random.Random], object], workers: int, seconds: float
) -> float:
    """Pedidos por segundo com vários leitores ao mesmo tempo."""
    counts = [0] * workers
    deadline = time.monotonic() + seconds

    def work(index: int) -> None:
        rng = random.Random(index)
        while time.monotonic() < deadline:
            operation(rng)
            counts[index] += 1

    threads = [threading.Thread(target=work, args=(i,)) for i in range(workers)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    return sum(counts) / seconds


def print_report(usages: dict[str, Usage]) -> None:
    """Mostra latência por operação e quanto cada uma pesa no total."""
    total_cpu = sum(usage.cpu_ms for usage in usages.values()) or 1.0
    print(
        "| Operação | Pedidos | Mediana (ms) | p95 (ms) | CPU por pedido (ms) |", end=""
    )
    print(" Lido do disco por pedido (MB) | Parte da CPU |")
    print("|---|---|---|---|---|---|---|")
    for name, usage in usages.items():
        count = len(usage.latencies_ms)
        if count < 2:
            continue
        p95 = statistics.quantiles(usage.latencies_ms, n=20)[-1]
        print(
            f"| {name} | {count} | {statistics.median(usage.latencies_ms):.2f} "
            f"| {p95:.2f} | {usage.cpu_ms / count:.2f} | {usage.read_mb / count:.2f} "
            f"| {usage.cpu_ms / total_cpu:.0%} |"
        )


def main() -> int:
    """Roda a simulação sobre uma pasta de base publicada."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("base_dir", type=Path)
    parser.add_argument("--requests", type=int, default=1000)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--seconds", type=float, default=8.0)
    args = parser.parse_args()

    base_dir = args.base_dir.resolve()
    database, store_path = base_dir / "cnpj.duckdb", base_dir / "fichas.bin"
    _drop_file_cache(database)
    _drop_file_cache(store_path)
    store = open_company_store(store_path)
    with open_readonly(database) as conn:
        print_report(simulate(conn, store, args.requests))
        active = sample_active(conn, 5000)
        cursors = threading.local()

        def list_page(rng: random.Random) -> None:
            if not hasattr(cursors, "conn"):
                cursors.conn = conn.cursor()
            filtered_list(cursors.conn, rng.choice(STATES), rng.choice(ACTIVITIES))

        rates = {
            "fichas": lambda rng: store.get(rng.choice(active)),
            "listas com filtros": list_page,
        }
        for name, operation in rates.items():
            rate = measure_throughput(operation, args.workers, args.seconds)
            print(f"{name} por segundo com {args.workers} leitores: {rate:.0f}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
