"""Monta a base do mês mais recente da Receita e só a publica se tudo der certo.

Uso: `python scripts/run_monthly.py --data-dir dados` (diário, por timer).
A primeira rodada manual usa `--now`, que não espera a segunda checagem.

Variáveis opcionais: `CNPYDGE_ALERT_URL` recebe um aviso quando a rodada falha ou a base envelhece;
`CNPYDGE_S3_URL` (`s3://bucket/prefixo`) recebe uma cópia de cada mês publicado.
"""

from __future__ import annotations

import argparse
import fcntl
import json
import logging
import os
import re
import shutil
import time
import zipfile
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from functools import partial
from pathlib import Path
from typing import Any, Final

import httpx
from cnpydge.alerts import send_alert
from cnpydge.changes import compare_months
from cnpydge.logging import get_logger, setup_logging
from cnpydge.network import RemoteFileMetadata, WebDavCrawler
from cnpydge.network.rfb_source import RFB_WEBDAV_URL
from cnpydge.object_storage import upload_month
from cnpydge.pipeline.rfb_pipeline_orchestrator import RfbPipelineOrchestrator
from cnpydge.query import open_company_store, open_readonly
from cnpydge.sinks import DuckDbSink, Mode
from cnpydge.sinks.duckdb_sink import DEFAULT_MEMORY_LIMIT
from cnpydge.sinks.serving_base import COMPANY_STORE_FILE, STORE_TABLES

LOGGER = get_logger("cnpydge.monthly")

_SPLIT_TABLES: Final = ("Empresas", "Estabelecimentos", "Socios")
_SINGLE_TABLES: Final = (
    "Simples",
    "Cnaes",
    "Motivos",
    "Municipios",
    "Naturezas",
    "Paises",
    "Qualificacoes",
)
EXPECTED_FILES: Final = frozenset(
    [f"{name}{index}.zip" for name in _SPLIT_TABLES for index in range(10)]
    + [f"{name}.zip" for name in _SINGLE_TABLES]
)
EXPECTED_TABLES: Final = tuple(name.lower() for name in _SPLIT_TABLES + _SINGLE_TABLES)
CURRENT_LINK: Final = "atual"
STATE_FILE: Final = "estado.json"
CHANGES_DIR: Final = "mudancas"
# Limite do DuckDB; o processo inteiro usa um pouco mais.
MEMORY_LIMITS: Final = {Mode.SERVING: "2GB", Mode.PHYSICAL_TABLES: DEFAULT_MEMORY_LIMIT}
_EXPECTED_ERRORS: Final = (
    RuntimeError,
    ValueError,
    OSError,
    httpx.HTTPError,
    zipfile.BadZipFile,
)
_CLEANUP_STAGE: Final = "limpeza dos Parquets"
_BUILD_DIR_PATTERN: Final = re.compile(r"\d{4}-\d{2}(-r\d+)?")

Lister = Callable[[], tuple[str, list[RemoteFileMetadata]]]
Builder = Callable[[Path, str], None]
Fingerprint = dict[str, list[object]]


@dataclass
class Progress:
    """Até onde a rodada chegou, para o aviso de falha."""

    period: str = ""
    stage: str = "consulta à Receita"


def list_latest_month() -> tuple[str, list[RemoteFileMetadata]]:
    """Consulta na origem o mês mais recente e os seus arquivos."""
    with WebDavCrawler(
        base_url=os.getenv("CNPYDGE_WEBDAV_URL") or RFB_WEBDAV_URL
    ) as crawler:
        periods = crawler.list_available_periods()
        if not periods:
            raise RuntimeError("Nenhum mês encontrado na origem.")
        return periods[0], crawler.catalog(period=periods[0])


def build_database(
    build_dir: Path,
    period: str,
    mode: Mode = Mode.SERVING,
    memory_limit: str | None = None,
) -> None:
    """Roda a esteira completa na pasta do mês; partições já convertidas são reaproveitadas."""
    orchestrator = RfbPipelineOrchestrator(
        output_directory=build_dir,
        sink=DuckDbSink(mode=mode, memory_limit=memory_limit or MEMORY_LIMITS[mode]),
    )
    records = orchestrator.run_pipeline(
        base_url=os.getenv("CNPYDGE_WEBDAV_URL") or RFB_WEBDAV_URL
    )
    built = {record.partition.remote_filename for record in records}
    other_month = [r for r in records if f"/{period}/" not in r.partition.download_url]
    if other_month or not EXPECTED_FILES <= built:
        raise RuntimeError(
            f"A origem mudou durante a rodada de {period}; nada foi publicado."
        )


@contextmanager
def exclusive_lock(data_dir: Path) -> Iterator[None]:
    """Impede duas rodadas ao mesmo tempo sobre a mesma pasta de dados."""
    with (data_dir / ".lock").open("a") as handle:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Já existe uma rodada em andamento.") from None
        yield


def _read_state(data_dir: Path) -> dict[str, object]:
    path = data_dir / STATE_FILE
    return json.loads(path.read_text(encoding="utf-8")) if path.is_file() else {}


def _write_state(data_dir: Path, state: dict[str, object]) -> None:
    temporary = data_dir / f"{STATE_FILE}.tmp"
    temporary.write_text(json.dumps(state), encoding="utf-8")
    temporary.replace(data_dir / STATE_FILE)


def _current_name(data_dir: Path) -> str | None:
    link = data_dir / CURRENT_LINK
    if link.is_symlink():
        return os.readlink(link)
    if link.exists():
        raise RuntimeError(
            f"'{link}' deveria ser um ponteiro (link) criado por este script."
        )
    return None


def _next_build_name(period: str, current: str | None) -> str:
    """Nunca monta por cima da base em uso: uma republicação do mês vai para `-rN`."""
    if current is None or current.split("-r")[0] != period:
        return period
    revision = int(current.partition("-r")[2] or 1)
    return f"{period}-r{revision + 1}"


def _verify_database(build_dir: Path) -> None:
    store_path = build_dir / COMPANY_STORE_FILE
    expected = set(EXPECTED_TABLES)
    if store_path.is_file():
        expected = expected - set(STORE_TABLES) | {"busca", "resumo", "indice_nomes"}
    with open_readonly(build_dir / "cnpj.duckdb") as conn:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
        missing = sorted(expected - tables)
        if missing:
            raise RuntimeError(
                f"Base incompleta, faltam as tabelas: {', '.join(missing)}."
            )
        if store_path.is_file():
            _verify_store(conn, store_path)


def _verify_store(conn: Any, store_path: Path) -> None:
    """Confere se empresas sorteadas da busca têm ficha."""
    store = open_company_store(store_path)
    sample = conn.execute(
        "SELECT cnpj_basico FROM busca USING SAMPLE 1000 ROWS"
    ).fetchall()
    absent = sum(store.get(cnpj) is None for (cnpj,) in sample)
    if not sample or absent:
        raise RuntimeError(
            f"Arquivo de fichas incompleto: {absent} de {len(sample)} empresas sem ficha."
        )


def _publish(data_dir: Path, name: str) -> None:
    temporary = data_dir / f"{CURRENT_LINK}.tmp"
    temporary.unlink(missing_ok=True)
    temporary.symlink_to(name)
    temporary.replace(data_dir / CURRENT_LINK)


def _remove_old_builds(data_dir: Path, keep: set[str]) -> None:
    """Apaga só pastas reais com nome de mês; links simbólicos ficam intocados."""
    for entry in data_dir.iterdir():
        if (
            entry.name not in keep
            and _BUILD_DIR_PATTERN.fullmatch(entry.name)
            and entry.is_dir()
            and not entry.is_symlink()
        ):
            shutil.rmtree(entry)


def _record_changes(data_dir: Path, old: str | None, new: str) -> None:
    """Guarda o que mudou em relação à base anterior, se as duas tiverem fichas."""
    if old is None or old == new:
        return
    if not all((data_dir / n / COMPANY_STORE_FILE).is_file() for n in (old, new)):
        return
    target = data_dir / CHANGES_DIR / f"{new}.parquet"
    summary = compare_months(data_dir / old, data_dir / new, target)
    LOGGER.info("Mudanças de %s para %s: %s", old, new, summary["tabelas"])


def _drop_parquets(build_dir: Path) -> None:
    """Apaga as tabelas em Parquet de uma base que já tem tudo o que a consulta usa."""
    if not (build_dir / COMPANY_STORE_FILE).is_file():
        LOGGER.warning("Parquets mantidos: a base depende deles.")
        return
    # O checkpoint descreve os Parquets: sem eles, só atrapalharia uma retomada.
    for path in [*build_dir.glob("*.parquet"), build_dir / "pipeline_checkpoint.json"]:
        path.unlink(missing_ok=True)


def _finish(
    args: argparse.Namespace, name: str, previous: str | None, progress: Progress
) -> None:
    """Etapas depois da publicação. O que falhar é refeito na checagem seguinte."""
    data_dir: Path = args.data_dir
    state = _read_state(data_dir)
    done = state.get("finished")
    steps: dict[str, Callable[[], object]] = {
        "comparação": lambda: _record_changes(data_dir, previous, name),
    }
    if url := os.getenv("CNPYDGE_S3_URL"):
        steps["envio ao bucket"] = lambda: upload_month(
            data_dir / name, url, parquets=args.upload_parquet
        )
    if args.drop_parquet:
        steps[_CLEANUP_STAGE] = lambda: _drop_parquets(data_dir / name)
    completed = list(done) if isinstance(done, list) else []
    failure: Exception | None = None
    for stage, step in steps.items():
        # Sem a cópia no bucket, os Parquets ainda podem ser necessários.
        if stage in completed or (failure and stage == _CLEANUP_STAGE):
            continue
        try:
            step()
        except _EXPECTED_ERRORS as exc:
            LOGGER.error("Etapa '%s' falhou: %s", stage, exc)
            if failure is None:
                failure, progress.stage = exc, stage
            continue
        completed.append(stage)
        _write_state(data_dir, {**state, "finished": completed})
    if failure:
        raise failure


def _base_age_days(data_dir: Path) -> float:
    """Dias desde a última publicação; zero se ainda não houve nenhuma."""
    link = data_dir / CURRENT_LINK
    if not link.is_symlink():
        return 0.0
    return (time.time() - link.lstat().st_mtime) / 86_400


def _run(
    args: argparse.Namespace, list_latest: Lister, build: Builder, progress: Progress
) -> None:
    data_dir: Path = args.data_dir
    period, files = list_latest()
    progress.period = period
    missing = EXPECTED_FILES - {item.name for item in files}
    if missing:
        LOGGER.info("Mês %s incompleto: faltam %d arquivo(s).", period, len(missing))
        return

    fingerprint: Fingerprint = {
        item.name: [item.size_bytes, item.last_modified] for item in files
    }
    state = _read_state(data_dir)
    current = _current_name(data_dir)
    if current is not None and state.get("published") == [period, fingerprint]:
        LOGGER.info("Mês %s já publicado.", period)
        if not args.check_only:
            previous = state.get("previous")
            _finish(
                args, current, previous if isinstance(previous, str) else None, progress
            )
        return

    stable = state.get("seen") == [period, fingerprint]
    _write_state(data_dir, {**state, "seen": [period, fingerprint]})
    if args.check_only:
        LOGGER.info("Mês %s completo (estável: %s).", period, stable)
        return
    if not (stable or args.now):
        LOGGER.info("Mês %s completo; aguardando a próxima checagem confirmar.", period)
        return

    progress.stage = "montagem"
    free_gb = shutil.disk_usage(data_dir).free / 1e9
    if free_gb < args.min_free_gb:
        raise RuntimeError(
            f"Espaço livre insuficiente: {free_gb:.0f} GB, mínimo {args.min_free_gb:.0f} GB."
        )

    name = _next_build_name(period, current)
    build_dir = data_dir / name
    if build_dir.is_symlink():
        raise RuntimeError(f"Pasta da rodada é um link simbólico: '{build_dir}'.")
    build(build_dir, period)
    _verify_database(build_dir)
    shutil.rmtree(build_dir / ".tmp_work", ignore_errors=True)
    progress.stage = "publicação"
    _publish(data_dir, name)
    _write_state(data_dir, {"published": [period, fingerprint], "previous": current})
    _remove_old_builds(data_dir, {name, current or name})
    LOGGER.info("Base de %s publicada em '%s'.", period, data_dir / CURRENT_LINK)
    _finish(args, name, current, progress)


def main(
    argv: Sequence[str] | None = None,
    *,
    list_latest: Lister = list_latest_month,
    build: Builder | None = None,
) -> int:
    """Executa uma checagem e, quando cabível, a rodada completa."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", type=Path, default=Path("dados"))
    parser.add_argument("--min-free-gb", type=float, default=35.0)
    parser.add_argument(
        "--now", action="store_true", help="não esperar a segunda checagem"
    )
    parser.add_argument(
        "--check-only", action="store_true", help="só verificar a origem"
    )
    parser.add_argument(
        "--base",
        choices=[Mode.SERVING.value, Mode.PHYSICAL_TABLES.value],
        default=Mode.SERVING.value,
        help="serving: busca de ativas no banco e fichas em arquivo próprio; "
        "physical_tables: tudo no banco",
    )
    parser.add_argument(
        "--memory-limit",
        help="memória do DuckDB; padrão de 2GB em serving e 5GB em physical_tables",
    )
    parser.add_argument(
        "--drop-parquet",
        action="store_true",
        help="apagar as tabelas em Parquet depois de publicar (só com --base serving)",
    )
    parser.add_argument(
        "--upload-parquet",
        action="store_true",
        help="enviar também as tabelas em Parquet para CNPYDGE_S3_URL",
    )
    parser.add_argument(
        "--max-age-days",
        type=float,
        default=45.0,
        help="avisar quando a base publicada passar desta idade",
    )
    args = parser.parse_args(argv)
    build = build or partial(
        build_database, mode=Mode(args.base), memory_limit=args.memory_limit
    )
    setup_logging(level=logging.INFO)

    progress = Progress()
    alert_url = os.getenv("CNPYDGE_ALERT_URL")
    previous_umask = os.umask(0o077)
    try:
        args.data_dir = args.data_dir.resolve()
        args.data_dir.mkdir(parents=True, exist_ok=True)
        with exclusive_lock(args.data_dir):
            _run(args, list_latest, build, progress)
        age = _base_age_days(args.data_dir)
    except Exception as exc:
        expected = isinstance(exc, _EXPECTED_ERRORS)
        LOGGER.error("Rodada mensal falhou: %s", exc, exc_info=not expected)
        send_alert(
            alert_url,
            event="failed",
            period=progress.period,
            message=f"falha na etapa '{progress.stage}': {exc}",
        )
        return 1
    finally:
        os.umask(previous_umask)
    if age > args.max_age_days:
        LOGGER.warning("A base publicada tem %.0f dias.", age)
        send_alert(
            alert_url,
            event="stale",
            period=progress.period,
            message=f"a base publicada tem {age:.0f} dias",
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
