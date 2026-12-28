"""Conector analítico DuckDB implementando o contrato abstrato DataSink."""

from __future__ import annotations

import importlib
import shutil
import threading
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import Any

from cnpydge import _core
from cnpydge.logging import get_logger
from cnpydge.sinks.base_sink import DataSink
from cnpydge.sinks.name_index import (
    NAME_INDEX_TABLE,
    NAME_SOURCES,
    create_name_index_sql,
)
from cnpydge.sinks.serving_base import (
    COMPANY_STORE_FILE,
    CREATE_SEARCH_SQL,
    CREATE_SUMMARY_SQL,
    SEARCH_TABLE,
    STORE_TABLES,
    SUMMARY_TABLE,
    active_sources_sql,
)

LOGGER = get_logger("cnpydge.sinks.duckdb")


class Mode(StrEnum):
    """Modo de materialização das partições Parquet no banco DuckDB."""

    EXTERNAL_VIEWS = "external_views"
    PHYSICAL_TABLES = "physical_tables"
    SERVING = "serving"


DuckDbSinkMode = Mode
DEFAULT_MEMORY_LIMIT = "5GB"
_ORDER_CANDIDATE_COLUMNS: tuple[str, ...] = ("cnpj_basico", "codigo")
_ACTIVE_TABLE = "estabelecimentos_ativos"
_ACTIVE_STATUS_CODE = 2
_ACTIVE_COLUMNS: tuple[str, ...] = (
    "uf",
    "municipio",
    "cnae_fiscal_principal",
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "nome_fantasia",
)
_ACTIVE_ORDER = "uf, cnae_fiscal_principal, municipio, cnpj_basico"


def _normalize_memory_limit(memory_limit: str | None) -> str | None:
    """Valida e normaliza o limite de memória do DuckDB, permitindo None para desativá-lo."""
    if memory_limit is None:
        return None
    if "\x00" in memory_limit or not memory_limit.strip():
        raise ValueError(
            "Limite de memória do DuckDB não pode ser vazio ou conter byte nulo; use None para desativar."
        )
    return memory_limit.strip()


def _select_order_column(columns: Sequence[str]) -> str | None:
    """Seleciona a coluna prioritária de ordenação física da tabela, quando disponível."""
    by_lower = {col.lower(): col for col in columns}
    for candidate in _ORDER_CANDIDATE_COLUMNS:
        if candidate in by_lower:
            return by_lower[candidate]
    return None


def _load_duckdb() -> Any:
    """Carrega o módulo opcional duckdb sob demanda com mensagem orientativa."""
    try:
        return importlib.import_module("duckdb")
    except ModuleNotFoundError as exc:
        raise RuntimeError(
            "A dependência opcional 'duckdb' não está instalada. "
            "Instale com 'pip install \"cnpydge[duckdb]\"' ou 'uv sync --extra duckdb'."
        ) from exc


def _quote_identifier(identifier: str) -> str:
    """Valida e escapa um identificador SQL com aspas duplas no padrão ANSI/DuckDB."""
    if "\x00" in identifier:
        raise ValueError("Identificador SQL não pode conter byte nulo.")
    if not identifier.strip():
        raise ValueError("Identificador SQL não pode ser vazio.")
    escaped = identifier.replace('"', '""')
    return f'"{escaped}"'


def _quote_sql_string(value: str) -> str:
    """Valida e escapa um literal de texto SQL duplicando aspas simples."""
    if "\x00" in value:
        raise ValueError("Literal SQL não pode conter byte nulo.")
    escaped = value.replace("'", "''")
    return f"'{escaped}'"


def _format_parquet_list(paths: Sequence[Path]) -> str:
    """Formata uma lista de caminhos Parquet escapados para a função read_parquet([...])."""
    literals = [_quote_sql_string(path.as_posix()) for path in paths]
    return f"[{', '.join(literals)}]"


def _resolve_database_path(destination: str | Path, default_filename: str) -> Path:
    """Resolve o caminho do arquivo .duckdb a partir de um diretório ou arquivo explícito."""
    dest_path = Path(destination)
    if dest_path.is_symlink():
        return dest_path if dest_path.suffix != "" else dest_path / default_filename
    if dest_path.is_dir() or dest_path.suffix == "":
        return dest_path / default_filename
    return dest_path


def _reject_duckdb_symlinks(db_path: Path) -> None:
    """Recusa abertura quando o banco, seu WAL ou seu diretório .tmp são links simbólicos."""
    for candidate in (
        db_path,
        Path(f"{db_path}.wal"),
        db_path.parent / f"{db_path.name}.tmp",
    ):
        if candidate.is_symlink():
            raise ValueError(
                f"Destino do DuckDbSink recusado por ser link simbólico: '{candidate}'."
            )


class DuckDbSink(DataSink):
    """Adaptador analítico DuckDB com suporte a views externas zero-copy e tabelas físicas."""

    Mode = Mode

    def __init__(
        self,
        mode: Mode | str = Mode.EXTERNAL_VIEWS,
        database_filename: str = "cnpj.duckdb",
        memory_limit: str | None = DEFAULT_MEMORY_LIMIT,
    ) -> None:
        """Inicializa o conector validando a disponibilidade da dependência opcional duckdb."""
        self._duckdb: Any = _load_duckdb()
        self._mode: Mode = Mode(mode)
        self._database_filename: str = database_filename
        self._memory_limit: str | None = _normalize_memory_limit(memory_limit)
        self._lock: threading.RLock = threading.RLock()
        self._db_path: Path | None = None
        self._spill_dir: Path | None = None
        self._owns_spill_dir: bool = False
        self._conn: Any | None = None
        self._table_partitions: dict[str, list[Path]] = {}
        self._table_columns: dict[str, tuple[str, ...]] = {}
        self._table_rows: dict[str, int] = {}
        self._table_bytes: dict[str, int] = {}
        self._ingested_tables: set[str] = set()

    @property
    def mode(self) -> Mode:
        """Retorna o modo ativo de materialização no DuckDB."""
        return self._mode

    @property
    def memory_limit(self) -> str | None:
        """Retorna o limite de memória configurado para o DuckDB ou None quando ilimitado."""
        return self._memory_limit

    @property
    def database_path(self) -> Path | None:
        """Retorna o caminho resolvido do arquivo .duckdb após initialize()."""
        return self._db_path

    def initialize(self, destination: str | Path, **kwargs: Any) -> None:
        """Abre a conexão com o banco DuckDB, configura spill/memória e inicia transação atômica."""
        with self._lock:
            if self._conn is not None:
                self.rollback()
            if "mode" in kwargs and kwargs["mode"] is not None:
                self._mode = Mode(kwargs["mode"])

            db_path = _resolve_database_path(destination, self._database_filename)
            _reject_duckdb_symlinks(db_path)
            db_path.parent.mkdir(parents=True, exist_ok=True)
            created_db_path = None if db_path.exists() else db_path
            spill_dir = db_path.parent.resolve() / f"{db_path.name}.tmp"
            if spill_dir.is_symlink():
                raise ValueError(
                    f"Destino do DuckDbSink recusado por ser link simbólico: '{spill_dir}'."
                )
            if spill_dir.exists() and not spill_dir.is_dir():
                raise ValueError(
                    f"Caminho temporário de spill '{spill_dir}' já existe e não é um diretório."
                )
            owns_spill_dir = not spill_dir.exists()
            conn: Any | None = None
            try:
                conn = self._duckdb.connect(str(db_path))
                conn.execute(
                    f"SET temp_directory = {_quote_sql_string(spill_dir.as_posix())}"
                )
                if self._memory_limit is not None:
                    conn.execute(
                        f"SET memory_limit = {_quote_sql_string(self._memory_limit)}"
                    )
                conn.execute("BEGIN TRANSACTION")
            except (self._duckdb.Error, RuntimeError, OSError) as exc:
                self._cleanup_failed_init(
                    conn, spill_dir, created_db_path, owns_spill_dir=owns_spill_dir
                )
                raise RuntimeError(
                    f"Não foi possível adquirir lock ou abrir o banco DuckDB em '{db_path}': {exc}"
                ) from exc

            self._db_path = db_path
            self._spill_dir = spill_dir
            self._owns_spill_dir = owns_spill_dir
            self._conn = conn
            self._table_partitions.clear()
            self._table_columns.clear()
            self._table_rows.clear()
            self._table_bytes.clear()
            self._ingested_tables.clear()
            LOGGER.info(
                "DuckDbSink inicializado em '%s' (modo=%s, memory_limit=%s).",
                db_path,
                self._mode.value,
                self._memory_limit or "default",
            )

    @contextmanager
    def _translating_errors(self, context: str) -> Iterator[None]:
        """Converte erros do DuckDB em RuntimeError, o tipo que os chamadores tratam."""
        try:
            yield
        except self._duckdb.Error as exc:
            raise RuntimeError(f"Erro do DuckDB ao {context}: {exc}") from exc

    def consume_partition(
        self, table_name: str, parquet_path: Path, row_count: int
    ) -> None:
        """Registra uma partição Parquet na view externa ou tabela física da transação atual."""
        context = f"carregar a tabela '{table_name}'"
        with self._lock, self._translating_errors(context):
            conn = self._require_connection()
            quoted_table = _quote_identifier(table_name)
            resolved_parquet = Path(parquet_path).resolve()

            if not resolved_parquet.is_file():
                if row_count > 0:
                    raise FileNotFoundError(
                        f"Arquivo Parquet não encontrado para '{table_name}': '{resolved_parquet}'."
                    )
                return

            partitions = self._table_partitions.setdefault(table_name, [])
            if resolved_parquet in partitions:
                return

            start = time.perf_counter()
            parquet_bytes = resolved_parquet.stat().st_size

            if self._mode == Mode.EXTERNAL_VIEWS:
                is_first_partition = table_name not in self._ingested_tables
                partitions.append(resolved_parquet)
                if is_first_partition:
                    self._drop_conflicting_relation(conn, table_name)
                    self._ingested_tables.add(table_name)
                parquet_list_sql = _format_parquet_list(partitions)
                conn.execute(
                    f"CREATE OR REPLACE VIEW {quoted_table} AS "
                    f"SELECT * FROM read_parquet({parquet_list_sql})"
                )
            else:
                single_parquet_sql = _format_parquet_list([resolved_parquet])
                schema_rows = conn.execute(
                    f"DESCRIBE SELECT * FROM read_parquet({single_parquet_sql})"
                ).fetchall()
                columns = tuple(str(row[0]) for row in schema_rows)
                partitions.append(resolved_parquet)
                self._table_columns.setdefault(table_name, columns)
                self._ingested_tables.add(table_name)

            elapsed = max(time.perf_counter() - start, 1e-9)
            self._table_rows[table_name] = (
                self._table_rows.get(table_name, 0) + row_count
            )
            self._table_bytes[table_name] = (
                self._table_bytes.get(table_name, 0) + parquet_bytes
            )
            LOGGER.info(
                "Partição '%s' carregada em '%s' (%d linhas, %d bytes em %.3fs).",
                resolved_parquet.name,
                table_name,
                row_count,
                parquet_bytes,
                elapsed,
                extra={
                    "event": "sink_partition_loaded",
                    "stage": "sink_load",
                    "table": table_name,
                    "partition": resolved_parquet.name,
                    "mode": self._mode.value,
                    "duration_seconds": round(elapsed, 6),
                    "bytes": parquet_bytes,
                    "rows": row_count,
                    "rows_per_second": round(row_count / elapsed, 2),
                },
            )

    def finalize(self, catalog_manifest: Any) -> None:
        """Materializa tabelas físicas ordenadas (quando aplicável), confirma a transação e fecha o banco."""
        del catalog_manifest
        with self._lock:
            conn = self._require_connection()
            start = time.perf_counter()
            try:
                with self._translating_errors("finalizar a carga"):
                    if self._mode == Mode.SERVING:
                        self._materialize_serving_base(conn)
                    else:
                        if self._mode == Mode.PHYSICAL_TABLES:
                            self._materialize_physical_tables(conn)
                        self._refresh_active_establishments(conn)
                        self._refresh_name_index(conn)
                    conn.execute("COMMIT")
                elapsed = max(time.perf_counter() - start, 1e-9)
                total_rows = sum(self._table_rows.values())
                input_bytes = sum(self._table_bytes.values())
                db_bytes = (
                    self._db_path.stat().st_size
                    if self._db_path is not None and self._db_path.is_file()
                    else input_bytes
                )
                LOGGER.info(
                    "DuckDbSink finalizado com sucesso em '%s' (%d tabela(s), %d linhas, %d bytes em %.3fs).",
                    self._db_path,
                    len(self._ingested_tables),
                    total_rows,
                    db_bytes,
                    elapsed,
                    extra={
                        "event": "sink_finalized",
                        "stage": "finalization",
                        "mode": self._mode.value,
                        "tables": len(self._ingested_tables),
                        "duration_seconds": round(elapsed, 6),
                        "bytes": db_bytes,
                        "input_bytes": input_bytes,
                        "rows": total_rows,
                        "rows_per_second": round(total_rows / elapsed, 2),
                    },
                )
            except BaseException:
                self._rollback_quietly(conn)
                raise
            finally:
                self._close_connection(conn)

    def rollback(self) -> None:
        """Desfaz todas as alterações da transação ativa e encerra a conexão com segurança."""
        with self._lock:
            if self._conn is None:
                return
            conn = self._conn
            try:
                conn.execute("ROLLBACK")
                LOGGER.info(
                    "Rollback transacional executado no DuckDbSink ('%s').",
                    self._db_path,
                )
            except (self._duckdb.Error, RuntimeError, OSError) as exc:
                LOGGER.warning(
                    "Falha ao executar ROLLBACK no DuckDB ('%s'): %s",
                    self._db_path,
                    exc,
                )
            finally:
                self._close_connection(conn)

    def _require_connection(self) -> Any:
        """Retorna a conexão ativa ou levanta erro explícito caso initialize() não tenha rodado."""
        if self._conn is None:
            raise RuntimeError(
                "DuckDbSink não foi inicializado. Chame initialize() antes de operar no banco."
            )
        return self._conn

    def _drop_conflicting_relation(self, conn: Any, table_name: str) -> None:
        """Remove view ou tabela pré-existente de tipo incompatível antes de recriar a relação."""
        row = conn.execute(
            "SELECT table_type FROM information_schema.tables "
            "WHERE table_schema = current_schema() AND table_name = ?",
            [table_name],
        ).fetchone()
        if row is None:
            return
        existing_type = str(row[0])
        quoted_table = _quote_identifier(table_name)
        if self._mode != Mode.EXTERNAL_VIEWS and existing_type == "VIEW":
            conn.execute(f"DROP VIEW {quoted_table}")
        elif self._mode == Mode.EXTERNAL_VIEWS and existing_type == "BASE TABLE":
            conn.execute(f"DROP TABLE {quoted_table}")

    def _materialize_serving_base(self, conn: Any) -> None:
        """Monta o arquivo de fichas e, no banco, só a busca, o resumo e o índice de nomes."""
        missing = [t for t in STORE_TABLES if t not in self._table_partitions]
        if missing:
            raise ValueError(
                f"O modo serving exige também as tabelas: {', '.join(missing)}."
            )
        assert self._db_path is not None and self._spill_dir is not None
        store_path = self._db_path.parent / COMPANY_STORE_FILE
        if store_path.is_symlink():
            raise ValueError(
                f"Destino recusado por ser link simbólico: '{store_path}'."
            )
        # Sem isto a base nacional estoura o limite de memória; os ORDER BY continuam valendo.
        conn.execute("SET preserve_insertion_order = false")
        self._spill_dir.mkdir(exist_ok=True)

        sources = {
            t: f"read_parquet({_format_parquet_list(self._table_partitions[t])})"
            for t in STORE_TABLES
        }
        start = time.perf_counter()
        partial_store = self._spill_dir / COMPANY_STORE_FILE
        companies = _core.write_company_store(
            str(partial_store),
            **{
                t: [path.as_posix() for path in self._table_partitions[t]]
                for t in STORE_TABLES
            },
        )
        partial_store.replace(store_path)
        LOGGER.info(
            "%d fichas gravadas em %.3fs.", companies, time.perf_counter() - start
        )

        # Antes das temporárias: uma tabela do arquivo com o mesmo nome teria prioridade.
        for relation in (
            *STORE_TABLES,
            _ACTIVE_TABLE,
            SEARCH_TABLE,
            SUMMARY_TABLE,
            NAME_INDEX_TABLE,
        ):
            self._drop_persistent_relation(conn, relation)
        for sql in active_sources_sql(sources):
            self._run_step(conn, "selecionar ativas", sql)
        self._run_step(conn, SEARCH_TABLE, CREATE_SEARCH_SQL)
        self._run_step(conn, SUMMARY_TABLE, CREATE_SUMMARY_SQL)
        self._run_step(
            conn, NAME_INDEX_TABLE, create_name_index_sql(list(NAME_SOURCES))
        )
        self._materialize_physical_tables(conn, skip=tuple(STORE_TABLES))

    def _drop_persistent_relation(self, conn: Any, name: str) -> None:
        """Apaga do arquivo a tabela ou view deixada por outro modo, sem tocar nas temporárias."""
        row = conn.execute(
            "SELECT table_type FROM information_schema.tables "
            "WHERE table_schema = 'main' AND table_catalog = current_database() "
            "AND table_name = ?",
            [name],
        ).fetchone()
        if row is not None:
            kind = "VIEW" if row[0] == "VIEW" else "TABLE"
            conn.execute(f"DROP {kind} main.{_quote_identifier(name)}")

    def _run_step(self, conn: Any, name: str, sql: str) -> None:
        """Executa um comando da montagem e registra quanto demorou."""
        start = time.perf_counter()
        conn.execute(sql)
        LOGGER.info("Etapa '%s' concluída em %.3fs.", name, time.perf_counter() - start)

    def _materialize_physical_tables(self, conn: Any, skip: Sequence[str] = ()) -> None:
        """Une todas as partições de cada tabela e grava ordenado pela chave primária natural."""
        for table_name, partitions in self._table_partitions.items():
            if table_name in skip:
                continue
            t0 = time.perf_counter()
            self._drop_conflicting_relation(conn, table_name)
            quoted_table = _quote_identifier(table_name)
            parquet_list_sql = _format_parquet_list(partitions)
            order_column = _select_order_column(self._table_columns.get(table_name, ()))
            order_clause = (
                f" ORDER BY {_quote_identifier(order_column)}"
                if order_column is not None
                else ""
            )
            conn.execute(
                f"CREATE OR REPLACE TABLE {quoted_table} AS "
                f"SELECT * FROM read_parquet({parquet_list_sql}){order_clause}"
            )
            elapsed = max(time.perf_counter() - t0, 1e-9)
            table_rows = self._table_rows.get(table_name, 0)
            table_bytes = self._table_bytes.get(table_name, 0)
            LOGGER.info(
                "Tabela física '%s' materializada (%d partição(ões), %d linhas em %.3fs).",
                table_name,
                len(partitions),
                table_rows,
                elapsed,
                extra={
                    "event": "sink_table_materialized",
                    "stage": "finalization",
                    "table": table_name,
                    "partitions": len(partitions),
                    "order_by": order_column,
                    "duration_seconds": round(elapsed, 6),
                    "bytes": table_bytes,
                    "rows": table_rows,
                    "rows_per_second": round(table_rows / elapsed, 2),
                },
            )

    def _refresh_active_establishments(self, conn: Any) -> None:
        """Recria a tabela enxuta de empresas ativas sempre que estabelecimentos for recarregada.

        Filtros por UF e atividade nela custam uma fração do que custam na tabela completa.
        """
        if "estabelecimentos" not in self._ingested_tables:
            return
        conn.execute(f"DROP TABLE IF EXISTS {_ACTIVE_TABLE}")
        columns = set(self._table_columns.get("estabelecimentos", ()))
        if not columns.issuperset((*_ACTIVE_COLUMNS, "situacao_cadastral")):
            return
        start = time.perf_counter()
        conn.execute(
            f"CREATE TABLE {_ACTIVE_TABLE} AS "
            f"SELECT {', '.join(_ACTIVE_COLUMNS)} FROM estabelecimentos "
            f"WHERE situacao_cadastral = {_ACTIVE_STATUS_CODE} ORDER BY {_ACTIVE_ORDER}"
        )
        LOGGER.info(
            "Tabela '%s' criada em %.3fs.", _ACTIVE_TABLE, time.perf_counter() - start
        )

    def _refresh_name_index(self, conn: Any) -> None:
        """Recria o índice de nomes sempre que uma das tabelas que o alimentam for recarregada."""
        if self._ingested_tables.isdisjoint(NAME_SOURCES):
            return
        conn.execute(f"DROP TABLE IF EXISTS {NAME_INDEX_TABLE}")
        if self._mode == Mode.EXTERNAL_VIEWS:
            return
        available = {
            (row[0], row[1])
            for row in conn.execute(
                "SELECT table_name, column_name FROM information_schema.columns "
                "WHERE table_schema = current_schema()"
            ).fetchall()
        }
        tables = [
            table
            for table, columns in NAME_SOURCES.items()
            if {(table, column) for column in columns} <= available
        ]
        if not tables:
            return
        start = time.perf_counter()
        # Sem isto a base nacional estoura o limite de memória; o ORDER BY continua valendo.
        conn.execute("SET preserve_insertion_order = false")
        conn.execute(create_name_index_sql(tables))
        LOGGER.info(
            "Tabela '%s' criada em %.3fs.",
            NAME_INDEX_TABLE,
            time.perf_counter() - start,
        )

    def _cleanup_failed_init(
        self,
        conn: Any | None,
        spill_dir: Path,
        created_db_path: Path | None,
        *,
        owns_spill_dir: bool = True,
    ) -> None:
        """Fecha recursos parciais e remove arquivos criados por um initialize() que falhou."""
        if conn is not None:
            try:
                conn.close()
            except (self._duckdb.Error, RuntimeError, OSError):
                pass
        if owns_spill_dir and not spill_dir.is_symlink():
            shutil.rmtree(spill_dir, ignore_errors=True)
        if created_db_path is not None and not created_db_path.is_symlink():
            created_db_path.unlink(missing_ok=True)
            wal_path = Path(f"{created_db_path}.wal")
            if not wal_path.is_symlink():
                wal_path.unlink(missing_ok=True)

    def _rollback_quietly(self, conn: Any) -> None:
        """Tenta desfazer a transação ativa sem mascarar a exceção primária."""
        try:
            conn.execute("ROLLBACK")
        except (self._duckdb.Error, RuntimeError, OSError):
            pass

    def _close_connection(self, conn: Any) -> None:
        """Limpa estruturas da transação, encerra a conexão e remove o diretório de spill próprio."""
        spill_dir = self._spill_dir
        owns_spill_dir = self._owns_spill_dir
        self._conn = None
        self._spill_dir = None
        self._owns_spill_dir = False
        self._table_partitions.clear()
        self._table_columns.clear()
        self._table_rows.clear()
        self._table_bytes.clear()
        self._ingested_tables.clear()
        try:
            conn.close()
        finally:
            if spill_dir is not None and owns_spill_dir and not spill_dir.is_symlink():
                shutil.rmtree(spill_dir, ignore_errors=True)
