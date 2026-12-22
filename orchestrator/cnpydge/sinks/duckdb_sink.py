"""Conector analítico DuckDB implementando o contrato abstrato DataSink."""

from __future__ import annotations

import importlib
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from enum import StrEnum
from pathlib import Path
from typing import Any, Final

from cnpydge.logging import get_logger
from cnpydge.sinks.base_sink import DataSink

LOGGER = get_logger("cnpydge.sinks.duckdb")

_INDEX_CANDIDATE_COLUMNS: Final[tuple[str, ...]] = ("cnpj_basico", "codigo")


class Mode(StrEnum):
    """Modo de materialização das partições Parquet no banco DuckDB."""

    EXTERNAL_VIEWS = "external_views"
    PHYSICAL_TABLES = "physical_tables"


DuckDbSinkMode = Mode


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
    if dest_path.is_dir() or dest_path.suffix == "":
        return dest_path / default_filename
    return dest_path


class DuckDbSink(DataSink):
    """Adaptador analítico DuckDB com suporte a views externas zero-copy e tabelas físicas."""

    Mode = Mode

    def __init__(
        self,
        mode: Mode | str = Mode.EXTERNAL_VIEWS,
        database_filename: str = "cnpj.duckdb",
    ) -> None:
        """Inicializa o conector validando a disponibilidade da dependência opcional duckdb."""
        self._duckdb: Any = _load_duckdb()
        self._mode: Mode = Mode(mode)
        self._database_filename: str = database_filename
        self._lock: threading.RLock = threading.RLock()
        self._db_path: Path | None = None
        self._conn: Any | None = None
        self._table_partitions: dict[str, list[Path]] = {}
        self._ingested_tables: set[str] = set()

    @property
    def mode(self) -> Mode:
        """Retorna o modo ativo de materialização no DuckDB."""
        return self._mode

    @property
    def database_path(self) -> Path | None:
        """Retorna o caminho resolvido do arquivo .duckdb após initialize()."""
        return self._db_path

    def initialize(self, destination: str | Path, **kwargs: Any) -> None:
        """Abre a conexão com o banco DuckDB e inicia transação atômica de carga."""
        with self._lock:
            if self._conn is not None:
                self.rollback()
            if "mode" in kwargs and kwargs["mode"] is not None:
                self._mode = Mode(kwargs["mode"])

            db_path = _resolve_database_path(destination, self._database_filename)
            db_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                conn = self._duckdb.connect(str(db_path))
                conn.execute("BEGIN TRANSACTION")
            except (self._duckdb.Error, RuntimeError, OSError) as exc:
                raise RuntimeError(
                    f"Não foi possível adquirir lock ou abrir o banco DuckDB em '{db_path}': {exc}"
                ) from exc

            self._db_path = db_path
            self._conn = conn
            self._table_partitions.clear()
            self._ingested_tables.clear()
            LOGGER.info(
                "DuckDbSink inicializado em '%s' (modo=%s).",
                db_path,
                self._mode.value,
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
            is_first_partition = table_name not in self._ingested_tables
            partitions.append(resolved_parquet)

            if is_first_partition:
                self._drop_conflicting_relation(conn, table_name)
                self._ingested_tables.add(table_name)

            if self._mode == Mode.EXTERNAL_VIEWS:
                parquet_list_sql = _format_parquet_list(partitions)
                conn.execute(
                    f"CREATE OR REPLACE VIEW {quoted_table} AS "
                    f"SELECT * FROM read_parquet({parquet_list_sql})"
                )
                return

            single_parquet_sql = _format_parquet_list([resolved_parquet])
            if is_first_partition:
                conn.execute(
                    f"CREATE OR REPLACE TABLE {quoted_table} AS "
                    f"SELECT * FROM read_parquet({single_parquet_sql})"
                )
            else:
                conn.execute(
                    f"INSERT INTO {quoted_table} "
                    f"SELECT * FROM read_parquet({single_parquet_sql})"
                )

    def finalize(self, catalog_manifest: Any) -> None:
        """Cria índices nas tabelas físicas, confirma a transação e fecha o banco."""
        del catalog_manifest
        with self._lock:
            conn = self._require_connection()
            try:
                with self._translating_errors("finalizar a carga"):
                    if self._mode == Mode.PHYSICAL_TABLES:
                        self._create_physical_indexes(conn)
                    conn.execute("COMMIT")
                LOGGER.info(
                    "DuckDbSink finalizado com sucesso em '%s' (%d tabela(s)).",
                    self._db_path,
                    len(self._ingested_tables),
                )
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
        if self._mode == Mode.PHYSICAL_TABLES and existing_type == "VIEW":
            conn.execute(f"DROP VIEW {quoted_table}")
        elif self._mode == Mode.EXTERNAL_VIEWS and existing_type == "BASE TABLE":
            conn.execute(f"DROP TABLE {quoted_table}")

    def _create_physical_indexes(self, conn: Any) -> None:
        """Cria índices nas colunas-chave canônicas das tabelas físicas materializadas."""
        for table_name in sorted(self._ingested_tables):
            columns = {
                str(row[0])
                for row in conn.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_schema = current_schema() AND table_name = ?",
                    [table_name],
                ).fetchall()
            }
            key_column = next(
                (col for col in _INDEX_CANDIDATE_COLUMNS if col in columns),
                None,
            )
            if key_column is None:
                continue
            index_ident = _quote_identifier(f"idx_{table_name}_{key_column}")
            table_ident = _quote_identifier(table_name)
            column_ident = _quote_identifier(key_column)
            conn.execute(
                f"CREATE INDEX {index_ident} ON {table_ident} ({column_ident})"
            )

    def _close_connection(self, conn: Any) -> None:
        """Limpa estruturas da transação e encerra graciosamente a conexão DuckDB."""
        self._conn = None
        self._table_partitions.clear()
        self._ingested_tables.clear()
        conn.close()
