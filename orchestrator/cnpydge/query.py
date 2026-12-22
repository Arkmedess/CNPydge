"""Abertura do banco para consultas: somente leitura, sem acesso externo e de baixo consumo."""

from pathlib import Path
from typing import Any

from cnpydge.sinks.duckdb_sink import _load_duckdb

DEFAULT_QUERY_MEMORY_LIMIT = "512MB"


def open_readonly(
    database_path: str | Path,
    *,
    memory_limit: str = DEFAULT_QUERY_MEMORY_LIMIT,
    threads: int = 1,
) -> Any:
    """Abre o .duckdb sem permitir escrita, leitura de outros arquivos ou mudança de configuração.

    Não há usuários no DuckDB: quem autoriza o acesso é a aplicação que chama esta função.
    Passe valores de usuário sempre como parâmetros (`?`), nunca concatenados no SQL.
    """
    path = Path(database_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Banco DuckDB não encontrado: '{path}'.")
    return _load_duckdb().connect(
        str(path),
        read_only=True,
        config={
            "enable_external_access": False,
            "autoinstall_known_extensions": False,
            "autoload_known_extensions": False,
            "memory_limit": memory_limit,
            "threads": threads,
            "lock_configuration": True,
        },
    )
