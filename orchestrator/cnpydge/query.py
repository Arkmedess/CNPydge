"""Abertura do banco para consultas: somente leitura, sem acesso externo e de baixo consumo."""

from pathlib import Path
from typing import Any

from cnpydge.sinks.duckdb_sink import _load_duckdb
from cnpydge.sinks.name_index import NAME_INDEX_TABLE, name_words_sql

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


def search_by_name(
    conn: Any, text: str, *, limit: int = 50
) -> list[tuple[str, str, str]]:
    """Busca empresas com um nome (razão social ou fantasia) que contém todas as palavras.

    Ignora acentos, maiúsculas, números soltos e palavras muito comuns, como LTDA. A última
    palavra vale também como começo de palavra: "PADAR" encontra "PADARIA".

    Returns:
        Até `limit` trios (cnpj_basico, cnpj_ordem, razao_social), uma linha por empresa.
        `cnpj_ordem` vazio indica que a razão social combinou, e esses vêm primeiro; senão,
        é o estabelecimento cujo nome fantasia combinou.
    """
    if limit < 1:
        raise ValueError("limit deve ser maior ou igual a 1.")
    words: list[str] = conn.execute(
        f"SELECT {name_words_sql('?::VARCHAR')}", [text]
    ).fetchone()[0]
    if not words:
        return []
    *whole, prefix = words
    exact = f"SELECT cnpj_basico, cnpj_ordem FROM {NAME_INDEX_TABLE} WHERE palavra = ?"
    starts = f"SELECT cnpj_basico, cnpj_ordem FROM {NAME_INDEX_TABLE} WHERE palavra >= ? AND palavra < ?"
    matches = " INTERSECT ".join([starts, *[exact] * len(whole)])
    # As palavras do índice só têm 0-9 e A-Z, então "[" vem logo depois de todas elas.
    found = conn.execute(
        f"SELECT cnpj_basico, min(cnpj_ordem) AS ordem FROM ({matches}) "
        "GROUP BY cnpj_basico ORDER BY ordem, cnpj_basico LIMIT ?",
        [prefix, f"{prefix}[", *whole, limit],
    ).fetchall()
    if not found:
        return []
    # Lista literal, e não subconsulta: só assim o DuckDB pula os blocos sem esses CNPJs.
    placeholders = ", ".join("?" * len(found))
    company_names = dict(
        conn.execute(
            "SELECT cnpj_basico, max(razao_social) FROM empresas "
            f"WHERE cnpj_basico IN ({placeholders}) GROUP BY cnpj_basico",
            [cnpj for cnpj, _ in found],
        ).fetchall()
    )
    return [(cnpj, branch, company_names.get(cnpj, "")) for cnpj, branch in found]
