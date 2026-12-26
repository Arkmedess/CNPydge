"""Abertura do banco para consultas: somente leitura, sem acesso externo e de baixo consumo."""

import json
from pathlib import Path
from typing import Any

from cnpydge import _core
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


def open_company_store(store_path: str | Path) -> _core.CompanyStore:
    """Abre o arquivo de fichas (`fichas.bin`) gerado no modo `serving`.

    `get(cnpj_basico)` devolve a ficha em JSON, pronta para responder, ou `None`. Uma única
    instância atende várias threads.
    """
    path = Path(store_path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"Arquivo de fichas não encontrado: '{path}'.")
    return _core.CompanyStore(str(path))


def _company_name(store: _core.CompanyStore, cnpj_basico: str) -> str:
    record = store.get(cnpj_basico)
    return "" if record is None else json.loads(record).get("razao_social", "")


def search_by_name(
    conn: Any,
    text: str,
    *,
    limit: int = 50,
    store: _core.CompanyStore | None = None,
) -> list[tuple[str, str, str]]:
    """Busca empresas com um nome (razão social ou fantasia) que contém todas as palavras.

    Ignora acentos, maiúsculas, números soltos e palavras muito comuns, como LTDA. A última
    palavra vale também como começo de palavra: "PADAR" encontra "PADARIA".

    No modo `serving`, passe `store`: as razões sociais vêm do arquivo de fichas.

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
    if store is not None:
        return [(cnpj, branch, _company_name(store, cnpj)) for cnpj, branch in found]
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
