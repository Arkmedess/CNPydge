"""Índice de palavras de razão social e nome fantasia, para busca por nome no DuckDB."""

from typing import Final

NAME_INDEX_TABLE: Final = "indice_nomes"
# Colunas exigidas de cada tabela que alimenta o índice.
NAME_SOURCES: Final[dict[str, tuple[str, ...]]] = {
    "empresas": ("cnpj_basico", "razao_social"),
    "estabelecimentos": ("cnpj_basico", "cnpj_ordem", "nome_fantasia"),
}
# Nomes de cada tabela; `cnpj_ordem` vazio marca a razão social. Filiais com o mesmo nome
# fantasia viram uma só linha.
_NAMES_SQL: Final[dict[str, str]] = {
    "empresas": (
        "SELECT cnpj_basico, '' AS cnpj_ordem, razao_social AS nome "
        "FROM empresas WHERE razao_social <> ''"
    ),
    "estabelecimentos": (
        "SELECT cnpj_basico, min(cnpj_ordem) AS cnpj_ordem, nome_fantasia AS nome "
        "FROM estabelecimentos WHERE nome_fantasia <> '' GROUP BY cnpj_basico, nome_fantasia"
    ),
}
# Palavras presentes em milhões de nomes: ocupam espaço e não ajudam a distinguir empresas.
_IGNORED_WORDS: Final = (
    "DE",
    "DA",
    "DO",
    "DAS",
    "DOS",
    "EM",
    "LTDA",
    "ME",
    "EPP",
    "EIRELI",
    "SA",
    "CIA",
)


def name_words_sql(expression: str) -> str:
    """Expressão SQL que separa um nome em palavras; vale para o índice e para a busca.

    Palavras só de números ficam fora: nomes de MEI trazem documentos.
    """
    ignored = ", ".join(f"'{word}'" for word in _IGNORED_WORDS)
    return (
        "list_filter("
        f"string_split_regex(upper(strip_accents({expression})), '[^0-9A-Z]+'), "
        f"lambda w: length(w) > 1 AND w NOT IN ({ignored}) "
        "AND regexp_matches(w, '[A-Z]'))"
    )


def create_name_index_sql(tables: list[str]) -> str:
    """Comando que cria o índice, ordenado por palavra, a partir das tabelas informadas."""
    names = " UNION ALL ".join(_NAMES_SQL[table] for table in tables)
    return (
        f"CREATE TABLE {NAME_INDEX_TABLE} AS "
        f"SELECT unnest(list_distinct({name_words_sql('nome')})) AS palavra, "
        f"cnpj_basico, cnpj_ordem FROM ({names}) ORDER BY palavra, cnpj_basico"
    )
