"""Índice de palavras de razão social e nome fantasia, para busca por nome no DuckDB."""

from typing import Final

NAME_INDEX_TABLE: Final = "indice_nomes"
NAME_SOURCES: Final[dict[str, str]] = {
    "empresas": "razao_social",
    "estabelecimentos": "nome_fantasia",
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
    """Comando que cria o índice, ordenado por palavra, a partir das tabelas informadas.

    A mesma palavra pode se repetir para um CNPJ: eliminar isso em toda a base não cabe no
    limite de memória, e a busca já ignora repetições. Só os nomes fantasia, iguais em
    milhões de filiais, são reduzidos antes.
    """
    sources = " UNION ALL ".join(
        f"SELECT unnest(list_distinct({name_words_sql(NAME_SOURCES[table])})) AS palavra, "
        f"cnpj_basico FROM (SELECT {'DISTINCT ' if table == 'estabelecimentos' else ''}"
        f"cnpj_basico, {NAME_SOURCES[table]} FROM {table} WHERE {NAME_SOURCES[table]} <> '')"
        for table in tables
    )
    return (
        f"CREATE TABLE {NAME_INDEX_TABLE} AS SELECT palavra, cnpj_basico "
        f"FROM ({sources}) ORDER BY palavra, cnpj_basico"
    )
