"""Base de consulta: busca e resumo no DuckDB, e a ficha de cada empresa em arquivo próprio.

O banco guarda só o que serve para filtrar e pesquisar empresas ativas. A ficha completa de
qualquer empresa, ativa ou não, sai do arquivo de fichas em uma única leitura.
"""

from typing import Final

SEARCH_TABLE: Final = "busca"
SUMMARY_TABLE: Final = "resumo"
COMPANY_STORE_FILE: Final = "fichas.bin"
_ACTIVE: Final = "situacao_cadastral = 2"
STORE_TABLES: Final = ("empresas", "estabelecimentos", "socios", "simples")


def active_sources_sql(sources: dict[str, str]) -> list[str]:
    """Comandos que criam, só para a montagem, as tabelas temporárias de empresas ativas."""
    estabelecimentos = f"""
        CREATE OR REPLACE TEMP TABLE estabelecimentos AS
        SELECT cnpj_basico, cnpj_ordem, cnpj_dv, matriz_filial, nome_fantasia,
            data_inicio_atividade, cnae_fiscal_principal, bairro, uf, municipio,
            ddd_1, telefone_1, coalesce(correio_eletronico <> '', false) AS tem_email
        FROM {sources["estabelecimentos"]} WHERE {_ACTIVE}
    """
    empresas = f"""
        CREATE OR REPLACE TEMP TABLE empresas AS
        SELECT cnpj_basico, razao_social, natureza_juridica, capital_social, porte
        FROM {sources["empresas"]} SEMI JOIN estabelecimentos USING (cnpj_basico)
    """
    simples = f"""
        CREATE OR REPLACE TEMP TABLE simples AS
        SELECT cnpj_basico, opcao_simples = 'S' AS simples, opcao_mei = 'S' AS mei
        FROM {sources["simples"]} SEMI JOIN estabelecimentos USING (cnpj_basico)
        WHERE opcao_simples = 'S' OR opcao_mei = 'S'
    """
    return [estabelecimentos, empresas, _REMOVE_REPEATED_COMPANIES_SQL, simples]


# A Receita publica empresa repetida (08314885 em 2026-12), o que duplicaria linhas na busca.
_REMOVE_REPEATED_COMPANIES_SQL: Final = """
DELETE FROM empresas WHERE rowid IN (
    SELECT rowid FROM empresas
    SEMI JOIN (
        SELECT cnpj_basico FROM empresas GROUP BY cnpj_basico HAVING count(*) > 1
    ) USING (cnpj_basico)
    QUALIFY row_number() OVER (
        PARTITION BY cnpj_basico ORDER BY length(razao_social) DESC, rowid
    ) > 1
)
"""

# `telefone_empresas` conta quantas empresas usam o mesmo telefone: números altos costumam
# ser de escritórios de contabilidade.
CREATE_SEARCH_SQL: Final = f"""
CREATE TABLE {SEARCH_TABLE} AS
WITH telefones AS (
    SELECT ddd_1, telefone_1, count(DISTINCT cnpj_basico) AS empresas
    FROM estabelecimentos WHERE telefone_1 <> ''
    GROUP BY ddd_1, telefone_1 HAVING count(DISTINCT cnpj_basico) > 1
)
SELECT
    e.uf, e.cnae_fiscal_principal, e.municipio, e.cnpj_basico, e.cnpj_ordem, e.cnpj_dv,
    e.bairro, e.matriz_filial, e.data_inicio_atividade,
    m.porte, m.natureza_juridica, m.capital_social,
    coalesce(s.simples, false) AS simples,
    coalesce(s.mei, false) AS mei,
    coalesce(e.telefone_1 <> '', false) AS tem_telefone,
    e.tem_email,
    CASE WHEN e.telefone_1 <> '' THEN coalesce(t.empresas, 1) ELSE 0 END::UINTEGER
        AS telefone_empresas
FROM estabelecimentos e
LEFT JOIN empresas m USING (cnpj_basico)
LEFT JOIN simples s USING (cnpj_basico)
LEFT JOIN telefones t
    ON t.ddd_1 IS NOT DISTINCT FROM e.ddd_1 AND t.telefone_1 = e.telefone_1
ORDER BY e.uf, e.cnae_fiscal_principal, e.municipio, e.cnpj_basico
"""

CREATE_SUMMARY_SQL: Final = f"""
CREATE TABLE {SUMMARY_TABLE} AS
SELECT
    uf, municipio, cnae_fiscal_principal, porte, mei,
    (data_inicio_atividade // 10000)::USMALLINT AS ano_inicio,
    count(*)::UINTEGER AS estabelecimentos,
    count(*) FILTER (tem_telefone)::UINTEGER AS com_telefone,
    count(*) FILTER (tem_email)::UINTEGER AS com_email
FROM {SEARCH_TABLE}
GROUP BY ALL ORDER BY uf, cnae_fiscal_principal, municipio
"""
