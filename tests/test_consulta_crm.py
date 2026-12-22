"""Tabela enxuta de empresas ativas e abertura somente leitura para consultas do CRM."""

from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from cnpydge.query import open_readonly
from cnpydge.sinks import DuckDbSink, Mode


def _write_estabelecimentos(path: Path, situacoes: list[int]) -> int:
    total = len(situacoes)
    pq.write_table(
        pa.table(
            {
                "cnpj_basico": [f"{i:08d}" for i in range(total)],
                "cnpj_ordem": ["0001"] * total,
                "cnpj_dv": ["00"] * total,
                "nome_fantasia": [f"Loja {i}" for i in range(total)],
                "situacao_cadastral": pa.array(situacoes, type=pa.uint8()),
                "cnae_fiscal_principal": [4781400] * total,
                "uf": ["SP"] * total,
                "municipio": [7107] * total,
            }
        ),
        path,
    )
    return total


def _load(
    tmp_path: Path, situacoes: list[int], mode: Mode = Mode.PHYSICAL_TABLES
) -> Path:
    parquet = tmp_path / "estabelecimentos0.parquet"
    rows = _write_estabelecimentos(parquet, situacoes)
    sink = DuckDbSink(mode=mode)
    sink.initialize(tmp_path)
    sink.consume_partition("estabelecimentos", parquet, rows)
    sink.finalize(None)
    return tmp_path / "cnpj.duckdb"


def _tables(db: Path) -> set[str]:
    with duckdb.connect(str(db), read_only=True) as conn:
        return {row[0] for row in conn.execute("SHOW TABLES").fetchall()}


def test_tabela_de_ativas_contem_so_situacao_2_e_acompanha_a_nova_carga(
    tmp_path: Path,
) -> None:
    db = _load(tmp_path, [2, 8, 2])
    with duckdb.connect(str(db), read_only=True) as conn:
        assert conn.execute(
            "SELECT count(*) FROM estabelecimentos_ativos"
        ).fetchone() == (2,)

    _load(tmp_path, [8, 8, 2])
    with duckdb.connect(str(db), read_only=True) as conn:
        assert conn.execute(
            "SELECT count(*) FROM estabelecimentos_ativos"
        ).fetchone() == (1,)


def test_modo_views_remove_tabela_de_ativas_desatualizada(tmp_path: Path) -> None:
    db = _load(tmp_path, [2])
    _load(tmp_path, [8], mode=Mode.EXTERNAL_VIEWS)
    assert "estabelecimentos_ativos" not in _tables(db)


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM read_csv('{secret}')",
        "SELECT * FROM '{secret}'",
        "COPY estabelecimentos TO '{secret}.out'",
        "ATTACH '{secret}.duckdb' AS outro",
        "DELETE FROM estabelecimentos",
        "CREATE TABLE invasor (x INTEGER)",
        "SET enable_external_access = true",
        "SET memory_limit = '64GB'",
        "INSTALL httpfs",
    ],
)
def test_conexao_de_consulta_recusa_escrita_e_acesso_externo(
    tmp_path: Path, sql: str
) -> None:
    db = _load(tmp_path, [2])
    secret = tmp_path / "segredo.csv"
    secret.write_text("a\n1\n", encoding="utf-8")
    with open_readonly(db) as conn, pytest.raises(duckdb.Error):
        conn.execute(sql.format(secret=secret.as_posix())).fetchall()


def test_conexao_de_consulta_usa_uma_thread_e_consulta_por_parametro(
    tmp_path: Path,
) -> None:
    db = _load(tmp_path, [2, 2])
    with open_readonly(db) as conn:
        assert conn.execute("SELECT current_setting('threads')").fetchone() == (1,)
        row = conn.execute(
            "SELECT nome_fantasia FROM estabelecimentos WHERE cnpj_basico = ?",
            ["00000001"],
        ).fetchone()
    assert row == ("Loja 1",)


def test_conexao_de_consulta_nao_cria_banco_ausente(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        open_readonly(tmp_path / "nao_existe.duckdb")
    assert not (tmp_path / "nao_existe.duckdb").exists()
