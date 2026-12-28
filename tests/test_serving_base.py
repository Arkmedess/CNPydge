"""Base de consulta: busca, resumo e índice no banco; ficha completa em arquivo próprio."""

import json
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from cnpydge.query import open_company_store, open_readonly, search_by_name
from cnpydge.sinks import DuckDbSink, Mode

# (cnpj_basico, ordem, situacao, uf, telefone, fantasia)
ESTABELECIMENTOS = [
    ("00000001", "0002", 8, "SP", "", "FILIAL FECHADA"),
    ("00000001", "0001", 2, "SP", "33334444", "PADARIA SOL"),
    ("00000004", "0001", 2, "RJ", None, ""),
    ("00000003", "0001", 8, "RJ", "99998888", "BAIXADA"),
    ("00000002", "0001", 2, "SP", "33334444", ""),
]


def _tables() -> dict[str, pa.Table]:
    base, ordem, situacao, uf, telefone, fantasia = zip(*ESTABELECIMENTOS, strict=True)
    total = len(ESTABELECIMENTOS)
    empresas = ["00000001", "00000002", "00000002", "00000003", "00000004"]
    return {
        "estabelecimentos": pa.table(
            {
                "cnpj_basico": base,
                "cnpj_ordem": ordem,
                "cnpj_dv": ["00"] * total,
                "matriz_filial": pa.array([1] * total, type=pa.uint8()),
                "nome_fantasia": fantasia,
                "situacao_cadastral": pa.array(situacao, type=pa.uint8()),
                "data_inicio_atividade": pa.array([20260110] * total, type=pa.uint32()),
                "cnae_fiscal_principal": pa.array([4721102] * total, type=pa.uint32()),
                "bairro": ["CENTRO"] * total,
                "uf": uf,
                "municipio": pa.array([7107] * total, type=pa.uint16()),
                "ddd_1": ["11"] * total,
                "telefone_1": pa.array(telefone, type=pa.string()),
                "correio_eletronico": ["a@b.com"] * total,
            }
        ),
        "empresas": pa.table(
            {
                "cnpj_basico": empresas,
                "razao_social": ["SOL LTDA", "", "LUA LTDA", "VELHA LTDA", "MAR LTDA"],
                "natureza_juridica": pa.array([2062] * 5, type=pa.uint16()),
                "capital_social": [1000.0] * 5,
                "porte": pa.array([1] * 5, type=pa.uint8()),
            }
        ),
        "socios": pa.table(
            {"cnpj_basico": ["00000001", "00000003"], "nome_socio": ["ANA", "BIA"]}
        ),
        "simples": pa.table(
            {
                "cnpj_basico": ["00000002", "00000003"],
                "opcao_simples": ["S", "N"],
                "opcao_mei": ["S", "N"],
            }
        ),
        "cnaes": pa.table({"codigo": [4721102], "descricao": ["Padaria"]}),
    }


def _load(tmp_path: Path, mode: Mode = Mode.SERVING, without: str = "") -> Path:
    sink = DuckDbSink(mode=mode)
    sink.initialize(tmp_path)
    for name, table in _tables().items():
        if name == without:
            continue
        parquet = tmp_path / f"{name}0.parquet"
        pq.write_table(table, parquet)
        sink.consume_partition(name, parquet, table.num_rows)
    sink.finalize(None)
    return tmp_path / "cnpj.duckdb"


def test_banco_so_guarda_o_que_serve_para_pesquisar(tmp_path: Path) -> None:
    db = _load(tmp_path)
    with duckdb.connect(str(db), read_only=True) as conn:
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
    assert tables == {"busca", "resumo", "indice_nomes", "cnaes"}
    assert not (tmp_path / "cnpj.duckdb.tmp").exists()


def test_ficha_existe_para_empresa_ativa_e_inativa(tmp_path: Path) -> None:
    _load(tmp_path)
    store = open_company_store(tmp_path / "fichas.bin")
    assert len(store) == 4

    sol = json.loads(store.get("00000001") or b"")
    assert sol["razao_social"] == "SOL LTDA"
    assert [e["cnpj_ordem"] for e in sol["estabelecimentos"]] == ["0001", "0002"]
    assert sol["socios"] == [{"nome_socio": "ANA"}]
    assert "simples" not in sol

    lua = json.loads(store.get("00000002") or b"")
    assert (lua["razao_social"], lua["simples"]["opcao_mei"]) == ("LUA LTDA", "S")
    assert json.loads(store.get("00000003") or b"")["razao_social"] == "VELHA LTDA"
    assert store.get("99999999") is None


def test_busca_tem_uma_linha_por_estabelecimento_ativo(tmp_path: Path) -> None:
    db = _load(tmp_path)
    store = open_company_store(tmp_path / "fichas.bin")
    with open_readonly(db) as conn:
        rows = conn.execute(
            "SELECT cnpj_basico, mei, tem_telefone, telefone_empresas "
            "FROM busca ORDER BY cnpj_basico"
        ).fetchall()
        assert rows == [
            ("00000001", False, True, 2),
            ("00000002", True, True, 2),
            ("00000004", False, False, 0),
        ]
        assert conn.execute(
            "SELECT uf, sum(estabelecimentos), sum(com_telefone) FROM resumo "
            "WHERE ano_inicio = 2026 GROUP BY uf ORDER BY uf"
        ).fetchall() == [("RJ", 1, 0), ("SP", 2, 2)]
        assert search_by_name(conn, "lua", store=store) == [
            ("00000002", "", "LUA LTDA")
        ]
        assert search_by_name(conn, "velha", store=store) == []


def test_carga_sem_uma_das_tabelas_exigidas_e_recusada(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="simples"):
        _load(tmp_path, without="simples")


@pytest.mark.parametrize("previous", list(Mode))
def test_recarga_substitui_a_base_de_qualquer_modo(
    tmp_path: Path, previous: Mode
) -> None:
    _load(tmp_path, previous)
    db = _load(tmp_path)
    with duckdb.connect(str(db), read_only=True) as conn:
        assert conn.execute("SELECT count(*) FROM busca").fetchone() == (3,)
        tables = {row[0] for row in conn.execute("SHOW TABLES").fetchall()}
    assert "empresas" not in tables


def test_arquivo_de_fichas_ausente_ou_invalido_e_recusado(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        open_company_store(tmp_path / "fichas.bin")
    (tmp_path / "fichas.bin").write_bytes(b"lixo")
    with pytest.raises(RuntimeError, match="inválido"):
        open_company_store(tmp_path / "fichas.bin")
