"""Comparação entre meses: aplicar as mudanças ao mês antigo reproduz o mês novo."""

import json
import random
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from cnpydge import _core
from cnpydge.changes import compare_months
from cnpydge.query import open_company_store

type Company = dict[str, Any]
type Base = dict[str, Company]

SCHEMAS = {
    "empresas": {"razao_social": pa.string(), "capital_social": pa.float64()},
    "estabelecimentos": {"cnpj_ordem": pa.string(), "uf": pa.string()},
    "socios": {
        "nome_socio": pa.string(),
        "cpf_cnpj_socio": pa.string(),
        "qualificacao_socio": pa.uint16(),
    },
    "simples": {"opcao_mei": pa.string()},
}


def _company(name: str = "SOL", **extra: Any) -> Company:
    company = {
        "razao_social": name,
        "capital_social": 10.0,
        "estabelecimentos": [{"cnpj_ordem": "0001", "uf": "SP"}],
        "socios": [],
    }
    return company | extra


def _partner(name: str, role: int = 49) -> dict[str, Any]:
    return {
        "nome_socio": name,
        "cpf_cnpj_socio": "***456789**",
        "qualificacao_socio": role,
    }


def _write(folder: Path, base: Base, extra_column: str | None = None) -> Path:
    """Grava o arquivo de fichas de um mês a partir de empresas em memória."""
    folder.mkdir()
    rows: dict[str, list[dict[str, Any]]] = {name: [] for name in SCHEMAS}
    for cnpj, company in base.items():
        main = {k: v for k, v in company.items() if not isinstance(v, (list, dict))}
        rows["empresas"].append(main | {"cnpj_basico": cnpj})
        for table in ("estabelecimentos", "socios"):
            rows[table] += [row | {"cnpj_basico": cnpj} for row in company[table]]
        if "simples" in company:
            rows["simples"].append(company["simples"] | {"cnpj_basico": cnpj})
    sources = {}
    for name, columns in SCHEMAS.items():
        columns = {"cnpj_basico": pa.string()} | columns
        if extra_column and name == "empresas":
            columns[extra_column] = pa.string()
            rows[name] = [row | {extra_column: "X"} for row in rows[name]]
        path = folder / f"{name}.parquet"
        pq.write_table(pa.Table.from_pylist(rows[name], pa.schema(columns)), path)
        sources[name] = [str(path)]
    _core.write_company_store(str(folder / "fichas.bin"), **sources)
    return folder


def _changes(path: Path) -> list[tuple[Any, ...]]:
    return duckdb.sql(
        "SELECT cnpj_basico, tabela, chave, tipo, campo, antes, depois "
        f"FROM '{path}' ORDER BY ALL"
    ).fetchall()


def _compare(tmp_path: Path, old: Base, new: Base) -> list[tuple[Any, ...]]:
    target = tmp_path / "mudancas.parquet"
    compare_months(
        _write(tmp_path / "antigo", old), _write(tmp_path / "novo", new), target
    )
    return _changes(target)


def test_meses_iguais_nao_tem_mudancas(tmp_path: Path) -> None:
    base = {"00000001": _company(socios=[_partner("ANA"), _partner("BIA")])}
    reordered = {"00000001": _company(socios=[_partner("BIA"), _partner("ANA")])}
    assert _compare(tmp_path, base, reordered) == []


def test_mostra_so_o_campo_que_mudou(tmp_path: Path) -> None:
    old = {"00000001": _company(), "00000002": _company("IGUAL")}
    new = {
        "00000001": _company(capital_social=50.0, socios=[_partner("ANA")]),
        "00000002": _company("IGUAL"),
    }
    assert _compare(tmp_path, old, new) == [
        ("00000001", "empresas", "", "alterado", "capital_social", "10", "50"),
        (
            "00000001",
            "socios",
            "ANA|***456789**",
            "incluido",
            None,
            None,
            json.dumps(_partner("ANA"), separators=(",", ":")),
        ),
    ]


def test_campo_vazio_vira_nulo_e_empresa_removida_guarda_a_ficha(
    tmp_path: Path,
) -> None:
    old = {
        "00000001": _company(simples={"opcao_mei": "S"}),
        "00000009": _company("FIM"),
    }
    new = {
        "00000001": _company(
            simples={"opcao_mei": "S"}, estabelecimentos=[{"cnpj_ordem": "0001"}]
        ),
        "A0000001": _company("NOVA"),
    }
    first, removed, added = _compare(tmp_path, old, new)
    assert first == (
        "00000001",
        "estabelecimentos",
        "0001",
        "alterado",
        "uf",
        '"SP"',
        None,
    )
    assert removed[:5] == ("00000009", "empresas", "", "removido", None)
    assert json.loads(removed[5])["estabelecimentos"][0]["uf"] == "SP"
    assert added[:5] == ("A0000001", "empresas", "", "incluido", None)
    assert json.loads(added[6])["razao_social"] == "NOVA"


def test_coluna_nova_no_motor_nao_conta_como_mudanca(tmp_path: Path) -> None:
    base = {"00000001": _company(), "00000002": _company(capital_social=1.0)}
    changed = base | {"00000002": _company(capital_social=2.0)}
    old = _write(tmp_path / "antigo", base)
    new = _write(tmp_path / "novo", changed, extra_column="coluna_nova")
    compare_months(old, new, tmp_path / "m.parquet")
    assert [row[:5] for row in _changes(tmp_path / "m.parquet")] == [
        ("00000002", "empresas", "", "alterado", "capital_social")
    ]


def _random_company(rng: random.Random) -> Company:
    company = _company(
        rng.choice(["SOL", 'LUA "X"', "MAR"]),
        capital_social=float(rng.randrange(3)),
        estabelecimentos=[
            {"cnpj_ordem": f"{n:04d}", "uf": rng.choice(["SP", "RJ"])}
            for n in range(1, rng.randint(1, 4) + 1)
        ],
        # Nomes repetidos de propósito: a Receita não dá identificador ao sócio.
        socios=[
            _partner(rng.choice(["ANA", "BIA"]), rng.choice([5, 49]))
            for _ in range(rng.randrange(4))
        ],
    )
    if rng.random() < 0.5:
        company["simples"] = {"opcao_mei": rng.choice("SN")}
    return company


def _normalized(ficha: Company) -> Company:
    lists = {
        table: sorted(json.dumps(row, sort_keys=True) for row in ficha[table])
        for table in ("estabelecimentos", "socios")
    }
    return ficha | lists


def _key(table: str, row: dict[str, Any]) -> str:
    if table == "estabelecimentos":
        return row["cnpj_ordem"]
    return f"{row['nome_socio']}|{row['cpf_cnpj_socio']}"


def _apply(ficha: Company, change: tuple[Any, ...]) -> None:
    """Aplica uma mudança de campo ou de linha à ficha do mês antigo."""
    _, table, key, kind, field, before, after = change
    old, new = (json.loads(v) if v is not None else None for v in (before, after))
    if table == "empresas":
        rows = [ficha]
    elif table == "simples":
        if kind == "incluido":
            ficha["simples"] = new
            return
        if kind == "removido":
            assert ficha.pop("simples") == old
            return
        rows = [ficha["simples"]]
    elif kind == "incluido":
        ficha[table].append(new)
        return
    elif kind == "removido":
        ficha[table].remove(old)
        return
    else:
        rows = [row for row in ficha[table] if _key(table, row) == key]
    row = next(row for row in rows if row.get(field) == old)
    row[field] = new
    if new is None:
        del row[field]


@pytest.mark.parametrize("seed", range(6))
def test_aplicar_as_mudancas_reproduz_o_mes_novo(tmp_path: Path, seed: int) -> None:
    rng = random.Random(seed)
    # Mais de um bloco de 16 KB e mais de uma faixa de comparação.
    keys = [f"{rng.randrange(10**8):08d}" for _ in range(3000)]
    old = {key: _random_company(rng) for key in keys if rng.random() < 0.9}
    new = {
        key: old[key] if key in old and rng.random() < 0.7 else _random_company(rng)
        for key in keys
        if rng.random() < 0.9
    }
    target = tmp_path / "m.parquet"
    summary = compare_months(
        _write(tmp_path / "antigo", old), _write(tmp_path / "novo", new), target
    )

    before = open_company_store(tmp_path / "antigo" / "fichas.bin")
    after = open_company_store(tmp_path / "novo" / "fichas.bin")
    result = {key: json.loads(before.get(key) or b"") for key in old}
    changes = _changes(target)
    for change in changes:
        cnpj, table, _, kind, *_ = change
        if table == "empresas" and kind == "removido":
            assert result.pop(cnpj) == json.loads(change[5])
        elif table == "empresas" and kind == "incluido":
            result[cnpj] = json.loads(change[6])
        else:
            _apply(result[cnpj], change)

    assert len(changes) > 100
    assert {k: _normalized(v) for k, v in result.items()} == {
        key: _normalized(json.loads(after.get(key) or b"")) for key in new
    }
    added = len(new.keys() - old.keys())
    removed = len(old.keys() - new.keys())
    counts = summary["tabelas"]["empresas"]
    assert (counts["incluido"], counts["removido"]) == (added, removed)
    listed = sum(c for table in summary["tabelas"].values() for c in table.values())
    distinct = {change[:4] for change in changes}
    assert listed >= len(distinct) > 0


def test_arquivo_ausente_danificado_ou_link_e_recusado(tmp_path: Path) -> None:
    good = _write(tmp_path / "antigo", {"00000001": _company()})
    with pytest.raises(FileNotFoundError):
        compare_months(tmp_path, good, tmp_path / "m.parquet")
    bad = tmp_path / "ruim"
    bad.mkdir()
    (bad / "fichas.bin").write_bytes(b"lixo" * 50)
    with pytest.raises(RuntimeError, match="inválido"):
        compare_months(bad, good, tmp_path / "m.parquet")
    victim = tmp_path / "importante.txt"
    victim.write_text("x", encoding="utf-8")
    (tmp_path / "link.parquet").symlink_to(victim)
    with pytest.raises(ValueError, match="link simbólico"):
        compare_months(good, good, tmp_path / "link.parquet")
    assert victim.read_text(encoding="utf-8") == "x"
    assert not list(tmp_path.glob("*.tmp"))
