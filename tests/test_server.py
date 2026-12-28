"""API de consulta: só leitura, com paginação por cursor e troca de mês sem reiniciar."""

from pathlib import Path
from typing import Any

import pytest
from cnpydge import server
from cnpydge.server import create_app, serve
from fastapi.testclient import TestClient

from tests.test_serving_base import _load


@pytest.fixture
def published(tmp_path: Path) -> Path:
    month = tmp_path / "2026-12"
    month.mkdir()
    _load(month)
    (tmp_path / "atual").symlink_to("2026-12")
    return tmp_path


@pytest.fixture
def client(published: Path) -> TestClient:
    return TestClient(create_app(published / "atual"))


def test_ficha_por_cnpj_basico_e_completo(client: TestClient) -> None:
    ficha = client.get("/v1/companies/00000001")
    assert ficha.status_code == 200
    assert ficha.json()["razao_social"] == "SOL LTDA"
    assert client.get("/v1/companies/00000001000100").json() == ficha.json()
    assert client.get("/v1/companies/00000001000900").status_code == 404
    assert client.get("/v1/companies/99999999").status_code == 404


@pytest.mark.parametrize("cnpj", ["123", "0000000'", "00000001000", "0" * 15])
def test_cnpj_malformado_e_recusado(client: TestClient, cnpj: str) -> None:
    assert client.get(f"/v1/companies/{cnpj}").status_code == 422


def _pages(client: TestClient, **params: Any) -> list[list[str]]:
    pages, cursor = [], None
    while True:
        extra = {"cursor": cursor} if cursor else {}
        page = client.get("/v1/companies", params=params | extra).json()
        pages.append([item["cnpj_basico"] for item in page["items"]])
        cursor = page["next_cursor"]
        if cursor is None:
            return pages


def test_paginas_seguem_sem_repetir_nem_pular(client: TestClient) -> None:
    assert _pages(client, limit=1) == [["00000004"], ["00000001"], ["00000002"]]
    assert _pages(client, limit=3) == [["00000004", "00000001", "00000002"]]


@pytest.mark.parametrize(
    ("filters", "expected"),
    [
        ({"uf": "sp"}, ["00000001", "00000002"]),
        ({"uf": "SP", "mei": "true"}, ["00000002"]),
        ({"tem_telefone": "false"}, ["00000004"]),
        ({"cnae": 4721102, "municipio": 7107, "capital_min": 1001}, []),
        ({"aberta_desde": 20260110, "capital_max": 1000, "uf": "RJ"}, ["00000004"]),
    ],
)
def test_filtros(
    client: TestClient, filters: dict[str, Any], expected: list[str]
) -> None:
    items = client.get("/v1/companies", params=filters).json()["items"]
    assert [item["cnpj_basico"] for item in items] == expected
    assert all(item["razao_social"] for item in items)


@pytest.mark.parametrize(
    "query",
    [
        "uf=S'",
        "limit=101",
        "limit=0",
        "cursor=1",
        "cursor=' OR 1=1 --",
        "capital_min=nan",
    ],
)
def test_parametros_fora_do_padrao_sao_recusados(
    client: TestClient, query: str
) -> None:
    assert client.get(f"/v1/companies?{query}").status_code == 422


def test_busca_por_nome_e_tabela_de_codigos(client: TestClient) -> None:
    items = client.get("/v1/search", params={"q": "padaria"}).json()["items"]
    assert items == [
        {"cnpj_basico": "00000001", "cnpj_ordem": "0001", "razao_social": "SOL LTDA"}
    ]
    assert client.get("/v1/codes/cnaes").json() == {"4721102": "Padaria"}
    assert client.get("/v1/codes/busca").status_code == 422


def test_chave_protege_os_dados_mas_nao_a_checagem(published: Path) -> None:
    client = TestClient(create_app(published / "atual", api_key="segredo"))
    for path in (
        "/v1/companies/00000001",
        "/v1/companies",
        "/v1/search?q=sol",
        "/v1/codes/cnaes",
    ):
        assert client.get(path).status_code == 401
        for wrong in ("Bearer errada", "segredo", "Bearer segredé"):
            headers = {"Authorization": wrong.encode()}
            assert client.get(path, headers=headers).status_code == 401
        right = {"Authorization": "Bearer segredo"}
        assert client.get(path, headers=right).status_code == 200
    assert client.get("/health").json() == {"status": "ok", "base": "2026-12"}


def test_passa_a_ler_o_mes_novo_e_ignora_um_que_nao_abre(published: Path) -> None:
    client = TestClient(create_app(published / "atual"))
    link = published / "atual"

    def _publish(name: str) -> None:
        link.unlink()
        link.symlink_to(name)

    (published / "2027-01").mkdir()
    _publish("2027-01")
    assert client.get("/health").json()["base"] == "2026-12"
    _load(published / "2027-01")
    assert client.get("/health").json()["base"] == "2027-01"
    assert client.get("/v1/companies/00000001").status_code == 200


def test_marcador_de_outro_mes_pede_para_recomecar(client: TestClient) -> None:
    page = client.get("/v1/companies?limit=1").json()
    assert page["next_cursor"].startswith("2026-12.")
    old = client.get("/v1/companies", params={"cursor": "2026-11.0"})
    assert (old.status_code, "recomece" in old.json()["detail"]) == (409, True)


def test_so_aceita_conexao_de_fora_com_chave(
    published: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr("uvicorn.run", lambda _app, **kwargs: calls.append(kwargs))
    base = published / "atual"
    with pytest.raises(ValueError, match="CNPYDGE_API_KEY"):
        serve(base, host="0.0.0.0", port=8000, api_key=None)
    serve(base, host="0.0.0.0", port=8000, api_key="x")
    serve(base, host="127.0.0.1", port=8000, api_key=None)
    assert [call["access_log"] for call in calls] == [False, False]
    assert server.MAX_PAGE_SIZE == 100
