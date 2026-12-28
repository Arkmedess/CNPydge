"""Subcomandos compare, upload e serve: saída, erros sem traceback e chave de acesso."""

import json
from pathlib import Path
from typing import Any

import pytest
from cnpydge.cli import commands, main

from tests.test_changes import _company, _write


def test_compare_mostra_as_contagens(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    old = _write(tmp_path / "2026-11", {"00000001": _company()})
    new = _write(tmp_path / "2026-12", {"00000001": _company("LUA")})
    args = ["compare", str(old), str(new), "-o", str(tmp_path / "m.parquet")]
    assert main(args) == 0
    assert "empresas: 1 alterado, 0 incluido, 0 removido" in capsys.readouterr().out
    assert main(["--format", "json", *args]) == 0
    payload = json.loads(capsys.readouterr().out)
    assert (payload["de"], payload["para"]) == ("2026-11", "2026-12")
    assert main(["compare", str(tmp_path), str(new), "-o", "x.parquet"]) == 1
    assert "não encontrado" in capsys.readouterr().err


def test_upload_repassa_o_destino_e_mostra_o_resultado(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[tuple[Any, ...]] = []

    def _upload(folder: Path, url: str, *, parquets: bool) -> dict[str, Any]:
        calls.append((folder.name, url, parquets))
        return {"mes": "2026-12", "arquivos": [{}, {}]}

    monkeypatch.setattr(commands, "upload_month", _upload)
    assert main(["upload", "dados/atual", "s3://b/p", "--parquet"]) == 0
    assert calls == [("atual", "s3://b/p", True)]
    assert "2026-12: 2 arquivo(s)" in capsys.readouterr().out
    monkeypatch.undo()
    assert main(["upload", "dados/atual", "https://b"]) == 1
    assert "s3://bucket/prefixo" in capsys.readouterr().err


def test_serve_le_a_chave_do_ambiente_e_para_sem_erro(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    calls: list[dict[str, Any]] = []

    def _serve(_base: Path, **kwargs: Any) -> None:
        calls.append(kwargs)
        raise KeyboardInterrupt

    monkeypatch.setattr("cnpydge.server.serve", _serve)
    monkeypatch.setenv("CNPYDGE_API_KEY", "segredo")
    assert main(["serve", "dados", "--host", "0.0.0.0", "--port", "9000"]) == 0
    assert calls == [{"host": "0.0.0.0", "port": 9000, "api_key": "segredo"}]
    monkeypatch.undo()
    monkeypatch.delenv("CNPYDGE_API_KEY", raising=False)
    assert main(["serve", "nao-existe"]) == 1
    assert "não encontrado" in capsys.readouterr().err
