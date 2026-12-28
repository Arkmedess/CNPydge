"""Download de um arquivo em várias conexões: junta certo, retoma e recua para uma só."""

import threading
from collections.abc import Callable
from pathlib import Path

import httpx
import pytest
from cnpydge.network import (
    NetworkPayloadError,
    RetryPolicy,
    download_file,
    parallel_download,
)
from cnpydge.network.parallel_download import ConnectionBudget

CONTENT = b"PK\x03\x04" + bytes(range(256)) * 40
NO_WAIT = RetryPolicy(max_attempts=2, base_delay_seconds=0.0)


@pytest.fixture(autouse=True)
def _segmentos_pequenos(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(parallel_download, "MIN_SEGMENT_BYTES", 1000)


class FakeServer:
    """Origem com suporte a Range que registra os intervalos pedidos."""

    def __init__(
        self, override: Callable[[str], httpx.Response | None] = lambda _: None
    ):
        self.ranges: list[str] = []
        self._override = override
        self._lock = threading.Lock()

    def __call__(self, request: httpx.Request) -> httpx.Response:
        wanted = request.headers.get("Range", "")
        with self._lock:
            self.ranges.append(wanted)
        special = self._override(wanted)
        if special is not None:
            return special
        if not wanted:
            return httpx.Response(200, content=CONTENT)
        start_text, _, end_text = wanted.removeprefix("bytes=").partition("-")
        start = int(start_text)
        if start >= len(CONTENT):
            return httpx.Response(416)
        end = min(int(end_text or len(CONTENT) - 1), len(CONTENT) - 1)
        return httpx.Response(
            206,
            content=CONTENT[start : end + 1],
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(CONTENT)}",
                "ETag": '"v1"',
            },
        )


REJECTED = httpx.Response(
    200, content=b"<html>Request Rejected</html>", headers={"Content-Type": "text/html"}
)


def _download(
    server: FakeServer,
    dest: Path,
    budget: ConnectionBudget | None = None,
    **kwargs: object,
) -> Path:
    with httpx.Client(transport=httpx.MockTransport(server)) as client:
        return download_file(
            "https://example.com/a.zip",
            dest,
            client=client,
            retry_policy=NO_WAIT,
            verify_zip_signature=True,
            budget=budget or ConnectionBudget(4),
            expected_size=len(CONTENT),
            chunk_size=100,
            **kwargs,  # type: ignore[arg-type]
        )


def _assert_ok(dest: Path) -> None:
    assert dest.read_bytes() == CONTENT
    assert [p.name for p in dest.parent.iterdir()] == [dest.name]


def test_divide_em_quatro_partes_e_junta(tmp_path: Path) -> None:
    server = FakeServer()
    seen: list[tuple[int, int | None]] = []
    dest = _download(
        server, tmp_path / "a.zip", on_progress=lambda a, b: seen.append((a, b))
    )
    _assert_ok(dest)
    assert len(server.ranges) == 4
    assert max(seen) == (len(CONTENT), len(CONTENT))


@pytest.mark.parametrize(
    "refusal",
    [
        lambda r: httpx.Response(200, content=CONTENT),
        lambda r: (
            httpx.Response(200, content=b"") if r and not r.endswith("-") else None
        ),
        lambda r: httpx.Response(403) if r and not r.endswith("-") else None,
        lambda r: (
            httpx.Response(503)
            if r.startswith("bytes=5") and not r.endswith("-")
            else None
        ),
    ],
    ids=["ignora-range", "resposta-vazia", "recusa-partes", "uma-parte-falha"],
)
def test_recua_para_uma_conexao(
    tmp_path: Path, refusal: Callable[[str], httpx.Response | None]
) -> None:
    _assert_ok(_download(FakeServer(refusal), tmp_path / "a.zip"))


def test_arquivo_trocado_durante_o_download_nao_mistura_versoes(tmp_path: Path) -> None:
    def swapped(wanted: str) -> httpx.Response | None:
        if not wanted or wanted.endswith("-"):
            return None
        start, _, end = wanted.removeprefix("bytes=").partition("-")
        return httpx.Response(
            206,
            content=b"x" * (int(end) - int(start) + 1),
            headers={
                "Content-Range": f"bytes {start}-{end}/{len(CONTENT)}",
                "ETag": '"v2"',
            },
        )

    _assert_ok(_download(FakeServer(swapped), tmp_path / "a.zip"))


def test_retoma_partes_de_uma_execucao_interrompida(tmp_path: Path) -> None:
    dest = tmp_path / "a.zip"
    segments = parallel_download.plan_segments(dest, 0, len(CONTENT), 4)
    first, second = segments[0], segments[1]
    first.path.write_bytes(CONTENT[first.start : first.end + 1])
    second.path.write_bytes(CONTENT[second.start : second.start + 10])
    server = FakeServer()
    _assert_ok(_download(server, dest))
    assert f"bytes={second.start + 10}-{second.end}" in server.ranges
    assert not any(r.startswith("bytes=0-") for r in server.ranges)


def test_retoma_part_unico_e_descarta_partes_de_outro_corte(tmp_path: Path) -> None:
    dest = tmp_path / "a.zip"
    (tmp_path / "a.zip.part").write_bytes(CONTENT[:3000])
    (tmp_path / "a.zip.17-99.part").write_bytes(b"lixo")
    _assert_ok(_download(FakeServer(), dest))


def test_queda_total_preserva_o_que_ja_veio(tmp_path: Path) -> None:
    dest = tmp_path / "a.zip"
    first = parallel_download.plan_segments(dest, 0, len(CONTENT), 4)[0]
    first.path.write_bytes(CONTENT[: first.end + 1])
    down = FakeServer(lambda r: httpx.Response(503))
    with pytest.raises(httpx.HTTPStatusError):
        _download(down, dest)
    assert (tmp_path / "a.zip.part").read_bytes() == CONTENT[: first.end + 1]
    _assert_ok(_download(FakeServer(), dest))


def test_falha_passageira_nao_baixa_de_novo_as_partes_prontas(tmp_path: Path) -> None:
    dest = tmp_path / "a.zip"
    segments = parallel_download.plan_segments(dest, 0, len(CONTENT), 4)
    for done in segments[1:]:
        done.path.write_bytes(CONTENT[done.start : done.end + 1])
    wanted = f"bytes=0-{segments[0].end}"
    failures = iter([True, True])
    server = FakeServer(
        lambda r: httpx.Response(503) if r == wanted and next(failures, False) else None
    )
    _assert_ok(_download(server, dest))
    assert set(server.ranges) == {wanted}


def test_parte_que_e_link_simbolico_e_recusada(tmp_path: Path) -> None:
    dest = tmp_path / "a.zip"
    victim = tmp_path / "vitima.txt"
    victim.write_text("intacto", encoding="utf-8")
    parallel_download.plan_segments(dest, 0, len(CONTENT), 4)[1].path.symlink_to(victim)
    with pytest.raises(ValueError, match="simbólico"):
        _download(FakeServer(), dest)
    assert victim.read_text(encoding="utf-8") == "intacto"


def test_interrupcao_para_as_outras_partes(tmp_path: Path) -> None:
    def stop(_done: int, _total: int | None) -> None:
        raise KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        _download(FakeServer(), tmp_path / "a.zip", on_progress=stop)
    assert not (tmp_path / "a.zip").exists()


def test_recusa_pausa_o_paralelo_por_cada_vez_mais_arquivos(tmp_path: Path) -> None:
    budget = ConnectionBudget(4)
    used_parallel = []
    for refused in (True, False, True, False, False, False):
        refusals = iter([refused])
        server = FakeServer(
            lambda r, refusals=refusals: (
                REJECTED if r != "" and next(refusals, False) else None
            )
        )
        _assert_ok(_download(server, tmp_path / "a.zip", budget))
        (tmp_path / "a.zip").unlink()
        used_parallel.append(any(server.ranges))
    # Uma recusa pausa um arquivo; a segunda, dois.
    assert used_parallel == [True, False, True, False, False, True]


def test_pagina_de_recusa_nao_apaga_o_que_ja_foi_baixado(tmp_path: Path) -> None:
    (tmp_path / "a.zip.part").write_bytes(CONTENT[:3000])
    with pytest.raises(NetworkPayloadError, match="recusou"):
        _download(
            FakeServer(lambda _: REJECTED), tmp_path / "a.zip", ConnectionBudget(1)
        )
    assert (tmp_path / "a.zip.part").read_bytes() == CONTENT[:3000]
