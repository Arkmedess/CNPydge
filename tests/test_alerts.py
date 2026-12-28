"""Avisos por HTTP: chegam sem dados do servidor e nunca derrubam a rodada."""

import json
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, HTTPServer
from typing import Any

import pytest
from cnpydge.alerts import redact, send_alert


class _Receiver(HTTPServer):
    received: list[dict[str, Any]]


@pytest.fixture
def receiver() -> Iterator[_Receiver]:
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            body = self.rfile.read(int(self.headers["Content-Length"]))
            server.received.append(json.loads(body))
            self.send_response(500 if self.path == "/erro" else 200)
            self.end_headers()

        def log_message(self, *_: object) -> None: ...

    server = _Receiver(("127.0.0.1", 0), Handler)
    server.received = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield server
    server.shutdown()
    server.server_close()


def test_envia_o_mes_e_o_motivo(receiver: _Receiver) -> None:
    url = f"http://127.0.0.1:{receiver.server_port}/x"
    send_alert(url, event="failed", period="2026-12", message="disco cheio")
    assert receiver.received == [
        {
            "text": "CNPydge 2026-12: disco cheio",
            "event": "failed",
            "period": "2026-12",
            "message": "disco cheio",
        }
    ]


@pytest.mark.parametrize("url", ["http://127.0.0.1:1/segredo", "sem-esquema", ""])
def test_endereco_ruim_nao_levanta_erro_nem_vaza_o_endereco(
    url: str, caplog: pytest.LogCaptureFixture
) -> None:
    send_alert(url, event="failed", period="", message="x")
    assert "segredo" not in caplog.text


def test_resposta_de_erro_vai_para_o_log(
    receiver: _Receiver, caplog: pytest.LogCaptureFixture
) -> None:
    url = f"http://127.0.0.1:{receiver.server_port}/erro"
    send_alert(url, event="failed", period="", message="x")
    assert "não enviado" in caplog.text


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("falta '/home/ana/meus dados/x.zip'.", "falta '<caminho>'."),
        ("falta /srv/cnpj/x.zip agora", "falta <caminho> agora"),
        ("404 em https://a.gov.br/b/c", "404 em https://a.gov.br/b/c"),
        ("https://u:senha@a.br/b", "https://u:***@a.br/b"),
    ],
)
def test_mensagem_sai_sem_caminhos_nem_credenciais(message: str, expected: str) -> None:
    assert redact(message) == expected
