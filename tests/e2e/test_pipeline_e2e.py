"""Suíte de integração ponta a ponta (E2E) com Golden Dataset sintético das 10 tabelas da RFB."""

from __future__ import annotations

import hashlib
import json
import re
import threading
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq
import pytest
from cnpydge.cli import app
from typer.testing import CliRunner

from tests.fixtures.synthetic_rfb_dataset import (
    DATASET_DIR,
    GOLDEN_TABLES,
    GoldenTableSpec,
    build_deterministic_zip_bytes,
)

ANSI_ESCAPE_RE = re.compile(r"\x1b\[[0-9;]*[a-zA-Z]")


class _HermeticWebDavState:
    """Estado compartilhado e observável do servidor WebDAV hermético em testes E2E."""

    def __init__(self, zip_payloads: dict[str, bytes]) -> None:
        self.zip_payloads = zip_payloads
        self.propfind_paths: list[str] = []
        self.get_filenames: list[str] = []


def _build_root_propfind_xml() -> bytes:
    """Gera resposta WebDAV multistatus para listagem do período mais recente."""
    xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<d:multistatus xmlns:d="DAV:">'
        "  <d:response>"
        "    <d:href>/webdav/</d:href>"
        "    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>"
        "  </d:response>"
        "  <d:response>"
        "    <d:href>/webdav/2026-11/</d:href>"
        "    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>"
        "  </d:response>"
        "</d:multistatus>"
    )
    return xml.encode("utf-8")


def _build_period_propfind_xml(zip_payloads: dict[str, bytes]) -> bytes:
    """Gera resposta WebDAV multistatus listando os 10 arquivos ZIP sintéticos."""
    entries = [
        (
            "  <d:response>"
            "    <d:href>/webdav/2026-11/</d:href>"
            "    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>"
            "  </d:response>"
        )
    ]
    for filename, payload in zip_payloads.items():
        entries.append(
            "  <d:response>"
            f"    <d:href>/webdav/2026-11/{filename}</d:href>"
            "    <d:propstat><d:prop>"
            "      <d:getlastmodified>Sun, 01 Nov 2026 00:00:00 GMT</d:getlastmodified>"
            f"      <d:getcontentlength>{len(payload)}</d:getcontentlength>"
            "    </d:prop></d:propstat>"
            "  </d:response>"
        )
    xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<d:multistatus xmlns:d="DAV:">'
        f"{''.join(entries)}"
        "</d:multistatus>"
    )
    return xml.encode("utf-8")


def _make_webdav_handler(state: _HermeticWebDavState) -> type[BaseHTTPRequestHandler]:
    """Cria handler HTTP local para responder PROPFIND e GET em memória."""
    root_xml = _build_root_propfind_xml()
    period_xml = _build_period_propfind_xml(state.zip_payloads)

    class _Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            """Suprime logs de acesso do HTTPServer para manter saída de pytest limpa."""

        def do_PROPFIND(self) -> None:
            """Responde descoberta WebDAV para raiz e período 2026-11."""
            state.propfind_paths.append(self.path)
            if self.path.rstrip("/") == "/webdav":
                body = root_xml
            elif self.path.rstrip("/") == "/webdav/2026-11":
                body = period_xml
            else:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            self.send_response(207, "Multi-Status")
            self.send_header("Content-Type", "application/xml; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            """Serve os bytes dos arquivos ZIP do Golden Dataset."""
            filename = self.path.rsplit("/", maxsplit=1)[-1]
            payload = state.zip_payloads.get(filename)
            if payload is None:
                self.send_response(404)
                self.send_header("Content-Length", "0")
                self.end_headers()
                return

            state.get_filenames.append(filename)
            self.send_response(200, "OK")
            self.send_header("Content-Type", "application/zip")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)

    return _Handler


@pytest.fixture
def hermetic_webdav_server() -> Iterator[tuple[str, _HermeticWebDavState]]:
    """Inicia servidor WebDAV local hermético servindo os 10 ZIPs versionados."""
    zip_payloads = {
        spec.zip_filename: (DATASET_DIR / spec.zip_filename).read_bytes()
        for spec in GOLDEN_TABLES
    }
    state = _HermeticWebDavState(zip_payloads)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _make_webdav_handler(state))
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    port = server.server_address[1]
    try:
        yield f"http://127.0.0.1:{port}/webdav", state
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5.0)


def _assert_arrow_schema_matches(
    table_path: Path, spec: GoldenTableSpec
) -> list[dict[str, Any]]:
    """Valida esquema Arrow estrito via pyarrow e retorna as linhas decodificadas."""
    arrow_table = pq.read_table(table_path)
    assert arrow_table.num_rows == spec.expected_rows, (
        f"Contagem divergente em '{table_path.name}': esperado {spec.expected_rows}, obtido {arrow_table.num_rows}"
    )
    assert len(spec.expected_fields) > 0

    schema = arrow_table.schema
    assert len(schema) == len(spec.expected_fields), (
        f"Número de colunas divergente em '{spec.table}': esperado {len(spec.expected_fields)}, obtido {len(schema)}"
    )

    for idx, (expected_name, expected_type, expected_nullable) in enumerate(
        spec.expected_fields
    ):
        actual_field = schema.field(idx)
        assert actual_field.name == expected_name
        assert actual_field.type == expected_type
        assert actual_field.nullable is expected_nullable

    return arrow_table.to_pylist()


def test_e2e_committed_golden_zips_match_canonical_dataset() -> None:
    """Garante que os 10 ZIPs versionados em fixtures correspondam ao gerador determinístico."""
    assert len(GOLDEN_TABLES) == 10
    for spec in GOLDEN_TABLES:
        zip_path = DATASET_DIR / spec.zip_filename
        assert zip_path.is_file(), f"Fixture ausente: '{zip_path}'"
        assert zip_path.read_bytes() == build_deterministic_zip_bytes(spec)


def test_e2e_cli_run_all_10_rfb_tables_and_verify_parquet_and_catalog(
    hermetic_webdav_server: tuple[str, _HermeticWebDavState],
    tmp_path: Path,
) -> None:
    """Valida a esteira ponta a ponta via CLI para todas as 10 tabelas da RFB."""
    base_url, server_state = hermetic_webdav_server
    output_dir = tmp_path / "dist-e2e"
    runner = CliRunner()

    result = runner.invoke(
        app,
        [
            "--format",
            "json",
            "--log-format",
            "json",
            "--no-color",
            "run",
            "--output-dir",
            str(output_dir),
            "--base-url",
            base_url,
        ],
    )

    assert result.exit_code == 0, (
        f"CLI falhou: stdout={result.stdout!r}, stderr={result.stderr!r}"
    )
    assert ANSI_ESCAPE_RE.search(result.stdout) is None

    cli_payload = json.loads(result.stdout)
    assert cli_payload["status"] == "ok"
    assert cli_payload["total_partitions"] == 10
    assert cli_payload["total_rows"] == 20
    assert len(server_state.get_filenames) == 10

    # Zero vazamento de disco: nenhum .zip ou .csv residual em output_dir ou .tmp_work
    leftover_temp_files = [
        p
        for p in output_dir.rglob("*")
        if p.is_file() and p.suffix.lower() in {".zip", ".csv"}
    ]
    assert leftover_temp_files == []

    catalog_path = output_dir / "catalog.json"
    assert catalog_path.is_file()
    catalog_data = json.loads(catalog_path.read_text(encoding="utf-8"))
    assert catalog_data["schema_version"] == "1.0"
    assert catalog_data["total_partitions"] == 10
    assert catalog_data["total_rows"] == 20
    assert len(catalog_data["tables"]) == 10
    assert len(catalog_data["partitions"]) == 10

    partitions_by_table = {
        entry["table"]: entry for entry in catalog_data["partitions"]
    }
    decoded_tables: dict[str, list[dict[str, Any]]] = {}

    for spec in GOLDEN_TABLES:
        parquet_path = output_dir / spec.parquet_filename
        assert parquet_path.is_file(), f"Parquet ausente para tabela '{spec.table}'"

        entry = partitions_by_table[spec.table]
        assert entry["remote_filename"] == spec.zip_filename
        assert entry["parquet_filename"] == spec.parquet_filename
        assert entry["rows_converted"] == spec.expected_rows
        expected_sha = hashlib.sha256(parquet_path.read_bytes()).hexdigest()
        assert entry["sha256"] == expected_sha

        table_summary = catalog_data["tables"][spec.table]
        assert table_summary["partitions_count"] == 1
        assert table_summary["total_rows"] == spec.expected_rows
        assert table_summary["files"] == [spec.parquet_filename]

        decoded_tables[spec.table] = _assert_arrow_schema_matches(parquet_path, spec)

    # Validação semântica de bordas (UTF-8 acentuado, decimal, alfanumérico, zeros à esquerda e nulos)
    empresas_rows = decoded_tables["empresas"]
    assert empresas_rows[0]["cnpj_basico"] == "12345678"
    assert empresas_rows[0]["razao_social"] == "AÇOUGUE & MERCEARIA SÃO JOSÉ LTDA"
    assert empresas_rows[0]["capital_social"] == pytest.approx(150000.50)
    assert empresas_rows[0]["ente_federativo"] is None
    assert empresas_rows[1]["cnpj_basico"] == "12ABC345"
    assert empresas_rows[1]["ente_federativo"] == "BRASÍLIA"

    estab_rows = decoded_tables["estabelecimentos"]
    assert estab_rows[0]["cnpj_ordem"] == "0001"
    assert estab_rows[0]["cep"] == "01310100"
    assert estab_rows[1]["cnpj_basico"] == "12ABC345"
    assert estab_rows[1]["cnpj_dv"] == "09"
    assert estab_rows[1]["nome_fantasia"] is None

    socios_rows = decoded_tables["socios"]
    assert socios_rows[0]["nome_socio"] == "JOÃO DA SILVA CONCEIÇÃO"
    assert socios_rows[0]["pais"] is None
    assert socios_rows[1]["pais"] == 249

    simples_rows = decoded_tables["simples"]
    assert simples_rows[0]["data_exclusao_simples"] is None
    assert simples_rows[1]["data_exclusao_simples"] == 20241231

    assert decoded_tables["municipios"][0]["descricao"] == "SÃO PAULO"
    assert decoded_tables["qualificacoes"][1]["descricao"] == "SÓCIO-ADMINISTRADOR"


def test_e2e_cli_inspect_verify_checksums_and_idempotent_rerun(
    hermetic_webdav_server: tuple[str, _HermeticWebDavState],
    tmp_path: Path,
) -> None:
    """Valida cnpydge inspect --verify-checksums e reexecução idempotente via checkpoint."""
    base_url, server_state = hermetic_webdav_server
    output_dir = tmp_path / "dist-e2e"
    runner = CliRunner()

    first_run = runner.invoke(
        app,
        [
            "--format",
            "json",
            "run",
            "--output-dir",
            str(output_dir),
            "--base-url",
            base_url,
        ],
    )
    assert first_run.exit_code == 0
    assert len(server_state.get_filenames) == 10

    inspect_result = runner.invoke(
        app,
        ["--format", "json", "inspect", str(output_dir), "--verify-checksums"],
    )
    assert inspect_result.exit_code == 0
    inspect_payload = json.loads(inspect_result.stdout)
    assert inspect_payload["checksum_verification"] == {
        "valid": True,
        "checked_partitions": 10,
    }

    # Reexecução idempotente não deve baixar nenhum ZIP novamente
    server_state.get_filenames.clear()
    second_run = runner.invoke(
        app,
        [
            "--format",
            "json",
            "run",
            "--output-dir",
            str(output_dir),
            "--base-url",
            base_url,
        ],
    )
    assert second_run.exit_code == 0
    second_payload = json.loads(second_run.stdout)
    assert second_payload["total_partitions"] == 10
    assert second_payload["total_rows"] == 20
    assert server_state.get_filenames == []
