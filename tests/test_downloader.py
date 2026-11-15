"""Suíte de testes rigorosa para o downloader com streaming, resume e tolerância a falhas."""

from pathlib import Path

import httpx
import pytest
from cnpydge.network import (
    NetworkPayloadError,
    RetryPolicy,
    download_file,
    download_files_concurrently,
)


def test_download_file_complete_streaming(tmp_path: Path) -> None:
    """Valida download completo com escrita atômica via arquivo .part e callbacks de progresso."""
    content: bytes = b"conteudo de teste compactado em zip 12345"

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "GET"
        return httpx.Response(
            200,
            content=content,
            headers={"Content-Length": str(len(content))},
        )

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "empresas.zip"
    progress_records: list[tuple[int, int | None]] = []

    def on_progress(downloaded: int, total: int | None) -> None:
        progress_records.append((downloaded, total))

    result = download_file(
        url="https://example.com/empresas.zip",
        destination=dest,
        client=client,
        on_progress=on_progress,
        chunk_size=10,
    )

    assert result == dest
    assert dest.is_file()
    assert dest.read_bytes() == content
    assert not dest.with_suffix(".zip.part").exists()
    assert len(progress_records) > 0
    assert progress_records[-1] == (len(content), len(content))


def test_download_file_resume_with_http_range(tmp_path: Path) -> None:
    """Valida retomada de download incompleto com cabeçalho Range e resposta 206."""
    full_content: bytes = b"0123456789ABCDEF"
    part_initial_content: bytes = b"01234"  # Primeiros 5 bytes já existentes

    def handler(request: httpx.Request) -> httpx.Response:
        range_header = request.headers.get("Range")
        assert range_header == "bytes=5-"
        remaining = full_content[5:]
        return httpx.Response(
            206,
            content=remaining,
            headers={
                "Content-Length": str(len(remaining)),
                "Content-Range": f"bytes 5-15/{len(full_content)}",
            },
        )

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "estabelecimentos.zip"
    part_file = dest.parent / f"{dest.name}.part"
    part_file.write_bytes(part_initial_content)

    result = download_file(
        url="https://example.com/estabelecimentos.zip",
        destination=dest,
        client=client,
        resume=True,
    )

    assert result == dest
    assert dest.read_bytes() == full_content
    assert not part_file.exists()


def test_download_file_already_completed(tmp_path: Path) -> None:
    """Evita rebaixar se o arquivo final já existir com tamanho idêntico ao Content-Length."""
    content: bytes = b"arquivo_existente_valido"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(200, headers={"Content-Length": str(len(content))})
        return httpx.Response(200, content=content)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "socios.zip"
    dest.write_bytes(content)

    result = download_file(
        url="https://example.com/socios.zip",
        destination=dest,
        client=client,
    )
    assert result == dest
    assert dest.read_bytes() == content


def test_download_file_truncated_existing_file_forces_redownload(
    tmp_path: Path,
) -> None:
    """Prevenção de bug: Arquivo pré-existente truncado (tamanho diverge) deve ser baixado integralmente."""
    full_content: bytes = b"conteudo_completo_de_100_bytes_para_validar_tamanho"
    truncated_content: bytes = b"conteudo_cortado"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(
                200, headers={"Content-Length": str(len(full_content))}
            )
        return httpx.Response(200, content=full_content)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "estabelecimentos_truncado.zip"
    dest.write_bytes(truncated_content)

    result = download_file(
        url="https://example.com/estabelecimentos_truncado.zip",
        destination=dest,
        client=client,
    )

    assert result == dest
    assert dest.read_bytes() == full_content
    assert dest.stat().st_size == len(full_content)


def test_download_file_head_error_gracefully_falls_back_to_get(tmp_path: Path) -> None:
    """Cenário não-corriqueiro: Falha no HEAD check (ex: 405 Method Not Allowed ou timeout) prossegue para GET."""
    content: bytes = b"dados_baixados_via_fallback"

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            raise httpx.RequestError("HEAD not allowed", request=request)
        return httpx.Response(
            200, content=content, headers={"Content-Length": str(len(content))}
        )

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "fallback.zip"
    # Cria arquivo pré-existente que não pôde ser conferido por HEAD
    dest.write_bytes(b"antigo")

    result = download_file(
        url="https://example.com/fallback.zip",
        destination=dest,
        client=client,
    )

    assert result == dest
    assert dest.read_bytes() == content


def test_download_file_http_error_raises_and_cleans_up(tmp_path: Path) -> None:
    """Garante que códigos de erro HTTP levantem exceção apropriada sem criar arquivo final."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404, text="Not Found")

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "inexistente.zip"

    with pytest.raises(httpx.HTTPStatusError):
        download_file(
            url="https://example.com/inexistente.zip",
            destination=dest,
            client=client,
        )
    assert not dest.exists()


def test_download_file_server_ignores_range_returns_200(tmp_path: Path) -> None:
    """Valida comportamento quando servidor ignora Range e responde 200 OK reiniciando o arquivo."""
    full_content: bytes = b"conteudo_completo_novo"

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=full_content)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "teste_no_range.zip"
    part_file = dest.parent / f"{dest.name}.part"
    part_file.write_bytes(b"lixo_antigo")

    result = download_file(
        url="https://example.com/teste_no_range.zip",
        destination=dest,
        client=client,
        resume=True,
    )

    assert result == dest
    assert dest.read_bytes() == full_content


def test_download_files_concurrently(tmp_path: Path) -> None:
    """Valida download de múltiplos arquivos em paralelo através de threads."""
    files_map = {
        "https://example.com/f1.zip": b"conteudo_1",
        "https://example.com/f2.zip": b"conteudo_2",
        "https://example.com/f3.zip": b"conteudo_3",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        content = files_map[url_str]
        return httpx.Response(
            200, content=content, headers={"Content-Length": str(len(content))}
        )

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    items = [
        ("https://example.com/f1.zip", tmp_path / "f1.zip"),
        ("https://example.com/f2.zip", tmp_path / "f2.zip"),
        ("https://example.com/f3.zip", tmp_path / "f3.zip"),
    ]

    downloaded = download_files_concurrently(
        items=items,
        client=client,
        max_workers=3,
    )

    assert len(downloaded) == 3
    for url, path in items:
        assert path.is_file()
        assert path.read_bytes() == files_map[url]


def test_download_files_concurrently_handles_worker_error(tmp_path: Path) -> None:
    """Valida que falha em worker de download concorrente propaga a exceção."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500, text="Internal Server Error")

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    dest = tmp_path / "fail.zip"

    with pytest.raises(httpx.HTTPStatusError):
        download_files_concurrently(
            items=[("https://example.com/fail.zip", dest)],
            client=client,
            max_workers=1,
            retry_policy=RetryPolicy(
                max_attempts=2,
                base_delay_seconds=0.0,
                max_delay_seconds=0.0,
            ),
        )


def test_retry_policy_decorrelated_jitter_and_validation() -> None:
    """Valida invariantes de RetryPolicy, cálculo determinístico de decorrelated jitter e Retry-After."""
    with pytest.raises(ValueError, match="max_attempts"):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError, match="base_delay_seconds"):
        RetryPolicy(base_delay_seconds=-0.1)
    with pytest.raises(ValueError, match="max_delay_seconds"):
        RetryPolicy(base_delay_seconds=5.0, max_delay_seconds=2.0)

    policy = RetryPolicy(
        max_attempts=4,
        base_delay_seconds=0.5,
        max_delay_seconds=5.0,
    )
    assert policy.is_retryable_status(503) is True
    assert policy.is_retryable_status(429) is True
    assert policy.is_retryable_status(404) is False

    # Decorrelated jitter determinístico:
    # upper = max(0.5, 0.5 * 3.0) = 1.5; delay = 0.5 + (1.5 - 0.5) * 0.5 = 1.0
    delay1 = policy.compute_delay(previous_delay=0.5, random_fn=lambda: 0.5)
    assert delay1 == 1.0

    # upper = max(0.5, 1.0 * 3.0) = 3.0; delay = 0.5 + (3.0 - 0.5) * 0.5 = 1.75
    delay2 = policy.compute_delay(previous_delay=delay1, random_fn=lambda: 0.5)
    assert delay2 == 1.75

    # Respeita Retry-After quando maior que o jitter calculado e limitado a max_delay_seconds
    assert (
        policy.compute_delay(
            previous_delay=0.5,
            random_fn=lambda: 0.5,
            retry_after_header="3",
        )
        == 3.0
    )
    assert (
        policy.compute_delay(
            previous_delay=0.5,
            random_fn=lambda: 0.5,
            retry_after_header="999",
        )
        == 5.0
    )
    # Cabeçalho Retry-After não numérico é ignorado graciosamente
    assert (
        policy.compute_delay(
            previous_delay=0.5,
            random_fn=lambda: 0.5,
            retry_after_header="Wed, 21 Oct 2026 07:28:00 GMT",
        )
        == 1.0
    )


def test_download_file_retries_on_503_with_retry_after(tmp_path: Path) -> None:
    """Valida retry automático em HTTP 503 respeitando Retry-After e gravando o arquivo final."""
    content = b"PK\x03\x04conteudo_valido_apos_retry"
    attempts = 0
    recorded_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(503, headers={"Retry-After": "2"})
        return httpx.Response(
            200,
            content=content,
            headers={
                "Content-Length": str(len(content)),
                "Content-Type": "application/zip",
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    dest = tmp_path / "empresas.zip"
    policy = RetryPolicy(
        max_attempts=3,
        base_delay_seconds=0.5,
        max_delay_seconds=10.0,
    )

    result = download_file(
        url="https://example.com/empresas.zip",
        destination=dest,
        client=client,
        retry_policy=policy,
        verify_zip_signature=True,
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )

    assert result == dest
    assert dest.read_bytes() == content
    assert attempts == 2
    assert len(recorded_delays) == 1
    assert recorded_delays[0] >= 2.0


def test_download_file_recovers_mid_stream_truncation_via_range_resume(
    tmp_path: Path,
) -> None:
    """Valida detecção de truncamento no meio do stream e retomada automática via HTTP Range."""
    full_content = b"0123456789ABCDEF"
    attempts = 0
    recorded_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            # Anuncia 16 bytes mas entrega apenas os 6 primeiros (truncamento)
            return httpx.Response(
                200,
                content=full_content[:6],
                headers={"Content-Length": str(len(full_content))},
            )
        assert request.headers.get("Range") == "bytes=6-"
        remaining = full_content[6:]
        return httpx.Response(
            206,
            content=remaining,
            headers={
                "Content-Length": str(len(remaining)),
                "Content-Range": f"bytes 6-15/{len(full_content)}",
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    dest = tmp_path / "truncado.zip"
    part_path = dest.parent / f"{dest.name}.part"
    policy = RetryPolicy(max_attempts=3, base_delay_seconds=0.1, max_delay_seconds=1.0)

    result = download_file(
        url="https://example.com/truncado.zip",
        destination=dest,
        client=client,
        retry_policy=policy,
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )

    assert result == dest
    assert dest.read_bytes() == full_content
    assert not part_path.exists()
    assert attempts == 2
    assert len(recorded_delays) == 1


def test_download_file_rejects_rfb_html_error_payload_disguised_as_200(
    tmp_path: Path,
) -> None:
    """Rejeita página HTML/XML de manutenção da RFB servida com HTTP 200 OK sem salvar arquivo."""
    html_body = b"<!DOCTYPE html><html><body>Manutencao RFB</body></html>"
    recorded_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=html_body,
            headers={
                "Content-Length": str(len(html_body)),
                "Content-Type": "text/html; charset=utf-8",
            },
        )

    client = httpx.Client(transport=httpx.MockTransport(handler))
    dest = tmp_path / "Empresas0.zip"
    part_path = dest.parent / f"{dest.name}.part"
    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.1, max_delay_seconds=1.0)

    with pytest.raises(NetworkPayloadError, match="HTML/XML"):
        download_file(
            url="https://example.com/Empresas0.zip",
            destination=dest,
            client=client,
            retry_policy=policy,
            sleep_fn=recorded_delays.append,
            random_fn=lambda: 0.5,
        )

    assert not dest.exists()
    assert not part_path.exists()
    assert len(recorded_delays) == 1


def test_download_file_validates_zip_magic_bytes_when_enabled(tmp_path: Path) -> None:
    """Exige assinatura binária ZIP (PK) quando verify_zip_signature=True ou Content-Type zip."""
    recorded_delays: list[float] = []

    def invalid_handler(request: httpx.Request) -> httpx.Response:
        payload = b"NAO_EH_UM_ARQUIVO_ZIP_VALIDO"
        return httpx.Response(
            200,
            content=payload,
            headers={"Content-Length": str(len(payload))},
        )

    invalid_client = httpx.Client(transport=httpx.MockTransport(invalid_handler))
    invalid_dest = tmp_path / "corrompido.zip"
    policy = RetryPolicy(max_attempts=2, base_delay_seconds=0.1, max_delay_seconds=1.0)

    with pytest.raises(NetworkPayloadError, match="ZIP"):
        download_file(
            url="https://example.com/corrompido.zip",
            destination=invalid_dest,
            client=invalid_client,
            retry_policy=policy,
            verify_zip_signature=True,
            sleep_fn=recorded_delays.append,
            random_fn=lambda: 0.5,
        )
    assert not invalid_dest.exists()
    assert not (tmp_path / "corrompido.zip.part").exists()

    valid_payload = b"PK\x03\x04conteudo_zip_valido"

    def valid_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            content=valid_payload,
            headers={
                "Content-Length": str(len(valid_payload)),
                "Content-Type": "application/zip",
            },
        )

    valid_client = httpx.Client(transport=httpx.MockTransport(valid_handler))
    valid_dest = tmp_path / "valido.zip"
    result = download_file(
        url="https://example.com/valido.zip",
        destination=valid_dest,
        client=valid_client,
        retry_policy=policy,
        verify_zip_signature=True,
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )
    assert result == valid_dest
    assert valid_dest.read_bytes() == valid_payload


def test_download_file_recovers_from_416_and_rejects_empty_payload(
    tmp_path: Path,
) -> None:
    """Recupera erro 416 removendo .part obsoleto e rejeita resposta 200 OK vazia."""
    full_content = b"novo_conteudo_menor"
    attempts = 0
    recorded_delays: list[float] = []

    def range_416_handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(416, text="Range Not Satisfiable")
        return httpx.Response(
            200,
            content=full_content,
            headers={"Content-Length": str(len(full_content))},
        )

    client_416 = httpx.Client(transport=httpx.MockTransport(range_416_handler))
    dest_416 = tmp_path / "reset_416.zip"
    part_416 = dest_416.parent / f"{dest_416.name}.part"
    part_416.write_bytes(b"arquivo_part_maior_que_o_remoto_atual_" * 5)

    policy = RetryPolicy(max_attempts=3, base_delay_seconds=0.0, max_delay_seconds=0.0)
    result = download_file(
        url="https://example.com/reset_416.zip",
        destination=dest_416,
        client=client_416,
        retry_policy=policy,
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )
    assert result == dest_416
    assert dest_416.read_bytes() == full_content
    assert attempts == 2

    def empty_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"")

    empty_client = httpx.Client(transport=httpx.MockTransport(empty_handler))
    empty_dest = tmp_path / "vazio.zip"
    with pytest.raises(NetworkPayloadError, match="vazio"):
        download_file(
            url="https://example.com/vazio.zip",
            destination=empty_dest,
            client=empty_client,
            retry_policy=RetryPolicy(max_attempts=1),
        )
    assert not empty_dest.exists()
    assert not (tmp_path / "vazio.zip.part").exists()
