"""Módulo de download em streaming com suporte a retomada (Range), retries e validação."""

import random
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any, Final

import httpx

from cnpydge.logging import get_logger
from cnpydge.network.parallel_download import ConnectionBudget, ParallelDownload
from cnpydge.network.resilience import (
    NetworkPayloadError,
    RetryPolicy,
    execute_with_retry,
    validate_downloaded_payload,
)
from cnpydge.network.rfb_source import share_auth_for

LOGGER = get_logger("cnpydge.network.downloader")

DEFAULT_CHUNK_SIZE_BYTES: Final[int] = 1024 * 1024  # 1 MB


def _reject_symlink_targets(*paths: Path) -> None:
    """Recusa operação de escrita caso qualquer destino seja um link simbólico."""
    for candidate in paths:
        if candidate.is_symlink():
            raise ValueError(
                f"Destino de download recusado por ser link simbólico: '{candidate}'."
            )


def _is_already_completed(
    client: httpx.Client,
    url: str,
    dest_path: Path,
    auth: Any,
) -> bool:
    """Verifica se o arquivo local já existe com tamanho idêntico ao reportado pelo servidor via HEAD."""
    if not dest_path.is_file():
        return False
    try:
        head_resp = client.head(url, auth=auth)
        if head_resp.status_code == 200:
            remote_len = head_resp.headers.get("Content-Length")
            if (
                remote_len
                and remote_len.strip().isdigit()
                and int(remote_len) == dest_path.stat().st_size
            ):
                LOGGER.info(
                    "Arquivo '%s' já existe e está íntegro. Download ignorado.",
                    dest_path,
                )
                return True
    except httpx.RequestError as err:
        LOGGER.debug(
            "Falha na checagem HEAD prévia para '%s': %s. Prosseguindo com download.",
            url,
            err,
        )
    return False


def _build_range_headers(
    part_path: Path,
    resume: bool,
) -> tuple[dict[str, str], int, str]:
    """Configura o cabeçalho HTTP Range e modo de abertura para retomada de download."""
    if resume and part_path.is_file():
        downloaded = part_path.stat().st_size
        if downloaded > 0:
            LOGGER.info(
                "Retomando download de '%s' a partir de %d bytes via HTTP Range.",
                part_path.name,
                downloaded,
            )
            return {"Range": f"bytes={downloaded}-"}, downloaded, "ab"
    return {}, 0, "wb"


def _parse_expected_total_bytes(
    response: httpx.Response,
    downloaded_offset: int,
    is_partial: bool,
) -> int | None:
    """Calcula o total esperado em bytes a partir de Content-Length e deslocamento prévio."""
    content_len_header = response.headers.get("Content-Length")
    if not content_len_header or not content_len_header.strip().isdigit():
        return None
    return int(content_len_header) + (downloaded_offset if is_partial else 0)


def _write_stream_chunks(
    response: httpx.Response,
    part_path: Path,
    file_mode: str,
    downloaded_bytes: int,
    total_expected_bytes: int | None,
    chunk_size: int,
    on_progress: Callable[[int, int | None], None] | None,
) -> int:
    """Grava os blocos recebidos do stream HTTP no arquivo temporário `.part`."""
    with part_path.open(file_mode) as file_handle:
        for chunk in response.iter_bytes(chunk_size=chunk_size):
            if not chunk:
                continue
            file_handle.write(chunk)
            downloaded_bytes += len(chunk)
            if on_progress:
                on_progress(downloaded_bytes, total_expected_bytes)
    return downloaded_bytes


def _stream_single_download_attempt(
    http_client: httpx.Client,
    url: str,
    part_path: Path,
    dest_path: Path,
    auth_kwarg: Any,
    resume: bool,
    chunk_size: int,
    on_progress: Callable[[int, int | None], None] | None,
    verify_zip_signature: bool,
) -> int:
    """Executa uma tentativa individual de download em streaming e valida o payload gravado."""
    _reject_symlink_targets(dest_path, part_path)
    headers, downloaded_bytes, file_mode = _build_range_headers(part_path, resume)

    with http_client.stream("GET", url, auth=auth_kwarg, headers=headers) as response:
        if response.status_code == 416:
            if not part_path.is_symlink():
                part_path.unlink(missing_ok=True)
            raise NetworkPayloadError(
                "Servidor rejeitou intervalo HTTP Range (416). Reiniciando download do início.",
                recoverable=True,
            )
        response.raise_for_status()
        if dest_path.suffix.lower() == ".zip" and "text/html" in response.headers.get(
            "Content-Type", ""
        ):
            raise NetworkPayloadError(
                "A origem recusou o pedido: devolveu página HTML/XML no lugar do ZIP.",
                recoverable=True,
            )

        is_partial = response.status_code == 206
        if not is_partial and file_mode == "ab":
            LOGGER.warning(
                "Servidor remoto não atendeu HTTP Range (status %d) para '%s'. Reiniciando download do zero.",
                response.status_code,
                part_path.name,
            )
            file_mode = "wb"
            downloaded_bytes = 0

        total_expected_bytes = _parse_expected_total_bytes(
            response=response,
            downloaded_offset=downloaded_bytes,
            is_partial=is_partial,
        )
        downloaded_bytes = _write_stream_chunks(
            response=response,
            part_path=part_path,
            file_mode=file_mode,
            downloaded_bytes=downloaded_bytes,
            total_expected_bytes=total_expected_bytes,
            chunk_size=chunk_size,
            on_progress=on_progress,
        )
        content_type = response.headers.get("Content-Type")

    validate_downloaded_payload(
        part_path=part_path,
        dest_path=dest_path,
        downloaded_bytes=downloaded_bytes,
        expected_total_bytes=total_expected_bytes,
        content_type=content_type,
        verify_zip_signature=verify_zip_signature,
    )
    return downloaded_bytes


def _validated_size(
    part_path: Path, dest_path: Path, verify_zip_signature: bool
) -> int:
    """Tamanho do arquivo juntado das partes, ou 0 se o conteúdo for inválido e descartado."""
    size = part_path.stat().st_size
    try:
        validate_downloaded_payload(
            part_path=part_path,
            dest_path=dest_path,
            downloaded_bytes=size,
            expected_total_bytes=size,
            verify_zip_signature=verify_zip_signature,
        )
    except NetworkPayloadError as error:
        LOGGER.warning("Conteúdo de '%s' recusado: %s", dest_path.name, error)
        return 0
    return size


def download_file(
    url: str,
    destination: str | Path,
    auth: tuple[str, str] | None = None,
    resume: bool = True,
    chunk_size: int = DEFAULT_CHUNK_SIZE_BYTES,
    client: httpx.Client | None = None,
    on_progress: Callable[[int, int | None], None] | None = None,
    retry_policy: RetryPolicy | None = None,
    verify_zip_signature: bool = False,
    budget: ConnectionBudget | None = None,
    expected_size: int | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
    random_fn: Callable[[], float] = random.random,
) -> Path:
    """Realiza o download de um arquivo remoto via HTTP streaming com retries e validação.

    Args:
        url: URL direta do arquivo remoto no WebDAV/HTTP.
        destination: Caminho local de destino do arquivo final.
        auth: Tupla opcional (usuário, senha) para autenticação Basic.
        resume: Se True, tenta retomar download incompleto via cabeçalho HTTP Range.
        chunk_size: Tamanho de cada bloco lido e gravado em disco (padrão: 1 MB).
        client: Cliente HTTP opcional (se None, cria e gerencia uma conexão).
        on_progress: Callback opcional recebendo (bytes_baixados, total_bytes).
        retry_policy: Política opcional de retentativas exponenciais com decorrelated jitter.
        verify_zip_signature: Se True, valida magic bytes ZIP (`PK`) em destinos `.zip`.
        budget: Conexões simultâneas por arquivo; exige `expected_size`. Reaproveite o mesmo
            objeto entre downloads para que uma recusa da origem valha para os próximos.
        expected_size: Tamanho do arquivo remoto em bytes, quando já conhecido pela listagem.
        sleep_fn: Função de pausa entre retentativas (para injeção em testes).
        random_fn: Função geradora de jitter aleatório [0.0, 1.0).

    Returns:
        Path do arquivo salvo localmente após validação.

    Raises:
        httpx.HTTPStatusError: Se a resposta HTTP contiver código de erro não recuperável.
        httpx.RequestError: Se ocorrer falha de conexão após esgotar retentativas.
        NetworkPayloadError: Se o payload baixado estiver truncado ou corrompido.
        OSError: Se houver falha de criação de diretórios ou gravação no disco.
    """
    dest_path: Path = Path(destination)
    part_path: Path = dest_path.parent / f"{dest_path.name}.part"
    _reject_symlink_targets(dest_path, part_path)
    dest_path.parent.mkdir(parents=True, exist_ok=True)

    managed_client: bool = client is None
    http_client: httpx.Client = client or httpx.Client(timeout=120.0)
    auth_kwarg = auth or share_auth_for(url) or httpx.USE_CLIENT_DEFAULT
    active_policy = retry_policy or RetryPolicy()

    try:
        if _is_already_completed(http_client, url, dest_path, auth_kwarg):
            return dest_path

        start_time: float = time.perf_counter()
        downloaded_bytes = 0
        if budget is not None and budget.connections > 1 and expected_size:
            parallel = ParallelDownload(
                client=http_client,
                url=url,
                auth=auth_kwarg,
                size=expected_size,
                chunk_size=chunk_size,
                retry=lambda operation, name: execute_with_retry(
                    operation, active_policy, name, sleep_fn, random_fn
                ),
                on_progress=on_progress,
            )
            if parallel.fill(dest_path, part_path, budget):
                downloaded_bytes = _validated_size(
                    part_path, dest_path, verify_zip_signature
                )
        if not downloaded_bytes:
            downloaded_bytes = execute_with_retry(
                operation=lambda: _stream_single_download_attempt(
                    http_client=http_client,
                    url=url,
                    part_path=part_path,
                    dest_path=dest_path,
                    auth_kwarg=auth_kwarg,
                    resume=resume,
                    chunk_size=chunk_size,
                    on_progress=on_progress,
                    verify_zip_signature=verify_zip_signature,
                ),
                policy=active_policy,
                operation_name=f"GET {dest_path.name}",
                sleep_fn=sleep_fn,
                random_fn=random_fn,
            )

        elapsed: float = max(time.perf_counter() - start_time, 1e-9)
        tput_mb: float = (downloaded_bytes / (1024 * 1024)) / elapsed

        _reject_symlink_targets(dest_path, part_path)
        part_path.replace(dest_path)

        LOGGER.info(
            "Download concluído: '%s' (%d bytes baixados em %.2fs, vazão: %.2f MB/s).",
            dest_path.name,
            downloaded_bytes,
            elapsed,
            tput_mb,
        )
        return dest_path

    finally:
        if managed_client:
            http_client.close()


def download_files_concurrently(
    items: list[tuple[str, Path]],
    auth: tuple[str, str] | None = None,
    max_workers: int = 4,
    chunk_size: int = DEFAULT_CHUNK_SIZE_BYTES,
    client: httpx.Client | None = None,
    retry_policy: RetryPolicy | None = None,
    verify_zip_signature: bool = False,
) -> list[Path]:
    """Baixa múltiplos arquivos em paralelo utilizando threads (sem bloqueio de GIL).

    Args:
        items: Lista de pares (url_remota, destino_local).
        auth: Credenciais de autenticação opcionais.
        max_workers: Número máximo de downloads simultâneos (padrão: 4).
        chunk_size: Tamanho de cada bloco lido e gravado em disco.
        client: Cliente HTTP compartilhado opcional.
        retry_policy: Política de retentativas aplicada a cada worker individual.
        verify_zip_signature: Se True, valida magic bytes ZIP em destinos `.zip`.

    Returns:
        Lista de caminhos dos arquivos baixados com sucesso.

    Raises:
        httpx.HTTPStatusError: Se qualquer um dos downloads receber status HTTP de erro.
        httpx.RequestError: Se houver falha irrecuperável de rede durante a execução paralela.
        NetworkPayloadError: Se algum payload recebido falhar na validação de integridade.
        Exception: Repassa qualquer exceção não tratada levantada nos workers.
    """
    LOGGER.info(
        "Iniciando download concorrente de %d arquivos com %d workers em paralelo.",
        len(items),
        max_workers,
    )

    results: list[Path] = []
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_item = {
            executor.submit(
                download_file,
                url=url,
                destination=dst,
                auth=auth,
                chunk_size=chunk_size,
                client=client,
                retry_policy=retry_policy,
                verify_zip_signature=verify_zip_signature,
            ): dst
            for url, dst in items
        }

        for future in as_completed(future_to_item):
            dst: Path = future_to_item[future]
            try:
                downloaded_path: Path = future.result()
                results.append(downloaded_path)
            except Exception:
                LOGGER.exception("Falha ao baixar '%s'", dst)
                raise

    return results
