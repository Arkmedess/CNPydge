"""Políticas de resiliência HTTP, backoff com decorrelated jitter e validação de payloads da RFB."""

import random
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import httpx

from cnpydge.logging import get_logger

LOGGER = get_logger("cnpydge.network.resilience")

DEFAULT_RETRYABLE_STATUS_CODES: Final[frozenset[int]] = frozenset(
    {408, 429, 500, 502, 503, 504}
)
ZIP_MAGIC_PREFIXES: Final[tuple[bytes, ...]] = (
    b"PK\x03\x04",
    b"PK\x05\x06",
    b"PK\x07\x08",
)
HTML_XML_ERROR_PREFIXES: Final[tuple[bytes, ...]] = (
    b"<!doctype html",
    b"<html",
    b"<?xml",
    b"<d:error",
)
HEADER_INSPECTION_BYTES: Final[int] = 512


class NetworkPayloadError(ValueError):
    """Erro levantado quando o payload recebido da RFB viola invariantes de integridade."""

    def __init__(self, message: str, *, recoverable: bool = True) -> None:
        """Inicializa a exceção indicando se uma nova tentativa pode recuperar a transferência.

        Args:
            message: Descrição técnica da anomalia detectada no payload.
            recoverable: Indica se o erro é passível de recuperação em nova tentativa.
        """
        super().__init__(message)
        self.recoverable: bool = recoverable


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Política imutável de retentativas com backoff exponencial e decorrelated jitter."""

    max_attempts: int = 4
    base_delay_seconds: float = 0.5
    max_delay_seconds: float = 30.0
    retryable_status_codes: frozenset[int] = DEFAULT_RETRYABLE_STATUS_CODES

    def __post_init__(self) -> None:
        """Valida os invariantes numéricos da política de retentativas."""
        if self.max_attempts < 1:
            raise ValueError("max_attempts deve ser maior ou igual a 1.")
        if self.base_delay_seconds < 0.0:
            raise ValueError("base_delay_seconds não pode ser negativo.")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError(
                "max_delay_seconds deve ser maior ou igual a base_delay_seconds."
            )

    def is_retryable_status(self, status_code: int) -> bool:
        """Informa se o código HTTP recebido é elegível para nova tentativa."""
        return status_code in self.retryable_status_codes

    def compute_delay(
        self,
        previous_delay: float,
        random_fn: Callable[[], float] = random.random,
        retry_after_header: str | None = None,
    ) -> float:
        """Calcula o intervalo de espera usando Decorrelated Jitter e respeitando Retry-After.

        Args:
            previous_delay: Atraso aplicado na iteração anterior em segundos.
            random_fn: Gerador pseudoaleatório retornando valores no intervalo [0.0, 1.0).
            retry_after_header: Valor opcional do cabeçalho HTTP Retry-After em segundos.

        Returns:
            Tempo de espera em segundos limitado ao teto max_delay_seconds.
        """
        upper = max(self.base_delay_seconds, previous_delay * 3.0)
        jittered = (
            self.base_delay_seconds + (upper - self.base_delay_seconds) * random_fn()
        )
        delay = min(self.max_delay_seconds, jittered)

        retry_after_seconds = _parse_retry_after_seconds(retry_after_header)
        if retry_after_seconds is not None:
            delay = min(self.max_delay_seconds, max(delay, retry_after_seconds))

        return delay


def _parse_retry_after_seconds(header_value: str | None) -> float | None:
    """Extrai um intervalo numérico positivo em segundos de cabeçalhos Retry-After."""
    if not header_value:
        return None
    try:
        parsed = float(header_value.strip())
    except ValueError:
        return None
    return parsed if parsed > 0.0 else None


def _extract_retry_delay(
    exc: Exception,
    policy: RetryPolicy,
    previous_delay: float,
    random_fn: Callable[[], float],
) -> float:
    """Determina o próximo intervalo de backoff de acordo com o erro ocorrido."""
    retry_after: str | None = None
    if isinstance(exc, httpx.HTTPStatusError):
        retry_after = exc.response.headers.get("Retry-After")
    return policy.compute_delay(
        previous_delay=previous_delay,
        random_fn=random_fn,
        retry_after_header=retry_after,
    )


def _wait_for_next_attempt(
    err: Exception,
    policy: RetryPolicy,
    operation_name: str,
    attempt: int,
    previous_delay: float,
    sleep_fn: Callable[[float], None],
    random_fn: Callable[[], float],
) -> float:
    """Calcula backoff com decorrelated jitter, registra log de aviso e aplica a espera."""
    delay = _extract_retry_delay(err, policy, previous_delay, random_fn)
    LOGGER.warning(
        "Falha transitória em '%s' (%s) na tentativa %d/%d. Aguardando %.2fs para retry.",
        operation_name,
        err,
        attempt,
        policy.max_attempts,
        delay,
    )
    sleep_fn(delay)
    return delay


def execute_with_retry[T](
    operation: Callable[[], T],
    policy: RetryPolicy,
    operation_name: str,
    sleep_fn: Callable[[float], None] = time.sleep,
    random_fn: Callable[[], float] = random.random,
) -> T:
    """Executa uma operação de rede aplicando retentativas exponenciais com decorrelated jitter.

    Args:
        operation: Função sem argumentos representando uma tentativa idempotente de I/O.
        policy: Política de retentativas e limites de espera configurada.
        operation_name: Identificador legível da operação para observabilidade em logs.
        sleep_fn: Função de pausa entre tentativas (injetável para testes determinísticos).
        random_fn: Gerador de aleatoriedade [0.0, 1.0) (injetável para testes determinísticos).

    Returns:
        Resultado retornado pela operação bem-sucedida.

    Raises:
        httpx.HTTPStatusError: Em status não retentáveis ou após esgotamento das tentativas.
        httpx.RequestError: Após esgotamento das tentativas por falhas de transporte.
        NetworkPayloadError: Após esgotamento das tentativas por anomalias de payload.
    """
    previous_delay = policy.base_delay_seconds

    for attempt in range(1, policy.max_attempts + 1):
        try:
            return operation()
        except httpx.HTTPStatusError as err:
            if (
                not policy.is_retryable_status(err.response.status_code)
                or attempt >= policy.max_attempts
            ):
                raise
            previous_delay = _wait_for_next_attempt(
                err,
                policy,
                operation_name,
                attempt,
                previous_delay,
                sleep_fn,
                random_fn,
            )
        except (httpx.RequestError, NetworkPayloadError) as err:
            is_unrecoverable = (
                isinstance(err, NetworkPayloadError) and not err.recoverable
            )
            if is_unrecoverable or attempt >= policy.max_attempts:
                raise
            previous_delay = _wait_for_next_attempt(
                err,
                policy,
                operation_name,
                attempt,
                previous_delay,
                sleep_fn,
                random_fn,
            )

    raise RuntimeError("Loop de retentativas encerrado de forma inesperada.")


def _validate_byte_length(
    part_path: Path,
    downloaded_bytes: int,
    expected_total_bytes: int | None,
) -> None:
    """Verifica integridade de tamanho contra Content-Length e payloads vazios."""
    if expected_total_bytes is not None:
        if downloaded_bytes < expected_total_bytes:
            # Preserva o arquivo .part para retomada via HTTP Range na próxima tentativa.
            raise NetworkPayloadError(
                f"Download truncado: recebidos {downloaded_bytes} de {expected_total_bytes} bytes.",
                recoverable=True,
            )
        if downloaded_bytes > expected_total_bytes:
            if not part_path.is_symlink():
                part_path.unlink(missing_ok=True)
            raise NetworkPayloadError(
                f"Payload excedeu o tamanho esperado: {downloaded_bytes} > {expected_total_bytes} bytes.",
                recoverable=True,
            )

    if downloaded_bytes == 0 and expected_total_bytes != 0:
        if not part_path.is_symlink():
            part_path.unlink(missing_ok=True)
        raise NetworkPayloadError(
            "Payload vazio (0 bytes) recebido do servidor remoto.",
            recoverable=True,
        )


def _validate_zip_content_signature(
    part_path: Path,
    content_type: str | None,
    verify_zip_signature: bool,
) -> None:
    """Detecta páginas HTML/XML de manutenção da RFB disfarçadas e valida magic bytes ZIP."""
    with part_path.open("rb") as handle:
        header = handle.read(HEADER_INSPECTION_BYTES)

    normalized_ct = (content_type or "").lower()
    stripped_lower = header.lstrip().lower()
    is_html_or_xml = "text/html" in normalized_ct or any(
        stripped_lower.startswith(prefix) for prefix in HTML_XML_ERROR_PREFIXES
    )
    if is_html_or_xml:
        if not part_path.is_symlink():
            part_path.unlink(missing_ok=True)
        raise NetworkPayloadError(
            "Anomalia de payload da RFB: página HTML/XML de erro recebida no lugar de arquivo ZIP.",
            recoverable=True,
        )

    should_check_magic = verify_zip_signature or (
        "application/zip" in normalized_ct
        or "application/x-zip-compressed" in normalized_ct
    )
    if should_check_magic and not header.startswith(ZIP_MAGIC_PREFIXES):
        if not part_path.is_symlink():
            part_path.unlink(missing_ok=True)
        raise NetworkPayloadError(
            "Assinatura binária ZIP (magic bytes PK) inválida.",
            recoverable=True,
        )


def validate_downloaded_payload(
    part_path: Path,
    dest_path: Path,
    downloaded_bytes: int,
    expected_total_bytes: int | None,
    content_type: str | None = None,
    verify_zip_signature: bool = False,
) -> None:
    """Valida tamanho, cabeçalho HTTP e assinatura binária de arquivos baixados da RFB.

    Args:
        part_path: Caminho do arquivo temporário `.part` recém-gravado.
        dest_path: Caminho final esperado após promoção atômica.
        downloaded_bytes: Total acumulado de bytes disponíveis em `part_path`.
        expected_total_bytes: Total esperado conforme `Content-Length` (ou `None`).
        content_type: Valor opcional do cabeçalho `Content-Type` retornado pelo servidor.
        verify_zip_signature: Se True, exige assinatura mágica `PK` para destinos `.zip`.

    Raises:
        NetworkPayloadError: Quando truncamento, página HTML/XML ou corrupção é detectada.
    """
    _validate_byte_length(part_path, downloaded_bytes, expected_total_bytes)

    if dest_path.suffix.lower() == ".zip":
        _validate_zip_content_signature(
            part_path=part_path,
            content_type=content_type,
            verify_zip_signature=verify_zip_signature,
        )
