"""Aviso por HTTP quando a base para de ser atualizada."""

import re
from typing import Final

import httpx

from cnpydge.logging import SensitiveDataFilter, get_logger

LOGGER = get_logger("cnpydge.alerts")

_TIMEOUT_SECONDS: Final = 10.0
_MAX_MESSAGE_LENGTH: Final = 500
# Caminho entre aspas (pode ter espaços) ou solto; endereços http(s) ficam como estão.
_PATH_REGEX: Final = re.compile(
    r"(?<=')/[^']*(?=')|(?<![\w:/.])/[\w.\-]+(?:/[\w.\-]*)*"
)


def redact(message: str) -> str:
    """Tira credenciais, CPFs e caminhos do servidor de uma mensagem de erro."""
    clean = _PATH_REGEX.sub("<caminho>", SensitiveDataFilter.sanitize(message))
    return clean[:_MAX_MESSAGE_LENGTH]


def send_alert(url: str | None, *, event: str, period: str, message: str) -> None:
    """Envia o aviso em JSON. Sem endereço não faz nada, e nunca interrompe quem chamou.

    O campo `text` resume o aviso e basta para serviços como o Slack; `event`, `period` e
    `message` servem para quem quiser tratar cada caso.
    """
    if not url:
        return
    message = redact(message)
    payload = {
        "text": f"CNPydge {period or 'sem mês'}: {message}",
        "event": event,
        "period": period,
        "message": message,
    }
    try:
        httpx.post(url, json=payload, timeout=_TIMEOUT_SECONDS).raise_for_status()
    except (httpx.HTTPError, httpx.InvalidURL) as exc:
        # O endereço costuma conter um segredo: só o tipo do erro vai para o log.
        LOGGER.error("Aviso '%s' não enviado (%s).", event, type(exc).__name__)
