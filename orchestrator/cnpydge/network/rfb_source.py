"""Origem oficial dos dados abertos de CNPJ e a autenticação que ela exige."""

import os
from typing import Final

RFB_WEBDAV_URL: Final[str] = "https://arquivos.receitafederal.gov.br/public.php/webdav"
# Identificador do compartilhamento público da RFB (não é segredo).
_RFB_PUBLIC_SHARE_TOKEN: Final[str] = "YggdBLfdninEJX9"  # gitleaks:allow


def share_auth_for(url: str) -> tuple[str, str] | None:
    """Credencial Basic da URL, só para a origem oficial ou a configurada no ambiente."""
    trusted = [RFB_WEBDAV_URL, os.getenv("CNPYDGE_WEBDAV_URL", "").rstrip("/")]
    if not any(base and url.startswith(f"{base}/") for base in trusted):
        return None
    return (os.getenv("CNPYDGE_WEBDAV_TOKEN") or _RFB_PUBLIC_SHARE_TOKEN, "")
