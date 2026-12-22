"""A RFB publica num compartilhamento Nextcloud que exige autenticação Basic."""

import base64
from pathlib import Path

import httpx
import pytest
from cnpydge.network import RFB_WEBDAV_URL, WebDavCrawler, download_file

SHARE_TOKEN = "YggdBLfdninEJX9"  # gitleaks:allow


def _expected_header(token: str) -> str:
    return "Basic " + base64.b64encode(f"{token}:".encode()).decode()


def _recording_client(seen: list[str | None]) -> httpx.Client:
    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.headers.get("Authorization"))
        if request.method == "PROPFIND":
            return httpx.Response(
                207,
                text=(
                    '<d:multistatus xmlns:d="DAV:">'
                    "<d:response><d:href>/public.php/webdav/Cnaes.zip</d:href>"
                    "<d:propstat><d:prop><d:getcontentlength>10</d:getcontentlength>"
                    "<d:resourcetype/></d:prop></d:propstat></d:response>"
                    "</d:multistatus>"
                ),
            )
        return httpx.Response(200, content=b"PK\x03\x04dados")

    return httpx.Client(transport=httpx.MockTransport(handler))


def test_default_source_is_the_current_rfb_share() -> None:
    assert RFB_WEBDAV_URL == "https://arquivos.receitafederal.gov.br/public.php/webdav"


def test_download_and_listing_authenticate_on_the_official_share(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("CNPYDGE_WEBDAV_TOKEN", raising=False)
    seen: list[str | None] = []
    client = _recording_client(seen)

    download_file(
        f"{RFB_WEBDAV_URL}/2026-12/Cnaes.zip", tmp_path / "c.zip", client=client
    )
    WebDavCrawler(client=client).catalog(base_url=RFB_WEBDAV_URL)

    assert len(seen) >= 2
    assert set(seen) == {_expected_header(SHARE_TOKEN)}


def test_token_from_environment_replaces_the_default(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CNPYDGE_WEBDAV_TOKEN", "outro")
    seen: list[str | None] = []

    download_file(
        f"{RFB_WEBDAV_URL}/2026-12/Cnaes.zip",
        tmp_path / "c.zip",
        client=_recording_client(seen),
    )

    assert seen[-1] == _expected_header("outro")


def test_token_is_never_sent_to_other_hosts(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("CNPYDGE_WEBDAV_TOKEN", "outro")
    monkeypatch.delenv("CNPYDGE_WEBDAV_URL", raising=False)
    seen: list[str | None] = []

    download_file(
        "https://exemplo.com/Cnaes.zip",
        tmp_path / "c.zip",
        client=_recording_client(seen),
    )

    assert set(seen) == {None}
