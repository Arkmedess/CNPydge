"""Testes unitários rigorosos para o crawler WebDAV e metadados de arquivos."""

import httpx
import pytest
from cnpydge.network import (
    NetworkPayloadError,
    RemoteFileMetadata,
    RetryPolicy,
    WebDavCrawler,
)

SAMPLE_ROOT_PROPFIND: str = """<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/public.php/webdav/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-01/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-03/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-02/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/outra_pasta_invalida/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
</d:multistatus>
"""

SAMPLE_PERIOD_PROPFIND: str = """<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/public.php/webdav/2026-03/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-03/subpasta/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-03/Empresas0.zip</d:href>
    <d:propstat>
      <d:prop>
        <d:getlastmodified>Tue, 10 Mar 2026 12:00:00 GMT</d:getlastmodified>
        <d:getcontentlength>104857600</d:getcontentlength>
        <d:resourcetype/>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-03/Estabelecimentos0.zip</d:href>
    <d:propstat>
      <d:prop>
        <d:getlastmodified>Tue, 10 Mar 2026 13:00:00 GMT</d:getlastmodified>
        <d:getcontentlength>52428800</d:getcontentlength>
        <d:resourcetype/>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/2026-03/leiame.txt</d:href>
    <d:propstat>
      <d:prop>
        <d:getlastmodified>Tue, 10 Mar 2026 14:00:00 GMT</d:getlastmodified>
        <d:getcontentlength>1024</d:getcontentlength>
        <d:resourcetype/>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>
"""


def test_remote_file_metadata_properties() -> None:
    """Verifica propriedades computadas do RemoteFileMetadata."""
    meta_zip = RemoteFileMetadata(
        name="Empresas0.zip",
        url="https://example.com/2026-03/Empresas0.zip",
        size_bytes=100,
        last_modified="Tue, 10 Mar 2026 12:00:00 GMT",
    )
    assert meta_zip.is_zip is True
    assert meta_zip.table_kind == "empresas"

    meta_txt = RemoteFileMetadata(
        name="leiame.txt",
        url="https://example.com/2026-03/leiame.txt",
        size_bytes=50,
    )
    assert meta_txt.is_zip is False
    assert meta_txt.table_kind is None


def test_list_available_periods_sorting_and_filtering() -> None:
    """Valida descoberta de períodos ordenada decrescente e filtrando diretórios inválidos."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "PROPFIND"
        return httpx.Response(200, text=SAMPLE_ROOT_PROPFIND)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav", token="dummy-token", client=client
    )

    periods: list[str] = crawler.list_available_periods()
    assert periods == ["2026-03", "2026-02", "2026-01"]


def test_list_files_by_period_parsing_and_filters() -> None:
    """Valida extração de metadados ignorando coleções e aplicando filtros."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "PROPFIND"
        assert "/2026-03/" in str(request.url)
        return httpx.Response(200, text=SAMPLE_PERIOD_PROPFIND)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav", token="dummy-token", client=client
    )

    # 1. Sem filtros: traz todos os arquivos, excluindo diretórios/coleções
    files: list[RemoteFileMetadata] = crawler.list_files_by_period("2026-03")
    assert len(files) == 3
    names: list[str] = [f.name for f in files]
    assert "Empresas0.zip" in names
    assert "Estabelecimentos0.zip" in names
    assert "leiame.txt" in names

    # 2. Filtro apenas zips
    zip_files: list[RemoteFileMetadata] = crawler.list_files_by_period(
        "2026-03", include_patterns=["*.zip"]
    )
    assert len(zip_files) == 2
    assert all(f.is_zip for f in zip_files)

    # 3. Filtro por tamanho mínimo (ignora txt pequeno)
    large_files: list[RemoteFileMetadata] = crawler.list_files_by_period(
        "2026-03", min_file_size=10_000
    )
    assert len(large_files) == 2


def test_crawler_raises_on_http_errors() -> None:
    """Garante que erros HTTP (ex.: 401 Unauthorized) falhem explicitamente em vez de retornar vazio."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text="Unauthorized", request=request)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav", token="invalid-token", client=client
    )

    with pytest.raises(httpx.HTTPStatusError):
        crawler.list_available_periods()
    with pytest.raises(httpx.HTTPStatusError):
        crawler.list_files_by_period("2026-03")


def test_crawler_xml_parse_errors_and_non_multistatus_raise() -> None:
    """Recusa XML malformado, caracteres ilegais e XML que não seja DAV:multistatus."""

    def malformed_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text="<xml><malformed>", request=request)

    client = httpx.Client(transport=httpx.MockTransport(malformed_handler))
    with WebDavCrawler(
        base_url="https://example.com/webdav", token="dummy", client=client
    ) as crawler:
        with pytest.raises(NetworkPayloadError):
            crawler.list_available_periods()
        with pytest.raises(NetworkPayloadError):
            crawler.list_files_by_period("2026-03")

    error_xml = '<?xml version="1.0"?><d:error xmlns:d="DAV:"><s:message xmlns:s="http://sabredav.org/ns">Manutencao</s:message></d:error>'
    err_client = httpx.Client(
        transport=httpx.MockTransport(lambda req: httpx.Response(200, text=error_xml, request=req))
    )
    with (
        WebDavCrawler(base_url="https://example.com/webdav", client=err_client) as err_crawler,
        pytest.raises(NetworkPayloadError, match="multistatus"),
    ):
        err_crawler.catalog()


def test_crawler_filter_exclude_and_max_size() -> None:
    """Testa filtros de exclusão e tamanho máximo."""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=SAMPLE_PERIOD_PROPFIND)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav", token="dummy", client=client
    )

    # Exclusão de Empresas
    filtered: list[RemoteFileMetadata] = crawler.list_files_by_period(
        "2026-03", exclude_patterns=["*Empresas*"]
    )
    assert not any("Empresas" in f.name for f in filtered)

    # Max file size
    small_files: list[RemoteFileMetadata] = crawler.list_files_by_period(
        "2026-03", max_file_size=2000
    )
    assert len(small_files) == 1
    assert small_files[0].name == "leiame.txt"
    crawler.close()


def test_crawler_catalog_auto_discovers_latest_period() -> None:
    """Prevenção de bug: Valida catalog() com seleção automática do período mais recente."""

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if url_str.rstrip("/").endswith("/webdav"):
            return httpx.Response(200, text=SAMPLE_ROOT_PROPFIND)
        if "2026-03" in url_str:
            return httpx.Response(200, text=SAMPLE_PERIOD_PROPFIND)
        return httpx.Response(404)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    with WebDavCrawler(
        base_url="https://example.com/webdav", token="token-pub", client=client
    ) as crawler:
        files = crawler.catalog(pattern="*.zip")
        assert len(files) == 2
        assert all(f.is_zip for f in files)
        assert files[0].name == "Empresas0.zip"


def test_crawler_catalog_with_explicit_period() -> None:
    """Garante que catalog(period=...) utilize o período especificado sem listar períodos."""

    def handler(request: httpx.Request) -> httpx.Response:
        assert "2026-03" in str(request.url)
        return httpx.Response(200, text=SAMPLE_PERIOD_PROPFIND)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    with WebDavCrawler(base_url="https://example.com/webdav", client=client) as crawler:
        files = crawler.catalog(period="2026-03", pattern="*Estabelecimentos*")
        assert len(files) == 1
        assert files[0].name == "Estabelecimentos0.zip"


def test_crawler_catalog_fallback_to_root_when_no_periods() -> None:
    """Cenário não-corriqueiro: Quando não há pastas YYYY-MM, catalog() lista diretamente a raiz."""
    root_files_xml = """<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/public.php/webdav/</d:href>
    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>
  </d:response>
  <d:response>
    <d:href>/public.php/webdav/EmpresasDireto.zip</d:href>
    <d:propstat>
      <d:prop>
        <d:getcontentlength>50000</d:getcontentlength>
        <d:resourcetype/>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>"""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=root_files_xml)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    with WebDavCrawler(base_url="https://example.com/webdav", client=client) as crawler:
        files = crawler.catalog(pattern="*.zip")
        assert len(files) == 1
        assert files[0].name == "EmpresasDireto.zip"
        assert files[0].size_bytes == 50000


def test_crawler_catalog_with_base_url_override() -> None:
    """Garante que a passagem de base_url em catalog() atualize o endpoint do crawler."""

    def handler(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        assert "novoprovider.gov.br" in url_str
        if "2026-03" in url_str:
            return httpx.Response(200, text=SAMPLE_PERIOD_PROPFIND)
        return httpx.Response(200, text=SAMPLE_ROOT_PROPFIND)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    with WebDavCrawler(base_url="https://antigo.gov.br", client=client) as crawler:
        files = crawler.catalog(base_url="https://novoprovider.gov.br/dados")
        assert crawler.base_url == "https://novoprovider.gov.br/dados"
        assert len(files) == 2


def test_crawler_catalog_fails_on_empty_remote_listing() -> None:
    """Recusa listagem remota vazia em catalog() em vez de retornar 0 arquivos com sucesso."""
    empty_multistatus = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<d:multistatus xmlns:d="DAV:">'
        "  <d:response>"
        "    <d:href>/public.php/webdav/</d:href>"
        "    <d:propstat><d:prop><d:resourcetype><d:collection/></d:resourcetype></d:prop></d:propstat>"
        "  </d:response>"
        "</d:multistatus>"
    )
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(207, text=empty_multistatus)
        )
    )
    with (
        WebDavCrawler(base_url="https://example.com/webdav", client=client) as crawler,
        pytest.raises(NetworkPayloadError, match="vazia|nenhum arquivo"),
    ):
        crawler.catalog()


def test_crawler_handles_malformed_file_size_in_xml() -> None:
    """Prevenção de bug: getcontentlength com texto inválido deve assumir 0 bytes sem crash."""
    xml_with_invalid_size = """<?xml version="1.0" encoding="utf-8"?>
<d:multistatus xmlns:d="DAV:">
  <d:response>
    <d:href>/public.php/webdav/2026-03/ArquivoTamanhoInvalido.zip</d:href>
    <d:propstat>
      <d:prop>
        <d:getcontentlength>NÃO_NUMÉRICO</d:getcontentlength>
        <d:resourcetype/>
      </d:prop>
      <d:status>HTTP/1.1 200 OK</d:status>
    </d:propstat>
  </d:response>
</d:multistatus>"""

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=xml_with_invalid_size)

    transport = httpx.MockTransport(handler)
    client = httpx.Client(transport=transport)
    with WebDavCrawler(base_url="https://example.com/webdav", client=client) as crawler:
        files = crawler.list_files_by_period("2026-03")
        assert len(files) == 1
        assert files[0].name == "ArquivoTamanhoInvalido.zip"
        assert files[0].size_bytes == 0


def test_crawler_retries_on_503_and_succeeds() -> None:
    """Garante retentativa com decorrelated jitter diante de erros HTTP 503 transitórios."""
    attempts = 0
    recorded_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts <= 2:
            return httpx.Response(503, text="Service Unavailable")
        return httpx.Response(200, text=SAMPLE_ROOT_PROPFIND)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    policy = RetryPolicy(
        max_attempts=4,
        base_delay_seconds=0.5,
        max_delay_seconds=10.0,
    )
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav",
        client=client,
        retry_policy=policy,
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )

    periods = crawler.list_available_periods()
    assert periods == ["2026-03", "2026-02", "2026-01"]
    assert attempts == 3
    assert len(recorded_delays) == 2
    assert recorded_delays[0] == 1.0
    assert recorded_delays[1] == 1.75


def test_crawler_retries_on_transport_error_and_succeeds() -> None:
    """Valida recuperação de falha de transporte (ConnectError) ao listar arquivos do período."""
    attempts = 0
    recorded_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ConnectError("Queda momentânea de TCP", request=request)
        return httpx.Response(200, text=SAMPLE_PERIOD_PROPFIND)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    policy = RetryPolicy(
        max_attempts=3,
        base_delay_seconds=0.25,
        max_delay_seconds=5.0,
    )
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav",
        client=client,
        retry_policy=policy,
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )

    files = crawler.list_files_by_period("2026-03", include_patterns=["*.zip"])
    assert len(files) == 2
    assert attempts == 2
    assert len(recorded_delays) == 1
    assert recorded_delays[0] == 0.5


def test_crawler_does_not_retry_on_401_unauthorized() -> None:
    """Garante falha imediata sem retry para status 4xx não-retentável (401 Unauthorized)."""
    attempts = 0
    recorded_delays: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(401, text="Unauthorized")

    client = httpx.Client(transport=httpx.MockTransport(handler))
    crawler = WebDavCrawler(
        base_url="https://example.com/webdav",
        token="invalid-token",
        client=client,
        retry_policy=RetryPolicy(max_attempts=4),
        sleep_fn=recorded_delays.append,
        random_fn=lambda: 0.5,
    )

    with pytest.raises(httpx.HTTPStatusError):
        crawler.list_available_periods()
    assert attempts == 1
    assert recorded_delays == []


@pytest.mark.parametrize(
    "hostile_xml",
    [
        (
            '<?xml version="1.0"?>'
            '<!DOCTYPE lolz [<!ENTITY lol "lol"><!ENTITY lol2 "&lol;&lol;&lol;&lol;">]>'
            '<d:multistatus xmlns:d="DAV:"><d:response><d:href>&lol2;</d:href></d:response></d:multistatus>'
        ),
        (
            '<?xml version="1.0"?>'
            '<!DOCTYPE multistatus SYSTEM "http://127.0.0.1/evil.dtd">'
            '<d:multistatus xmlns:d="DAV:"/>'
        ),
    ],
)
def test_crawler_rejects_hostile_xml_with_entities_or_dtd(hostile_xml: str) -> None:
    """Recusa XML WebDAV com DTD ou entidades expansivas (Billion Laughs / XXE)."""
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(207, text=hostile_xml)
        )
    )
    crawler = WebDavCrawler(base_url="https://example.com/webdav", client=client)

    with pytest.raises(NetworkPayloadError, match="DTD|entidade"):
        crawler.list_available_periods()

    with pytest.raises(NetworkPayloadError, match="DTD|entidade"):
        crawler.list_files_by_period("2026-03")


@pytest.mark.parametrize(
    "malicious_href",
    [
        "/public.php/webdav/2026-03/..",
        "/public.php/webdav/2026-03/.",
        "/public.php/webdav/2026-03/../Empresas0.zip",
        "/public.php/webdav/2026-03/..%2fEmpresas0.zip",
        "/public.php/webdav/2026-03/sub%2FEmpresas0.zip",
        "/public.php/webdav/2026-03/sub\\Empresas0.zip",
        "/public.php/webdav/2026-03/sub%5cEmpresas0.zip",
        "/public.php/webdav/2026-03/Empresas..0.zip",
        "/public.php/webdav/2026-03/Empresas0%00.zip",
        "/public.php/webdav/2026-03/Empresas0%0a.zip",
        "/public.php/webdav/2026-03/Empresas0%1b[31m.zip",
        "/public.php/webdav/2026-03/Empresas0\t.zip",
        "/public.php/webdav/2026-03/C:Empresas0.zip",
    ],
)
def test_crawler_rejects_unsafe_webdav_href_names(malicious_href: str) -> None:
    """Recusa href do servidor contendo '..', separadores ou caracteres de controle."""
    xml_body = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<d:multistatus xmlns:d="DAV:">'
        "  <d:response>"
        f"    <d:href>{malicious_href}</d:href>"
        "    <d:propstat><d:prop><d:getcontentlength>100</d:getcontentlength><d:resourcetype/></d:prop></d:propstat>"
        "  </d:response>"
        "</d:multistatus>"
    )
    client = httpx.Client(
        transport=httpx.MockTransport(lambda _req: httpx.Response(207, text=xml_body))
    )
    crawler = WebDavCrawler(base_url="https://example.com/webdav", client=client)

    with pytest.raises(NetworkPayloadError):
        crawler.list_files_by_period("2026-03")


def test_crawler_rejects_oversized_webdav_xml(monkeypatch: pytest.MonkeyPatch) -> None:
    """Recusa respostas XML WebDAV acima do teto defensivo antes do parse."""
    monkeypatch.setattr("cnpydge.network.crawler._MAX_WEBDAV_XML_BYTES", 64)
    client = httpx.Client(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(207, text=SAMPLE_PERIOD_PROPFIND)
        )
    )
    crawler = WebDavCrawler(base_url="https://example.com/webdav", client=client)

    with pytest.raises(NetworkPayloadError, match="limite"):
        crawler.list_files_by_period("2026-03")
