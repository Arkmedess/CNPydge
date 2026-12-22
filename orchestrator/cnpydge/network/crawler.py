"""Descoberta e catalogação de arquivos de dados abertos de CNPJ via WebDAV."""

import fnmatch
import os
import random
import time
import xml.etree.ElementTree as ET
from collections.abc import Callable
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Final, Self
from urllib.parse import quote, unquote, urlsplit
from xml.parsers import expat

import httpx

from cnpydge.logging import get_logger
from cnpydge.network.resilience import (
    NetworkPayloadError,
    RetryPolicy,
    execute_with_retry,
)
from cnpydge.network.rfb_source import share_auth_for

LOGGER = get_logger("cnpydge.network.crawler")
_MAX_WEBDAV_XML_BYTES: Final[int] = 8 * 1024 * 1024


def _has_control_chars(value: str) -> bool:
    """Detecta caracteres de controle ASCII (0x00-0x1F, 0x7F) e C1 (0x80-0x9F)."""
    return any(ord(ch) < 32 or 0x7F <= ord(ch) <= 0x9F for ch in value)


def _parse_safe_xml(xml_content: str) -> ET.Element:
    """Analisa XML WebDAV recusando DTDs, entidades expansivas e payloads abusivos."""
    raw_bytes = xml_content.encode("utf-8")
    if len(raw_bytes) > _MAX_WEBDAV_XML_BYTES:
        raise NetworkPayloadError(
            f"Resposta XML WebDAV excedeu o limite de {_MAX_WEBDAV_XML_BYTES} bytes.",
            recoverable=False,
        )

    def _reject_dtd_or_entity(*_args: Any) -> None:
        raise NetworkPayloadError(
            "XML WebDAV hostil recusado: DTD ou declaração de entidade não permitida.",
            recoverable=False,
        )

    guard = expat.ParserCreate()
    guard.StartDoctypeDeclHandler = _reject_dtd_or_entity
    guard.EntityDeclHandler = _reject_dtd_or_entity
    guard.UnparsedEntityDeclHandler = _reject_dtd_or_entity
    guard.NotationDeclHandler = _reject_dtd_or_entity
    guard.ExternalEntityRefHandler = _reject_dtd_or_entity
    try:
        guard.Parse(raw_bytes, True)
    except expat.ExpatError as err:
        raise ET.ParseError(str(err)) from err

    return ET.fromstring(xml_content)


def _extract_safe_href_segments(href: str) -> list[str]:
    """Extrai e valida cada segmento de caminho de um href WebDAV contra traversal e controle."""
    if _has_control_chars(href) or "\\" in href:
        raise NetworkPayloadError(
            "Href WebDAV recusado por conter separador inválido ou caractere de controle.",
            recoverable=False,
        )

    raw_path = urlsplit(href).path
    segments: list[str] = []
    for raw_segment in raw_path.split("/"):
        if not raw_segment:
            continue
        decoded = unquote(raw_segment)
        if (
            not decoded
            or decoded in {".", ".."}
            or ".." in decoded
            or "/" in decoded
            or "\\" in decoded
            or ":" in decoded
            or _has_control_chars(decoded)
        ):
            raise NetworkPayloadError(
                f"Nome remoto inseguro recusado na listagem WebDAV: {raw_segment!r}.",
                recoverable=False,
            )
        segments.append(decoded)
    return segments


DAV_NS: Final[dict[str, str]] = {
    "d": "DAV:",
    "oc": "http://owncloud.org/ns",
    "nc": "http://nextcloud.org/ns",
}

TABLE_PREFIX_MAP: Final[dict[str, str]] = {
    "empresa": "empresas",
    "estabele": "estabelecimentos",
    "socio": "socios",
    "simples": "simples",
    "cnae": "cnaes",
    "motivo": "motivos",
    "municipio": "municipios",
    "natureza": "naturezas",
    "pais": "paises",
    "qualifica": "qualificacoes",
}


@dataclass(frozen=True, slots=True)
class RemoteFileMetadata:
    """Metadados de arquivo público identificado no repositório WebDAV.

    Attributes:
        name: Nome do arquivo (ex.: 'Empresas0.zip').
        url: URL completa para download do recurso.
        size_bytes: Tamanho do arquivo em bytes.
        last_modified: Data/hora da última modificação reportada pelo servidor.
    """

    name: str
    url: str
    size_bytes: int
    last_modified: str | None = None

    @property
    def is_zip(self) -> bool:
        """Verifica se o recurso remoto é um arquivo compactado .zip.

        Returns:
            True se a extensão for '.zip' (case-insensitive), False caso contrário.
        """
        return self.name.lower().endswith(".zip")

    @property
    def table_kind(self) -> str | None:
        """Infere a tabela correspondente com base no prefixo do nome do arquivo.

        Returns:
            Identificador canônico da tabela (ex.: 'empresas', 'socios') ou None se não mapeado.
        """
        lower_name: str = self.name.lower()
        for prefix, table in TABLE_PREFIX_MAP.items():
            if prefix in lower_name:
                return table
        return None


class WebDavCrawler:
    """Serviço de descoberta e inspeção de arquivos em repositórios WebDAV/Nextcloud."""

    def __init__(
        self,
        base_url: str | None = None,
        token: str | None = None,
        client: httpx.Client | None = None,
        retry_policy: RetryPolicy | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        random_fn: Callable[[], float] = random.random,
    ) -> None:
        """Inicializa o crawler com autenticação por token público e política de retry.

        Args:
            base_url: URL base do endpoint WebDAV (ex: /public.php/webdav).
            token: Token de compartilhamento público.
            client: Instância opcional de httpx.Client (para injeção em testes).
            retry_policy: Política opcional de retentativas exponenciais.
            sleep_fn: Função de espera entre tentativas (para injeção em testes).
            random_fn: Função geradora de jitter aleatório [0.0, 1.0).
        """
        env_base_url: str = os.getenv("CNPYDGE_WEBDAV_URL") or ""
        self.base_url: str = (base_url or env_base_url).rstrip("/")
        self.token: str = token or os.getenv("CNPYDGE_WEBDAV_TOKEN") or ""
        self.auth: tuple[str, str] | None = (self.token, "") if self.token else None

        self._managed_client: bool = client is None
        self.client: httpx.Client = client or httpx.Client(timeout=60.0)
        self._retry_policy: RetryPolicy = retry_policy or RetryPolicy()
        self._sleep_fn: Callable[[float], None] = sleep_fn
        self._random_fn: Callable[[], float] = random_fn
        LOGGER.debug("WebDavCrawler inicializado para base_url='%s'", self.base_url)

    def _send_propfind(self, url: str) -> httpx.Response:
        """Executa requisição WebDAV PROPFIND com retentativas contra falhas transitórias."""

        def _request() -> httpx.Response:
            response = self.client.request(
                "PROPFIND",
                url,
                auth=self.auth or share_auth_for(url),
                headers={"Depth": "1"},
            )
            response.raise_for_status()
            return response

        return execute_with_retry(
            operation=_request,
            policy=self._retry_policy,
            operation_name=f"PROPFIND {url}",
            sleep_fn=self._sleep_fn,
            random_fn=self._random_fn,
        )

    def list_available_periods(self) -> list[str]:
        """Descobre todos os períodos (pastas YYYY-MM) disponíveis no repositório.

        Returns:
            Lista de períodos ordenados em ordem cronológica decrescente.
        """
        url = f"{self.base_url}/"
        LOGGER.info("Buscando períodos disponíveis no WebDAV: %s", url)

        try:
            response = self._send_propfind(url)
        except (httpx.HTTPStatusError, httpx.RequestError):
            LOGGER.exception(
                "Falha ao consultar períodos no WebDAV (%s)",
                url,
            )
            return []

        try:
            root = _parse_safe_xml(response.text)
        except ET.ParseError:
            LOGGER.exception("Falha de parsing XML ao listar períodos")
            return []

        periods: list[str] = []
        for href_elem in root.findall(".//d:href", DAV_NS):
            href: str = href_elem.text or ""
            if not href:
                continue
            parts: list[str] = _extract_safe_href_segments(href)
            if not parts:
                continue
            folder_name: str = parts[-1]
            if (
                len(folder_name) == 7
                and folder_name[4] == "-"
                and folder_name[:4].isdigit()
                and folder_name[5:].isdigit()
                and 1 <= int(folder_name[5:]) <= 12
            ):
                periods.append(folder_name)

        periods.sort(reverse=True)
        LOGGER.info("Períodos identificados (%d): %s", len(periods), periods)
        return periods

    def list_files_by_period(
        self,
        period: str = "",
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        min_file_size: int | None = None,
        max_file_size: int | None = None,
    ) -> list[RemoteFileMetadata]:
        """Lista os arquivos disponíveis para um período específico (ou raiz) aplicando filtros.

        Args:
            period: Período no formato YYYY-MM (ex.: '2026-03') ou vazio para a raiz.
            include_patterns: Padrões glob para inclusão (ex.: ['*.zip']).
            exclude_patterns: Padrões glob para exclusão.
            min_file_size: Tamanho mínimo em bytes.
            max_file_size: Tamanho máximo em bytes.

        Returns:
            Lista de metadados dos arquivos validados.
        """
        url = f"{self.base_url}/{period}/" if period else f"{self.base_url}/"
        LOGGER.info(
            "Listando arquivos WebDAV para o período '%s' em: %s", period or "raiz", url
        )

        try:
            response = self._send_propfind(url)
        except (httpx.HTTPStatusError, httpx.RequestError):
            LOGGER.exception(
                "Falha ao consultar arquivos do período '%s'",
                period or "raiz",
            )
            return []

        file_list: list[RemoteFileMetadata] = self._parse_webdav_response(
            response.text, period
        )
        return self._apply_filters(
            file_list,
            include_patterns=include_patterns,
            exclude_patterns=exclude_patterns,
            min_file_size=min_file_size,
            max_file_size=max_file_size,
        )

    def catalog(
        self,
        base_url: str | None = None,
        pattern: str = "*.zip",
        period: str | None = None,
    ) -> list[RemoteFileMetadata]:
        """Descobre e cataloga arquivos do repositório WebDAV.

        Args:
            base_url: URL base opcional para sobrescrever o endpoint configurado.
            pattern: Padrão glob de arquivos a incluir (padrão: '*.zip').
            period: Período específico no formato YYYY-MM. Se omitido, utiliza o mais recente.

        Returns:
            Lista de metadados dos arquivos remotos identificados.
        """
        if base_url:
            self.base_url = base_url.rstrip("/")

        target_period = period
        if not target_period:
            periods = self.list_available_periods()
            if periods:
                target_period = periods[0]

        return self.list_files_by_period(
            target_period or "", include_patterns=[pattern]
        )

    def _parse_webdav_response(
        self,
        xml_content: str,
        period: str,
    ) -> list[RemoteFileMetadata]:
        """Processa a resposta XML de um PROPFIND e extrai metadados dos arquivos.

        Args:
            xml_content: Conteúdo textual XML recebido na resposta HTTP multistatus.
            period: Subdiretório/período correspondente (ex.: '2026-03').

        Returns:
            Lista de instâncias imutáveis de RemoteFileMetadata dos arquivos válidos.
        """
        files: list[RemoteFileMetadata] = []
        try:
            root: ET.Element = _parse_safe_xml(xml_content)
        except ET.ParseError:
            LOGGER.exception("XML inválido recebido do WebDAV")
            return []

        for resp in root.findall("d:response", DAV_NS):
            href: str | None = resp.findtext("d:href", namespaces=DAV_NS)
            if not href:
                continue

            segments = _extract_safe_href_segments(href)
            name: str = segments[-1] if segments else ""
            resource_type: ET.Element | None = resp.find(".//d:resourcetype", DAV_NS)
            is_collection: bool = (
                resource_type is not None
                and resource_type.find("d:collection", DAV_NS) is not None
            )

            # Ignora pastas/coleções e entradas vazias
            if not name or is_collection:
                continue

            last_modified: str | None = resp.findtext(
                ".//d:getlastmodified", namespaces=DAV_NS
            )
            size_bytes_raw: str | None = resp.findtext(
                ".//d:getcontentlength", namespaces=DAV_NS
            )
            size_bytes: int = (
                int(size_bytes_raw)
                if size_bytes_raw and size_bytes_raw.isdigit()
                else 0
            )

            encoded_name = quote(name)
            file_url = (
                f"{self.base_url}/{period}/{encoded_name}"
                if period
                else f"{self.base_url}/{encoded_name}"
            )
            files.append(
                RemoteFileMetadata(
                    name=name,
                    url=file_url,
                    size_bytes=size_bytes,
                    last_modified=last_modified,
                )
            )

        return files

    @staticmethod
    def _apply_filters(
        files: list[RemoteFileMetadata],
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        min_file_size: int | None = None,
        max_file_size: int | None = None,
    ) -> list[RemoteFileMetadata]:
        """Aplica filtros de tamanho e padrões glob à lista de arquivos em passada única.

        Args:
            files: Lista de metadados dos arquivos remotos a filtrar.
            include_patterns: Padrões glob inclusivos (ex.: ['*.zip']).
            exclude_patterns: Padrões glob exclusivos para descartar.
            min_file_size: Tamanho mínimo em bytes (inclusive).
            max_file_size: Tamanho máximo em bytes (inclusive).

        Returns:
            Lista filtrada de RemoteFileMetadata aderente a todos os critérios.
        """

        def matches(f: RemoteFileMetadata) -> bool:
            if include_patterns and not any(
                fnmatch.fnmatch(f.name, p) for p in include_patterns
            ):
                return False
            if exclude_patterns and any(
                fnmatch.fnmatch(f.name, p) for p in exclude_patterns
            ):
                return False
            if min_file_size is not None and f.size_bytes < min_file_size:
                return False
            return not (max_file_size is not None and f.size_bytes > max_file_size)

        return [f for f in files if matches(f)]

    def close(self) -> None:
        """Encerra conexões abertas caso o client seja gerenciado pela instância."""
        if self._managed_client:
            self.client.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()
