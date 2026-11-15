"""Submódulo de rede, descoberta WebDAV, resiliência e download concorrente do CNPydge."""

from cnpydge.network.crawler import RemoteFileMetadata, WebDavCrawler
from cnpydge.network.downloader import download_file, download_files_concurrently
from cnpydge.network.resilience import NetworkPayloadError, RetryPolicy

__all__: list[str] = [
    "NetworkPayloadError",
    "RemoteFileMetadata",
    "RetryPolicy",
    "WebDavCrawler",
    "download_file",
    "download_files_concurrently",
]
