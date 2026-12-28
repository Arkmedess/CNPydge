"""Download de um único arquivo em várias conexões, para origens que limitam cada conexão."""

import re
import shutil
import threading
from collections.abc import Callable
from concurrent.futures import FIRST_EXCEPTION, ThreadPoolExecutor, wait
from dataclasses import dataclass
from itertools import pairwise
from pathlib import Path
from typing import Any

import httpx

from cnpydge.logging import get_logger
from cnpydge.network.resilience import NetworkPayloadError

LOGGER = get_logger("cnpydge.network.parallel_download")

# Partes menores fariam pedidos demais por minuto, e a Receita passa a recusá-los.
MIN_SEGMENT_BYTES: int = 32 * 1024 * 1024

Retry = Callable[[Callable[[], None], str], None]


@dataclass(frozen=True, slots=True)
class Segment:
    """Intervalo de bytes (inclusivo) e o arquivo próprio onde ele é gravado."""

    start: int
    end: int
    path: Path

    @property
    def missing_from(self) -> int:
        """Primeiro byte que ainda falta baixar."""
        return self.start + (self.path.stat().st_size if self.path.is_file() else 0)

    @property
    def is_complete(self) -> bool:
        """Indica se o arquivo do segmento tem exatamente o tamanho planejado."""
        return self.missing_from == self.end + 1


@dataclass(slots=True)
class ConnectionBudget:
    """Conexões permitidas por arquivo.

    Quando a origem recusa, os próximos arquivos grandes vão em uma conexão: primeiro um, e o
    dobro a cada nova recusa. As recusas são passageiras, mas insistir logo as prolonga.
    """

    connections: int = 1
    _resting: int = 0
    _next_rest: int = 1

    def refuse(self) -> None:
        """Registra uma recusa e define quantos arquivos esperar."""
        self._resting = self._next_rest
        self._next_rest *= 2

    def take_turn(self) -> bool:
        """Diz se o próximo arquivo pode usar várias conexões, descontando a espera."""
        if self._resting == 0:
            return True
        self._resting -= 1
        return False


def plan_segments(
    dest_path: Path, offset: int, size: int, connections: int
) -> list[Segment]:
    """Divide o que falta em partes iguais; o nome traz o intervalo para nunca misturar cortes."""
    remaining = size - offset
    count = min(connections, remaining // MIN_SEGMENT_BYTES)
    if count < 2:
        return []
    bounds = [offset + remaining * index // count for index in range(count + 1)]
    return [
        Segment(
            start,
            stop - 1,
            dest_path.parent / f"{dest_path.name}.{start}-{stop - 1}.part",
        )
        for start, stop in pairwise(bounds)
    ]


class ParallelDownload:
    """Baixa as partes em paralelo e devolve o trecho contínuo já obtido."""

    def __init__(
        self,
        client: httpx.Client,
        url: str,
        auth: Any,
        size: int,
        chunk_size: int,
        retry: Retry,
        on_progress: Callable[[int, int | None], None] | None,
    ) -> None:
        """Guarda a origem e as políticas usadas por todas as partes."""
        self._client = client
        self._url = url
        self._auth = auth
        self._size = size
        self._chunk_size = chunk_size
        self._retry = retry
        self._on_progress = on_progress
        self._stop = threading.Event()
        self._lock = threading.Lock()
        self._done = 0
        self._etag: str | None = None

    def fill(self, dest_path: Path, part_path: Path, budget: ConnectionBudget) -> bool:
        """Preenche `part_path` em paralelo; False indica que falta concluir com uma conexão."""
        offset = part_path.stat().st_size if part_path.is_file() else 0
        segments = plan_segments(dest_path, offset, self._size, budget.connections)
        if segments and not budget.take_turn():
            segments = []
        self._discard_leftovers(dest_path, part_path, keep={s.path for s in segments})
        if not segments:
            return False

        self._done = offset + sum(s.missing_from - s.start for s in segments)
        failure = self._run(segments, workers=len(segments))
        if failure is not None:
            LOGGER.warning(
                "Download de '%s' em %d conexões falhou (%s); continuando com uma.",
                dest_path.name,
                len(segments),
                failure,
            )
            if isinstance(failure, NetworkPayloadError | httpx.HTTPStatusError):
                budget.refuse()
            failure = self._run(segments, workers=1)
        _join_contiguous(segments, part_path)
        self._discard_leftovers(dest_path, part_path, keep=set())
        return failure is None

    def _run(self, segments: list[Segment], workers: int) -> Exception | None:
        """Baixa o que falta das partes; na primeira falha, manda as outras pararem."""
        self._stop.clear()
        with ThreadPoolExecutor(max_workers=workers) as executor:
            try:
                futures = [
                    executor.submit(
                        self._retry,
                        lambda segment=segment: self._fetch(
                            segment, insist=workers == 1
                        ),
                        f"GET {segment.path.name}",
                    )
                    for segment in segments
                ]
                wait(futures, return_when=FIRST_EXCEPTION)
            finally:
                self._stop.set()
        # Com todas as threads encerradas, um erro real tem prioridade sobre a parada pedida.
        for future in futures:
            error = future.exception()
            if error is None:
                continue
            if not isinstance(error, httpx.HTTPError | NetworkPayloadError):
                raise error
            return error
        return (
            None
            if all(s.is_complete for s in segments)
            else NetworkPayloadError("incompleto")
        )

    def _fetch(self, segment: Segment, insist: bool) -> None:
        """Baixa (ou retoma) uma parte, conferindo intervalo e versão antes de gravar.

        Com `insist` desligado, uma recusa não é repetida: insistir em paralelo só a agrava.
        """
        start = segment.missing_from
        if start == segment.end + 1 or self._stop.is_set():
            return
        if start > segment.end + 1:
            segment.path.unlink()
            start = segment.start
        headers = {"Range": f"bytes={start}-{segment.end}"}
        with self._client.stream(
            "GET", self._url, auth=self._auth, headers=headers
        ) as response:
            response.raise_for_status()
            if (
                response.status_code != 206
                or response.headers.get("Content-Range")
                != f"bytes {start}-{segment.end}/{self._size}"
                or not self._is_same_version(response.headers.get("ETag"))
            ):
                received = response.headers.get("Content-Type", "tipo não informado")
                raise NetworkPayloadError(
                    "A origem não devolveu a parte pedida "
                    f"(HTTP {response.status_code}, {received}).",
                    recoverable=insist,
                )
            with segment.path.open("ab") as handle:
                for chunk in response.iter_bytes(self._chunk_size):
                    if self._stop.is_set():
                        return
                    handle.write(chunk)
                    self._report(len(chunk), self._size)
        if not segment.is_complete:
            raise NetworkPayloadError("Parte recebida com tamanho diferente do pedido.")

    def _is_same_version(self, etag: str | None) -> bool:
        """Confere se todas as partes vêm da mesma versão do arquivo remoto."""
        with self._lock:
            self._etag = self._etag or etag
            return etag == self._etag

    def _report(self, received: int, total: int) -> None:
        with self._lock:
            self._done += received
            if self._on_progress is not None:
                self._on_progress(self._done, total)

    @staticmethod
    def _discard_leftovers(dest_path: Path, part_path: Path, keep: set[Path]) -> None:
        """Remove partes de outros cortes e recusa links simbólicos no lugar delas."""
        pattern = re.compile(re.escape(dest_path.name) + r"\.\d+-\d+\.part")
        for candidate in dest_path.parent.iterdir():
            if candidate == part_path or not pattern.fullmatch(candidate.name):
                continue
            if candidate.is_symlink():
                raise ValueError(
                    f"Destino de download recusado por ser link simbólico: '{candidate}'."
                )
            if candidate not in keep:
                candidate.unlink()


def _join_contiguous(segments: list[Segment], part_path: Path) -> None:
    """Acrescenta ao `.part` as partes em sequência, até a primeira que estiver incompleta."""
    for segment in segments:
        if segment.missing_from > segment.end + 1 or not segment.path.is_file():
            return
        complete = segment.is_complete
        if part_path.is_file():
            with part_path.open("ab") as target, segment.path.open("rb") as source:
                shutil.copyfileobj(source, target, 1024 * 1024)
            segment.path.unlink()
        else:
            segment.path.replace(part_path)
        if not complete:
            return
