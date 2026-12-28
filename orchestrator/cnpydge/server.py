"""API HTTP somente leitura sobre a base de consulta."""

import hmac
import importlib
import json
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Annotated, Any, Final

from cnpydge import _core
from cnpydge.logging import get_logger
from cnpydge.query import open_company_store, open_readonly, search_by_name
from cnpydge.sinks.serving_base import COMPANY_STORE_FILE, SEARCH_TABLE

try:
    from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
    from fastapi import Path as PathParam
except ModuleNotFoundError as exc:
    raise RuntimeError(
        "Dependências da API ausentes. Instale com 'pip install \"cnpydge[server]\"'."
    ) from exc

LOGGER = get_logger("cnpydge.server")

MAX_PAGE_SIZE: Final = 100
MAX_CONCURRENT_REQUESTS: Final = 64
_CODE_TABLES: Final = (
    "cnaes",
    "motivos",
    "municipios",
    "naturezas",
    "paises",
    "qualificacoes",
)
_LOOPBACK_HOSTS: Final = ("127.0.0.1", "::1", "localhost")
_COLUMNS: Final = (
    "cnpj_basico",
    "cnpj_ordem",
    "cnpj_dv",
    "matriz_filial",
    "uf",
    "municipio",
    "bairro",
    "cnae_fiscal_principal",
    "data_inicio_atividade",
    "porte",
    "natureza_juridica",
    "capital_social",
    "simples",
    "mei",
    "tem_telefone",
    "tem_email",
    "telefone_empresas",
)


@dataclass(frozen=True, slots=True)
class Snapshot:
    """Base de um mês, aberta para leitura."""

    path: Path
    conn: Any
    store: _core.CompanyStore


class CurrentBase:
    """Acompanha o link `atual`: quando a rodada publica outro mês, passa a ler o novo.

    Pedidos em andamento terminam na base em que começaram.
    """

    def __init__(self, base_dir: str | Path) -> None:
        self._link = Path(base_dir)
        self._lock = threading.Lock()
        self._snapshot = self._open(self._link.resolve())

    @staticmethod
    def _open(path: Path) -> Snapshot:
        return Snapshot(
            path=path,
            conn=open_readonly(path / "cnpj.duckdb"),
            store=open_company_store(path / COMPANY_STORE_FILE),
        )

    def get(self) -> Snapshot:
        """Base publicada agora; se a nova não abrir, continua na anterior."""
        path = self._link.resolve()
        if path == self._snapshot.path:
            return self._snapshot
        with self._lock:
            if path != self._snapshot.path:
                try:
                    self._snapshot = self._open(path)
                    LOGGER.info("Base trocada para '%s'.", path.name)
                except Exception:
                    LOGGER.exception("Base nova não abriu; mantida a anterior.")
        return self._snapshot


@dataclass(frozen=True, slots=True)
class Filters:
    """Filtros da listagem; todos opcionais e combinados com E."""

    uf: Annotated[str | None, Query(pattern="^[A-Za-z]{2}$")] = None
    municipio: Annotated[int | None, Query(ge=0, le=65535)] = None
    cnae: Annotated[int | None, Query(ge=0, le=9999999)] = None
    porte: Annotated[int | None, Query(ge=0, le=255)] = None
    natureza_juridica: Annotated[int | None, Query(ge=0, le=65535)] = None
    simples: bool | None = None
    mei: bool | None = None
    tem_telefone: bool | None = None
    tem_email: bool | None = None
    capital_min: Annotated[float | None, Query(ge=0, allow_inf_nan=False)] = None
    capital_max: Annotated[float | None, Query(ge=0, allow_inf_nan=False)] = None
    aberta_desde: Annotated[
        int | None, Query(ge=18000101, le=99991231, description="AAAAMMDD")
    ] = None

    def to_sql(self) -> tuple[list[str], list[Any]]:
        """Condições com `?` e os valores correspondentes."""
        candidates = (
            ("uf = ?", self.uf.upper() if self.uf else None),
            ("municipio = ?", self.municipio),
            ("cnae_fiscal_principal = ?", self.cnae),
            ("porte = ?", self.porte),
            ("natureza_juridica = ?", self.natureza_juridica),
            ("simples = ?", self.simples),
            ("mei = ?", self.mei),
            ("tem_telefone = ?", self.tem_telefone),
            ("tem_email = ?", self.tem_email),
            ("capital_social >= ?", self.capital_min),
            ("capital_social <= ?", self.capital_max),
            ("data_inicio_atividade >= ?", self.aberta_desde),
        )
        active = [(sql, value) for sql, value in candidates if value is not None]
        return [sql for sql, _ in active], [value for _, value in active]


class StaleCursorError(ValueError):
    """O marcador de página veio de outra base."""


def list_companies(
    snapshot: Snapshot, filters: Filters, cursor: str | None, limit: int
) -> dict[str, Any]:
    """Uma página de estabelecimentos ativos, na ordem gravada: UF, atividade e município.

    Seguir a ordem física deixa a consulta parar assim que a página enche; ordenar por outra
    coluna leria a base inteira nos filtros amplos (1,7 s contra 2 ms). O marcador é a posição
    na tabela, válida só para a base em que nasceu.

    Raises:
        StaleCursorError: Se a base tiver sido trocada desde a página anterior.
    """
    conditions, values = filters.to_sql()
    if cursor is not None:
        month, _, position = cursor.rpartition(".")
        if month != snapshot.path.name:
            raise StaleCursorError(
                "A base foi atualizada: recomece da primeira página."
            )
        conditions.append("rowid > ?")
        values.append(int(position))
    where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
    # Sem ORDER BY de propósito: o DuckDB preserva a ordem de inserção.
    rows = (
        snapshot.conn.cursor()
        .execute(
            f"SELECT rowid, {', '.join(_COLUMNS)} FROM {SEARCH_TABLE} {where} LIMIT ?",
            [*values, limit + 1],
        )
        .fetchall()
    )
    page = rows[:limit]
    items = [dict(zip(_COLUMNS, row[1:], strict=True)) for row in page]
    for item in items:
        ficha = json.loads(snapshot.store.get(item["cnpj_basico"]) or b"{}")
        item["razao_social"] = ficha.get("razao_social", "")
    more = len(rows) > limit
    return {
        "items": items,
        "next_cursor": f"{snapshot.path.name}.{page[-1][0]}" if more else None,
    }


def find_company(snapshot: Snapshot, cnpj: str) -> bytes | None:
    """Ficha em JSON pelo CNPJ básico ou completo; o completo precisa existir na empresa."""
    ficha = snapshot.store.get(cnpj[:8])
    if ficha is None or len(cnpj) == 8:
        return ficha
    branch = f'"cnpj_ordem":"{cnpj[8:12]}","cnpj_dv":"{cnpj[12:]}"'
    return ficha if branch.encode() in ficha else None


def create_app(base_dir: str | Path, *, api_key: str | None = None) -> FastAPI:
    """Cria a API sobre a pasta publicada (`dados/atual`).

    Com `api_key`, toda rota de dados exige `Authorization: Bearer <chave>`.
    """
    base = CurrentBase(base_dir)

    def authorize(request: Request) -> None:
        if api_key is None:
            return
        received = request.headers.get("authorization", "")
        if not hmac.compare_digest(received.encode(), f"Bearer {api_key}".encode()):
            raise HTTPException(401, "Chave de acesso ausente ou inválida.")

    app = FastAPI(title="CNPydge", version=_core.version())
    guarded = [Depends(authorize)]

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "base": base.get().path.name}

    @app.get("/v1/companies/{cnpj}", dependencies=guarded)
    def company(
        cnpj: Annotated[
            str, PathParam(pattern="^[0-9A-Za-z]{8}([0-9A-Za-z]{4}[0-9]{2})?$")
        ],
    ) -> Response:
        ficha = find_company(base.get(), cnpj.upper())
        if ficha is None:
            raise HTTPException(404, "CNPJ não encontrado.")
        return Response(ficha, media_type="application/json")

    @app.get("/v1/companies", dependencies=guarded)
    def companies(
        filters: Annotated[Filters, Depends()],
        cursor: Annotated[str | None, Query(pattern=r"^[\w-]{1,40}\.\d{1,12}$")] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
    ) -> dict[str, Any]:
        try:
            return list_companies(base.get(), filters, cursor, limit)
        except StaleCursorError as exc:
            raise HTTPException(409, str(exc)) from None

    @app.get("/v1/search", dependencies=guarded)
    def search(
        q: Annotated[str, Query(min_length=2, max_length=100)],
        limit: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = 50,
    ) -> dict[str, Any]:
        snapshot = base.get()
        found = search_by_name(
            snapshot.conn.cursor(), q, limit=limit, store=snapshot.store
        )
        names = ("cnpj_basico", "cnpj_ordem", "razao_social")
        return {"items": [dict(zip(names, row, strict=True)) for row in found]}

    @app.get("/v1/codes/{table}", dependencies=guarded)
    def codes(
        table: Annotated[str, PathParam(pattern=f"^({'|'.join(_CODE_TABLES)})$")],
    ) -> dict[int, str]:
        cursor = base.get().conn.cursor()
        return dict(cursor.execute(f"SELECT codigo, descricao FROM {table}").fetchall())

    return app


def serve(base_dir: str | Path, *, host: str, port: int, api_key: str | None) -> None:
    """Sobe a API até receber um sinal de parada.

    Raises:
        ValueError: Se for aceitar conexões de fora da máquina sem chave de acesso.
    """
    if host not in _LOOPBACK_HOSTS and not api_key:
        raise ValueError(
            "Para aceitar conexões de fora da máquina, defina CNPYDGE_API_KEY."
        )
    importlib.import_module("uvicorn").run(
        create_app(base_dir, api_key=api_key),
        host=host,
        port=port,
        limit_concurrency=MAX_CONCURRENT_REQUESTS,
        # Os endereços pedidos trazem nomes de pessoas: não vão para o log.
        access_log=False,
        server_header=False,
        log_level="warning",
    )
