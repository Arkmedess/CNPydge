"""Envio ao bucket: o ponteiro só muda no fim e nada fica pela metade."""

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import boto3
import pytest
from cnpydge import object_storage
from cnpydge.object_storage import Bucket, upload_month
from moto import mock_aws

URL = "s3://cnpj/base-rf"


@pytest.fixture
def s3(monkeypatch: pytest.MonkeyPatch) -> Iterator[Any]:
    for name in ("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"):
        monkeypatch.setenv(name, "teste")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    with mock_aws():
        client = boto3.client("s3")
        client.create_bucket(Bucket="cnpj")
        yield client


def _month(root: Path, name: str, size: int = 10) -> Path:
    folder = root / name
    folder.mkdir()
    (folder / "cnpj.duckdb").write_bytes(name.encode())
    (folder / "fichas.bin").write_bytes(b"f" * size)
    (folder / "empresas0.parquet").write_bytes(b"p")
    (folder / "cnaes.parquet").write_bytes(b"c")
    (folder / "catalog.json").write_text("{}", encoding="utf-8")
    return folder


def _keys(s3: Any) -> set[str]:
    objects = s3.list_objects_v2(Bucket="cnpj").get("Contents", [])
    return {item["Key"].removeprefix("base-rf/") for item in objects}


def test_envia_base_mudancas_e_parquets_particionados(s3: Any, tmp_path: Path) -> None:
    month = _month(tmp_path, "2026-12")
    (tmp_path / "mudancas").mkdir()
    (tmp_path / "mudancas" / "2026-12.parquet").write_bytes(b"m")
    (tmp_path / "atual").symlink_to("2026-12")

    upload_month(tmp_path / "atual", URL, parquets=True)

    assert _keys(s3) == {
        "atual.json",
        "base/2026-12/cnpj.duckdb",
        "base/2026-12/fichas.bin",
        "mudancas/2026-12.parquet",
        "snapshot=2026-12/catalog.json",
        "snapshot=2026-12/table=cnaes/cnaes.parquet",
        "snapshot=2026-12/table=empresas/empresas0.parquet",
    }
    pointer = json.loads(
        s3.get_object(Bucket="cnpj", Key="base-rf/atual.json")["Body"].read()
    )
    assert (pointer["mes"], pointer["anterior"]) == ("2026-12", None)
    first = pointer["arquivos"][0]
    assert first["tamanho_bytes"] == (month / "cnpj.duckdb").stat().st_size
    assert len(first["sha256"]) == 64


def test_mantem_so_a_base_atual_e_a_anterior(s3: Any, tmp_path: Path) -> None:
    for name in ("2026-10", "2026-11", "2026-12", "2026-12"):
        folder = tmp_path / name
        upload_month(folder if folder.is_dir() else _month(tmp_path, name), URL)
    assert {k for k in _keys(s3) if k.endswith("fichas.bin")} == {
        "base/2026-11/fichas.bin",
        "base/2026-12/fichas.bin",
    }


def test_reenvio_pula_o_que_ja_esta_igual(
    s3: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    month = _month(tmp_path, "2026-12")
    upload_month(month, URL)
    (month / "cnpj.duckdb").write_bytes(b"2026-99")
    before = s3.head_object(Bucket="cnpj", Key="base-rf/base/2026-12/fichas.bin")
    monkeypatch.setattr(object_storage, "_PART_SIZE", 1)
    upload_month(month, URL)
    after = s3.head_object(Bucket="cnpj", Key="base-rf/base/2026-12/fichas.bin")
    assert before["LastModified"] == after["LastModified"]
    body = s3.get_object(Bucket="cnpj", Key="base-rf/base/2026-12/cnpj.duckdb")["Body"]
    assert body.read() == b"2026-99"


def test_falha_no_meio_nao_deixa_partes_nem_troca_o_ponteiro(
    s3: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(object_storage, "_PART_SIZE", 5 * 1024 * 1024)
    upload_month(_month(tmp_path, "2026-11"), URL)
    month = _month(tmp_path, "2026-12", size=12 * 1024 * 1024)
    from botocore.client import BaseClient
    from botocore.exceptions import EndpointConnectionError

    original = BaseClient._make_api_call
    calls: list[str] = []

    def _broken(self: Any, name: str, params: dict[str, Any]) -> Any:
        calls.append(name)
        if name == "UploadPart" and params["PartNumber"] == 2:
            raise EndpointConnectionError(endpoint_url="https://x")
        return original(self, name, params)

    monkeypatch.setattr(BaseClient, "_make_api_call", _broken)
    with pytest.raises(RuntimeError, match="Envio para o bucket falhou"):
        upload_month(month, URL)
    monkeypatch.undo()
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "teste")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "teste")

    assert "CreateMultipartUpload" in calls and "AbortMultipartUpload" in calls
    assert not s3.list_multipart_uploads(Bucket="cnpj").get("Uploads")
    pointer = json.loads(
        s3.get_object(Bucket="cnpj", Key="base-rf/atual.json")["Body"].read()
    )
    assert pointer["mes"] == "2026-11"


def test_base_incompleta_ou_fora_do_padrao_e_recusada(tmp_path: Path) -> None:
    month = _month(tmp_path, "2026-12")
    (month / "fichas.bin").unlink()
    with pytest.raises(FileNotFoundError, match="ausente"):
        upload_month(month, URL)
    with pytest.raises(ValueError, match="nome do mês"):
        upload_month(tmp_path, URL)
    only_base = _month(tmp_path, "2026-11")
    for path in only_base.glob("*.parquet"):
        path.unlink()
    with pytest.raises(FileNotFoundError, match="Nenhum Parquet"):
        upload_month(only_base, URL, parquets=True)


@pytest.mark.parametrize("url", ["https://x/y", "s3://", "s3://a:b@c/d", "bucket"])
def test_destino_invalido(url: str) -> None:
    with pytest.raises(ValueError, match="s3://"):
        Bucket.parse(url)
