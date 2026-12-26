"""Testes da conversão direta de ZIP para Parquet, sem CSV intermediário em disco."""

import zipfile
from pathlib import Path

import cnpydge
import pyarrow.parquet as pq
import pytest
from cnpydge.pipeline.zip_direct_converter import convert_zip_to_parquet

CSV = "\n".join(
    f'"{i:08}";"MARIA SILVA {i} 12345678901";"2135";"50";"1,00";"01";""'
    for i in range(2000)
).encode()


def _write_zip(path: Path, compression: int = zipfile.ZIP_DEFLATED) -> Path:
    with zipfile.ZipFile(path, "w", compression) as archive:
        archive.writestr("K3241.EMPRECSV", CSV)
    return path


@pytest.mark.parametrize("compression", [zipfile.ZIP_DEFLATED, zipfile.ZIP_STORED])
def test_direct_conversion_matches_csv_conversion(
    tmp_path: Path, compression: int
) -> None:
    csv_path = tmp_path / "empresas.csv"
    csv_path.write_bytes(CSV)
    cnpydge.to_parquet(csv_path, tmp_path / "csv.parquet", "empresas")

    rows, csv_bytes = convert_zip_to_parquet(
        _write_zip(tmp_path / "Empresas0.zip", compression),
        tmp_path / "zip.parquet",
        "empresas",
    )

    assert (rows, csv_bytes) == (2000, len(CSV))
    direct = pq.read_table(tmp_path / "zip.parquet")
    assert direct.equals(pq.read_table(tmp_path / "csv.parquet"))
    assert direct["razao_social"][7].as_py() == "MARIA SILVA 7 ***456789**"


def test_corrupted_content_is_refused_without_leaving_output(tmp_path: Path) -> None:
    zip_path = _write_zip(tmp_path / "Empresas0.zip")
    data = bytearray(zip_path.read_bytes())
    data[200] ^= 0xFF
    zip_path.write_bytes(data)

    with pytest.raises(RuntimeError):
        convert_zip_to_parquet(zip_path, tmp_path / "zip.parquet", "empresas")
    assert not (tmp_path / "zip.parquet").exists()


def test_other_compression_and_extra_members_are_refused(tmp_path: Path) -> None:
    other = _write_zip(tmp_path / "bzip2.zip", zipfile.ZIP_BZIP2)
    with pytest.raises(ValueError, match="Compressão não suportada"):
        convert_zip_to_parquet(other, tmp_path / "saida.parquet", "empresas")

    double = _write_zip(tmp_path / "double.zip")
    with zipfile.ZipFile(double, "a") as archive:
        archive.writestr("outro.csv", b"x")
    with pytest.raises(ValueError, match="2 membros"):
        convert_zip_to_parquet(double, tmp_path / "saida.parquet", "empresas")
