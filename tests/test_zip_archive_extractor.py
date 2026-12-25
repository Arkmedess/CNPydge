"""Testes unitários rigorosos para o extrator atômico de arquivos ZIP da RFB."""

import shutil
import struct
import zipfile
import zlib
from collections import namedtuple
from pathlib import Path

import pytest
from cnpydge.pipeline.zip_archive_extractor import StandardZipArchiveExtractor


def test_extract_valid_zip_archive(tmp_path: Path) -> None:
    """Garante que um arquivo ZIP válido da RFB tenha seu CSV extraído com sucesso."""
    zip_path = tmp_path / "Empresas0.zip"
    dest_dir = tmp_path / "extracted"

    # Cria um arquivo zip sintético simulando a RFB
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("K3241.K03200Y0.D40810.EMPRECSV", '"12345678";"EMPRESA TESTE";"2062"\n')

    extractor = StandardZipArchiveExtractor()
    extracted_csv = extractor.extract_csv_from_zip(zip_path, dest_dir)

    assert extracted_csv.is_file()
    assert extracted_csv.suffix == ".csv"
    assert "EMPRESA TESTE" in extracted_csv.read_text(encoding="utf-8")


def test_extract_corrupted_zip_raises_bad_zip_file_without_residue(tmp_path: Path) -> None:
    """Prevenção de bug: Valida que ZIPs truncados ou corrompidos não deixam lixo temporário (.tmp)."""
    corrupted_zip = tmp_path / "corrompido.zip"
    dest_dir = tmp_path / "extracted"
    # Escreve assinatura ZIP incompleta / corrompida
    corrupted_zip.write_bytes(b"PK\x03\x04bytes_corrompidos_sem_central_directory")

    extractor = StandardZipArchiveExtractor()
    with pytest.raises(zipfile.BadZipFile):
        extractor.extract_csv_from_zip(corrupted_zip, dest_dir)

    # Garante que nenhum arquivo temporário de extração residual permaneça
    assert not (dest_dir / "corrompido.csv.tmp").exists()
    assert not (dest_dir / "corrompido.csv").exists()


def test_extract_empty_zip_raises_error(tmp_path: Path) -> None:
    """Verifica se um arquivo ZIP sem arquivos internos lança ValueError explicativo."""
    empty_zip = tmp_path / "empty.zip"
    with zipfile.ZipFile(empty_zip, "w"):
        pass

    extractor = StandardZipArchiveExtractor()
    with pytest.raises(ValueError, match="vazio"):
        extractor.extract_csv_from_zip(empty_zip, tmp_path / "extracted")


def test_extract_missing_zip_raises_file_not_found(tmp_path: Path) -> None:
    """Garante que tentar extrair um arquivo inexistente lance FileNotFoundError."""
    missing_zip = tmp_path / "nao_existe.zip"
    extractor = StandardZipArchiveExtractor()
    with pytest.raises(FileNotFoundError):
        extractor.extract_csv_from_zip(missing_zip, tmp_path / "extracted")


@pytest.mark.parametrize(
    "unsafe_member",
    [
        "../../arquivo_vazado.csv",
        "../arquivo.csv",
        "subpasta/arquivo.csv",
        "subpasta\\arquivo.csv",
        "/etc/passwd",
        "\\windows\\win.ini",
        "C:arquivo.csv",
        "..",
        "dados..csv",
    ],
)
def test_extract_rejects_member_with_path_or_traversal_or_absolute(
    tmp_path: Path,
    unsafe_member: str,
) -> None:
    """Recusa membro ZIP com caminho, '..' ou absoluto sem extrair nada."""
    malicious_zip = tmp_path / "malicioso.zip"
    dest_dir = tmp_path / "safe_zone"

    with zipfile.ZipFile(malicious_zip, "w") as zf:
        zf.writestr(unsafe_member, "conteudo_bloqueado\n")

    extractor = StandardZipArchiveExtractor()
    with pytest.raises(ValueError, match="nome inseguro|caminho|membro"):
        extractor.extract_csv_from_zip(malicious_zip, dest_dir)

    assert not (dest_dir / "malicioso.csv").exists()
    assert not (dest_dir / "malicioso.csv.tmp").exists()
    assert not (tmp_path / "arquivo_vazado.csv").exists()


def test_extract_rejects_zip_with_multiple_members(tmp_path: Path) -> None:
    """Recusa arquivos ZIP contendo mais de um membro antes de extrair."""
    multi_zip = tmp_path / "multiplos.zip"
    dest_dir = tmp_path / "out"
    with zipfile.ZipFile(multi_zip, "w") as zf:
        zf.writestr("primeiro.csv", '"12345678";"A"\n')
        zf.writestr("segundo.csv", '"87654321";"B"\n')

    extractor = StandardZipArchiveExtractor()
    with pytest.raises(ValueError, match="membros"):
        extractor.extract_csv_from_zip(multi_zip, dest_dir)

    assert not (dest_dir / "multiplos.csv").exists()
    assert not (dest_dir / "multiplos.csv.tmp").exists()


def _build_single_member_zip_raw(
    filename: str,
    raw_payload: bytes,
    *,
    compress_type: int = zipfile.ZIP_STORED,
    flag_bits: int = 0,
    declared_uncompressed_size: int | None = None,
    declared_compressed_size: int | None = None,
    crc32_override: int | None = None,
) -> bytes:
    """Constrói um arquivo ZIP mínimo em bytes para testar cabeçalhos maliciosos."""
    name_bytes = filename.encode("utf-8")
    crc = zlib.crc32(raw_payload) if crc32_override is None else crc32_override
    comp_size = (
        len(raw_payload)
        if declared_compressed_size is None
        else declared_compressed_size
    )
    uncomp_size = (
        len(raw_payload)
        if declared_uncompressed_size is None
        else declared_uncompressed_size
    )
    local_header = struct.pack(
        "<4sHHHHHIIIHH",
        b"PK\x03\x04",
        20,
        flag_bits,
        compress_type,
        0,
        0,
        crc,
        comp_size,
        uncomp_size,
        len(name_bytes),
        0,
    )
    central_offset = len(local_header) + len(name_bytes) + len(raw_payload)
    central_header = struct.pack(
        "<4sHHHHHHIIIHHHHHII",
        b"PK\x01\x02",
        20,
        20,
        flag_bits,
        compress_type,
        0,
        0,
        crc,
        comp_size,
        uncomp_size,
        len(name_bytes),
        0,
        0,
        0,
        0,
        0,
        0,
    )
    eocd = struct.pack(
        "<4sHHHHIIH",
        b"PK\x05\x06",
        0,
        0,
        1,
        1,
        len(central_header) + len(name_bytes),
        central_offset,
        0,
    )
    return local_header + name_bytes + raw_payload + central_header + name_bytes + eocd


def test_extract_rejects_encrypted_zip_before_extracting(tmp_path: Path) -> None:
    """Recusa ZIP criptografado (flag bit 0 ou método AES 99) antes de extrair."""
    enc_zip = tmp_path / "criptografado.zip"
    dest_dir = tmp_path / "out"
    enc_zip.write_bytes(
        _build_single_member_zip_raw("dados.csv", b"secreto", flag_bits=0x1)
    )

    extractor = StandardZipArchiveExtractor()
    with pytest.raises(ValueError, match="criptografado"):
        extractor.extract_csv_from_zip(enc_zip, dest_dir)

    assert not dest_dir.exists()


def test_extract_rejects_absurd_compression_ratio_and_declared_size(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recusa zip bomb por razão de compressão excessiva, tamanho declarado absurdo ou stream forjado."""
    dest_dir = tmp_path / "out"
    extractor = StandardZipArchiveExtractor()

    # 1. Razão de compressão absurda (100 KB de zeros em ~120 bytes -> > 800:1)
    ratio_bomb = tmp_path / "ratio_bomb.zip"
    with zipfile.ZipFile(ratio_bomb, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("dados.csv", b"0" * 100_000)

    with pytest.raises(ValueError, match="compressão"):
        extractor.extract_csv_from_zip(ratio_bomb, dest_dir)
    assert not dest_dir.exists()

    # 2. Tamanho descomprimido declarado acima do teto (ex.: 3,5 GiB no cabeçalho ZIP32 com teto reduzido ou ZIP64)
    huge_declared = tmp_path / "huge_declared.zip"
    with zipfile.ZipFile(
        huge_declared, "w", compression=zipfile.ZIP_STORED, allowZip64=True
    ) as zf:
        zf.writestr("dados.csv", b"linha\n")

    # 3. Stream real maior que o file_size declarado no cabeçalho ZIP (zip bomb com header forjado)
    raw_stream = b"A" * 200_000
    compressor = zlib.compressobj(0, zlib.DEFLATED, -zlib.MAX_WBITS)
    deflated = compressor.compress(raw_stream) + compressor.flush()
    forged_zip = tmp_path / "forged.zip"
    forged_zip.write_bytes(
        _build_single_member_zip_raw(
            "dados.csv",
            deflated,
            compress_type=zipfile.ZIP_DEFLATED,
            declared_compressed_size=len(deflated),
            declared_uncompressed_size=100_000,
            crc32_override=zlib.crc32(raw_stream),
        )
    )
    with pytest.raises((ValueError, zipfile.BadZipFile)):
        extractor.extract_csv_from_zip(forged_zip, dest_dir)
    assert not (dest_dir / "forged.csv.tmp").exists()
    assert not (dest_dir / "forged.csv").exists()

    # 4. Tamanho comprimido zero com file_size > 0
    zero_comp = tmp_path / "zero_comp.zip"
    zero_comp.write_bytes(
        _build_single_member_zip_raw(
            "dados.csv",
            b"",
            declared_compressed_size=0,
            declared_uncompressed_size=100,
        )
    )
    with pytest.raises(ValueError, match="compressão"):
        extractor.extract_csv_from_zip(zero_comp, dest_dir)

    monkeypatch.setattr(
        "cnpydge.pipeline.zip_archive_extractor.MAX_UNCOMPRESSED_MEMBER_BYTES", 3
    )
    with pytest.raises(ValueError, match="declarado|limite"):
        extractor.extract_csv_from_zip(huge_declared, dest_dir)

    monkeypatch.setattr(
        "cnpydge.pipeline.zip_archive_extractor.MAX_ZIP_ARCHIVE_BYTES", 4
    )
    with pytest.raises(ValueError, match="excede o limite"):
        extractor.extract_csv_from_zip(huge_declared, dest_dir)


def test_extract_rejects_insufficient_free_disk_space_before_extracting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Recusa extração antes de gravar no disco quando o espaço livre é inferior ao tamanho declarado."""
    valid_zip = tmp_path / "Empresas0.zip"
    dest_dir = tmp_path / "out"
    payload = '"12345678";"EMPRESA TESTE";"2062"\n' * 10
    with zipfile.ZipFile(valid_zip, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("dados.csv", payload)

    disk_usage_tuple = namedtuple("usage", ["total", "used", "free"])
    monkeypatch.setattr(
        shutil,
        "disk_usage",
        lambda _path: disk_usage_tuple(total=10_000, used=9_950, free=50),
    )

    extractor = StandardZipArchiveExtractor()
    with pytest.raises(OSError, match="insuficiente|livre"):
        extractor.extract_csv_from_zip(valid_zip, dest_dir)

    assert not (dest_dir / "Empresas0.csv").exists()
    assert not (dest_dir / "Empresas0.csv.tmp").exists()
