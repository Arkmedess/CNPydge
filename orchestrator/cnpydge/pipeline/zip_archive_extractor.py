"""Extrator atômico para descompressão de arquivos ZIP da Receita Federal."""

import errno
import shutil
import zipfile
from pathlib import Path
from typing import Final

from cnpydge.logging import get_logger

LOGGER = get_logger("cnpydge.pipeline.extractor")

# Limites calibrados pelos dados reais da RFB (maior ZIP ~2,35 GB; CSV ~2,4 GB em ZIP de 590 MB ~4,1:1).
MAX_ZIP_ARCHIVE_BYTES: Final[int] = 5 * 1024 * 1024 * 1024
MAX_UNCOMPRESSED_MEMBER_BYTES: Final[int] = 16 * 1024 * 1024 * 1024
MAX_COMPRESSION_RATIO: Final[float] = 100.0
_EXTRACT_CHUNK_BYTES: Final[int] = 64 * 1024
_AES_COMPRESSION_METHOD: Final[int] = 99
_ENCRYPTED_FLAG_MASK: Final[int] = 0x1 | 0x40


def _is_unsafe_member_name(name: str) -> bool:
    """Verifica se o nome interno do membro ZIP contém caminho, '..', drive ou controle."""
    return (
        not name
        or name in {".", ".."}
        or ".." in name
        or "/" in name
        or "\\" in name
        or ":" in name
        or any(ord(ch) < 32 or 0x7F <= ord(ch) <= 0x9F for ch in name)
    )


def _validate_zip_member(
    zip_name: str,
    infos: list[zipfile.ZipInfo],
) -> zipfile.ZipInfo:
    """Valida cardinalidade, nome, criptografia, tamanho declarado e razão de compressão."""
    if not infos:
        LOGGER.error("Arquivo ZIP corrompido ou vazio: '%s'", zip_name)
        raise ValueError(f"O arquivo ZIP '{zip_name}' está vazio.")
    if len(infos) > 1:
        raise ValueError(
            f"O arquivo ZIP '{zip_name}' contém {len(infos)} membros; esperado exatamente 1 arquivo tabular."
        )

    info = infos[0]
    if info.is_dir() or _is_unsafe_member_name(info.filename):
        raise ValueError(
            f"Membro ZIP com nome inseguro ou caminho proibido recusado em '{zip_name}': {info.filename!r}."
        )
    if (
        info.flag_bits & _ENCRYPTED_FLAG_MASK
    ) != 0 or info.compress_type == _AES_COMPRESSION_METHOD:
        raise ValueError(
            f"O arquivo ZIP '{zip_name}' contém membro criptografado ('{info.filename}')."
        )
    if info.file_size < 0 or info.file_size > MAX_UNCOMPRESSED_MEMBER_BYTES:
        raise ValueError(
            f"Tamanho descomprimido declarado inválido ou acima do limite em '{zip_name}': "
            f"{info.file_size} bytes (limite: {MAX_UNCOMPRESSED_MEMBER_BYTES} bytes)."
        )
    if info.file_size > 0:
        if info.compress_size <= 0:
            raise ValueError(
                f"Razão de compressão inválida em '{zip_name}': tamanho comprimido zero."
            )
        ratio = info.file_size / info.compress_size
        if ratio > MAX_COMPRESSION_RATIO:
            raise ValueError(
                f"Razão de compressão excessiva recusada em '{zip_name}': "
                f"{ratio:.1f}:1 excede o limite de {MAX_COMPRESSION_RATIO:.0f}:1."
            )
    return info


def _ensure_sufficient_free_disk(
    destination_directory: Path,
    zip_name: str,
    required_bytes: int,
) -> None:
    """Garante espaço livre suficiente no volume de destino antes de iniciar a extração."""
    probe = destination_directory
    while not probe.exists() and probe != probe.parent:
        probe = probe.parent
    free_bytes = shutil.disk_usage(probe).free
    if free_bytes < required_bytes:
        raise OSError(
            errno.ENOSPC,
            f"Espaço livre em disco insuficiente para extrair '{zip_name}': "
            f"necessário {required_bytes} bytes, livre {free_bytes} bytes.",
        )


def _stream_member_bounded(
    zf: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    temp_csv_path: Path,
    zip_name: str,
) -> None:
    """Extrai o membro em blocos impedindo que o stream real ultrapasse o tamanho declarado."""
    max_allowed = min(info.file_size, MAX_UNCOMPRESSED_MEMBER_BYTES)
    written = 0
    try:
        with zf.open(info, "r") as source, temp_csv_path.open("wb") as target:
            while chunk := source.read(_EXTRACT_CHUNK_BYTES):
                written += len(chunk)
                if written > max_allowed:
                    raise ValueError(
                        f"Stream descomprimido de '{zip_name}' excedeu o tamanho declarado ({info.file_size} bytes)."
                    )
                target.write(chunk)
    except BaseException:
        if not temp_csv_path.is_symlink():
            temp_csv_path.unlink(missing_ok=True)
        raise


def _open_zip_path(zip_archive_path: Path) -> Path:
    """Confere existência e tamanho do ZIP antes de qualquer leitura."""
    zip_path = Path(zip_archive_path)
    if not zip_path.is_file():
        LOGGER.error("Arquivo ZIP não encontrado para extração: '%s'", zip_path)
        raise FileNotFoundError(f"Arquivo ZIP não encontrado: '{zip_path}'")

    zip_bytes = zip_path.stat().st_size
    if zip_bytes > MAX_ZIP_ARCHIVE_BYTES:
        raise ValueError(
            f"Arquivo ZIP '{zip_path.name}' ({zip_bytes} bytes) excede o limite de {MAX_ZIP_ARCHIVE_BYTES} bytes."
        )
    return zip_path


def read_validated_member(zip_archive_path: Path) -> zipfile.ZipInfo:
    """Aplica todas as regras de segurança do ZIP e devolve o seu único membro.

    Raises:
        FileNotFoundError: Se o arquivo não existir.
        ValueError: Se o arquivo violar limites ou regras de segurança.
    """
    zip_path = _open_zip_path(zip_archive_path)
    with zipfile.ZipFile(zip_path, "r") as zf:
        return _validate_zip_member(zip_path.name, zf.infolist())


class StandardZipArchiveExtractor:
    """Extrai arquivos compactados da RFB com garantia de atomicidade no sistema de arquivos."""

    def extract_csv_from_zip(
        self,
        zip_archive_path: Path,
        destination_directory: Path,
    ) -> Path:
        """Extrai o conteúdo de um arquivo ZIP da RFB salvando-o com extensão .csv.

        Args:
            zip_archive_path: Caminho do arquivo .zip a ser descompactado.
            destination_directory: Diretório onde o arquivo .csv final será posicionado.

        Returns:
            Caminho absoluto do arquivo CSV extraído com sucesso.

        Raises:
            FileNotFoundError: Se o arquivo zip não existir.
            ValueError: Se o arquivo zip violar limites ou regras de segurança.
            OSError: Se o espaço livre em disco for insuficiente.
        """
        zip_path = _open_zip_path(zip_archive_path)
        dest_dir = Path(destination_directory)

        target_csv_path = dest_dir / f"{zip_path.stem}.csv"
        temp_csv_path = dest_dir / f"{zip_path.stem}.csv.tmp"
        for candidate in (target_csv_path, temp_csv_path):
            if candidate.is_symlink():
                raise ValueError(
                    f"Destino de extração recusado por ser link simbólico: '{candidate}'."
                )

        with zipfile.ZipFile(zip_path, "r") as zf:
            info = _validate_zip_member(zip_path.name, zf.infolist())
            _ensure_sufficient_free_disk(dest_dir, zip_path.name, info.file_size)
            dest_dir.mkdir(parents=True, exist_ok=True)
            LOGGER.info(
                "Extraindo membro '%s' de '%s' -> '%s'",
                info.filename,
                zip_path.name,
                target_csv_path.name,
            )
            _stream_member_bounded(zf, info, temp_csv_path, zip_path.name)

        for candidate in (target_csv_path, temp_csv_path):
            if candidate.is_symlink():
                raise ValueError(
                    f"Destino de extração recusado por ser link simbólico: '{candidate}'."
                )
        temp_csv_path.replace(target_csv_path)
        LOGGER.info(
            "Extração atômica concluída com sucesso: '%s' (%d bytes)",
            target_csv_path.name,
            target_csv_path.stat().st_size,
        )
        return target_csv_path
