"""Conversão direta de ZIP para Parquet, que dispensa o CSV intermediário em disco."""

import zipfile
from pathlib import Path

from cnpydge import _core
from cnpydge.pipeline.zip_archive_extractor import read_validated_member


def convert_zip_to_parquet(
    zip_path: Path, parquet_path: Path, table_name: str
) -> tuple[int, int]:
    """Valida o ZIP e o converte em memória, bloco a bloco.

    Returns:
        Total de linhas gravadas e tamanho do CSV que deixou de ir para o disco.

    Raises:
        FileNotFoundError: Se o ZIP não existir.
        ValueError: Se o ZIP violar as regras de segurança ou usar outra compressão.
        RuntimeError: Se o conteúdo divergir do declarado ou a conversão falhar.
    """
    member = read_validated_member(zip_path)
    if member.compress_type not in (zipfile.ZIP_DEFLATED, zipfile.ZIP_STORED):
        raise ValueError(
            f"Compressão não suportada em '{Path(zip_path).name}': {member.compress_type}."
        )
    rows = _core.zip_to_parquet(
        str(zip_path),
        str(parquet_path),
        table_name,
        header_offset=member.header_offset,
        compressed_size=member.compress_size,
        uncompressed_size=member.file_size,
        crc32=member.CRC,
        deflated=member.compress_type == zipfile.ZIP_DEFLATED,
    )
    return rows, member.file_size
