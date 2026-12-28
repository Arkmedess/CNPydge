"""Mudanças entre dois meses, a partir dos arquivos de fichas."""

import json
from pathlib import Path
from typing import Any

from cnpydge import _core
from cnpydge.catalog.manifest_builder import compute_file_sha256
from cnpydge.sinks.serving_base import COMPANY_STORE_FILE


def compare_months(
    old_dir: str | Path, new_dir: str | Path, target: str | Path
) -> dict[str, Any]:
    """Grava em Parquet o que mudou entre dois meses e, ao lado, um resumo em JSON.

    Só os arquivos de fichas são lidos; os Parquets dos meses podem já ter sido apagados.

    Returns:
        O resumo: meses comparados, contagens por tabela, tamanho e SHA-256 do arquivo.

    Raises:
        FileNotFoundError: Se um dos meses não tiver arquivo de fichas.
        ValueError: Se o destino for um link simbólico.
        RuntimeError: Se um arquivo estiver corrompido.
    """
    old, new = (Path(d).resolve() / COMPANY_STORE_FILE for d in (old_dir, new_dir))
    for path in (old, new):
        if not path.is_file():
            raise FileNotFoundError(f"Arquivo de fichas não encontrado: '{path}'.")
    target = Path(target)
    summary_path = target.with_suffix(".json")
    temporary = target.with_name(f"{target.name}.tmp")
    summary_temporary = target.with_name(f"{summary_path.name}.tmp")
    for path in (target, summary_path, temporary, summary_temporary):
        if path.is_symlink():
            raise ValueError(f"Destino recusado por ser link simbólico: '{path}'.")
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        counts = _core.compare_company_stores(str(old), str(new), str(temporary))
        summary = {
            "de": old.parent.name,
            "para": new.parent.name,
            "tabelas": counts,
            "tamanho_bytes": temporary.stat().st_size,
            "sha256": compute_file_sha256(temporary),
        }
        summary_temporary.write_text(
            json.dumps(summary, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
        )
        temporary.replace(target)
        summary_temporary.replace(summary_path)
    finally:
        temporary.unlink(missing_ok=True)
        summary_temporary.unlink(missing_ok=True)
    return summary
