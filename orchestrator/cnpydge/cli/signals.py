"""Interceptação graciosa de sinais POSIX (SIGINT/SIGTERM) e limpeza temporária."""

from __future__ import annotations

import signal
import threading
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

_TEMP_SUFFIXES: tuple[str, ...] = (".part", ".tmp")


class GracefulShutdownError(Exception):
    """Exceção interna disparada ao interceptar SIGINT ou SIGTERM para saída limpa."""

    def __init__(self, signal_number: int) -> None:
        self.signal_number = signal_number
        super().__init__(f"Execução interrompida pelo sinal {signal_number}.")


def cleanup_temporary_artifacts(directories: Sequence[Path]) -> list[Path]:
    """Remove resíduos temporários (.part e .tmp) preservando Parquets finalizados."""
    removed: list[Path] = []
    for directory in directories:
        if not directory.is_dir():
            continue
        for candidate in directory.iterdir():
            if (
                not candidate.is_symlink()
                and candidate.is_file()
                and candidate.suffix in _TEMP_SUFFIXES
            ):
                candidate.unlink(missing_ok=True)
                removed.append(candidate)
    return removed


@contextmanager
def graceful_signal_scope() -> Iterator[None]:
    """Instala handlers temporários para SIGINT e SIGTERM na thread principal."""
    if threading.current_thread() is not threading.main_thread():
        yield
        return

    previous_sigint: Any = signal.getsignal(signal.SIGINT)
    previous_sigterm: Any = signal.getsignal(signal.SIGTERM)

    def _handle_signal(signum: int, _frame: Any) -> None:
        raise GracefulShutdownError(signum)

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    try:
        yield
    finally:
        signal.signal(signal.SIGINT, previous_sigint)
        signal.signal(signal.SIGTERM, previous_sigterm)
