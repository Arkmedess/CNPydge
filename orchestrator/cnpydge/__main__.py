"""Ponto de entrada canônico para execução do CNPydge via módulo Python ou contêiner."""

from __future__ import annotations

import sys

from cnpydge.cli import main

if __name__ == "__main__":
    sys.exit(main())
