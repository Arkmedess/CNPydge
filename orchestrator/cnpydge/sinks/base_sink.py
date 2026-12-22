"""Contrato abstrato (Service Provider Interface - SPI) para conectores de saída do pipeline."""

from abc import ABC, abstractmethod
from pathlib import Path
from typing import Any


class DataSink(ABC):
    """Define a interface abstrata para materialização analítica ou relacional de partições Parquet."""

    @abstractmethod
    def initialize(self, destination: str | Path, **kwargs: Any) -> None:
        """Inicializa conexões ou prepara o destino de armazenamento."""

    @abstractmethod
    def consume_partition(
        self, table_name: str, parquet_path: Path, row_count: int
    ) -> None:
        """Processa a notificação de nova partição gerada pela esteira."""

    @abstractmethod
    def finalize(self, catalog_manifest: Any) -> None:
        """Consolida metadados, cria índices ou encerra transações."""

    @abstractmethod
    def rollback(self) -> None:
        """Desfaz alterações parciais em caso de falha no pipeline."""
