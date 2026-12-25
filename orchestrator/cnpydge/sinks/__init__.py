"""Submódulo de conectores de destino (DataSinks) para consumo analítico e relacional."""

from cnpydge.sinks.base_sink import DataSink
from cnpydge.sinks.duckdb_sink import DuckDbSink, DuckDbSinkMode, Mode

__all__: list[str] = [
    "DataSink",
    "DuckDbSink",
    "DuckDbSinkMode",
    "Mode",
]
