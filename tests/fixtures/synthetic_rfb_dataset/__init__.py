"""Fixtures sintéticas determinísticas (Golden Dataset) das 10 tabelas públicas da RFB."""

from tests.fixtures.synthetic_rfb_dataset.dataset import (
    DATASET_DIR,
    GOLDEN_TABLES,
    GoldenTableSpec,
    build_deterministic_zip_bytes,
    materialize_golden_zips,
)

__all__ = [
    "DATASET_DIR",
    "GOLDEN_TABLES",
    "GoldenTableSpec",
    "build_deterministic_zip_bytes",
    "materialize_golden_zips",
]
