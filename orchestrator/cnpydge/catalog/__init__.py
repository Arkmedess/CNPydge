"""Submódulo de catalogação, metadados e manifestos de dados (catalog.json)."""

from cnpydge.catalog.manifest_builder import (
    CATALOG_SCHEMA_VERSION,
    CatalogPartitionEntry,
    CatalogTableSummary,
    DataCatalogManifest,
    build_catalog_manifest,
    write_catalog_manifest,
)

__all__: list[str] = [
    "CATALOG_SCHEMA_VERSION",
    "CatalogPartitionEntry",
    "CatalogTableSummary",
    "DataCatalogManifest",
    "build_catalog_manifest",
    "write_catalog_manifest",
]
