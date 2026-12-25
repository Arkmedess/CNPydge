"""Testes unitários para os modelos e contratos declarativos de domínio do pipeline."""

import pytest
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)


def test_disk_retention_profile_values() -> None:
    """Valida os valores declarativos dos perfis de retenção em disco."""
    assert DiskRetentionProfile.BALANCED_ROLLING_EVICTION == "balanced_rolling_eviction"
    assert DiskRetentionProfile.PERFORMANCE_BATCH_RETAIN == "performance_batch_retain"
    assert DiskRetentionProfile.ARCHIVAL_PERMANENT_ZIP == "archival_permanent_zip"


def test_rfb_partition_stage_lifecycle() -> None:
    """Garante que os estágios do ciclo de vida da partição sejam unívocos."""
    assert RfbPartitionStage.PENDING_DOWNLOAD == "pending_download"
    assert RfbPartitionStage.DOWNLOAD_COMPLETED == "download_completed"
    assert RfbPartitionStage.EXTRACTION_COMPLETED == "extraction_completed"
    assert RfbPartitionStage.CONVERSION_COMPLETED == "conversion_completed"
    assert RfbPartitionStage.PROCESSING_FAILED == "processing_failed"


def test_rfb_table_partition_creation() -> None:
    """Valida a imutabilidade e atributos da entidade RfbTablePartition."""
    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
        size_bytes=1024 * 1024 * 200,
    )
    assert partition.remote_filename == "Empresas0.zip"
    assert partition.table_canonical_name == "empresas"
    assert partition.size_bytes == 209715200


def test_partition_processing_record_default_state() -> None:
    """Valida a criação do registro de auditoria e status de processamento."""
    partition = RfbTablePartition(
        remote_filename="Socios0.zip",
        table_canonical_name="socios",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Socios0.zip",
        size_bytes=5000,
    )
    record = PartitionProcessingRecord(
        partition=partition,
        stage=RfbPartitionStage.PENDING_DOWNLOAD,
    )
    assert record.stage == RfbPartitionStage.PENDING_DOWNLOAD
    assert record.parquet_output_path is None
    assert record.rows_converted == 0
    assert record.error_message is None


def test_rfb_table_registry_default_mappings() -> None:
    """Garante que o catálogo padrão infira corretamente as entidades da Receita Federal."""
    from cnpydge.pipeline.partition_models import RfbTableRegistry

    registry = RfbTableRegistry()
    assert registry.infer_table_kind("Empresas0.zip") == "empresas"
    assert registry.infer_table_kind("Estabelecimentos1.zip") == "estabelecimentos"
    assert registry.infer_table_kind("Socios2.zip") == "socios"
    assert registry.infer_table_kind("Simples.zip") == "simples"
    assert registry.infer_table_kind("Cnaes.zip") == "cnaes"
    assert registry.infer_table_kind("Motivos.zip") == "motivos"
    assert registry.infer_table_kind("Municipios.zip") == "municipios"
    assert registry.infer_table_kind("Naturezas.zip") == "naturezas"
    assert registry.infer_table_kind("Paises.zip") == "paises"
    assert registry.infer_table_kind("Qualificacoes.zip") == "qualificacoes"
    assert registry.infer_table_kind("ArquivoDesconhecido.zip") is None


def test_rfb_table_registry_custom_mapping() -> None:
    """Garante que o catálogo permita injeção de mapeamentos customizados (OCP)."""
    from cnpydge.pipeline.partition_models import RfbTableRegistry

    custom_registry = RfbTableRegistry(prefix_map={"nova_tabela": "novas_entidades"})
    assert custom_registry.infer_table_kind("Nova_Tabela_2026.zip") == "novas_entidades"
    assert custom_registry.infer_table_kind("Empresas0.zip") is None


@pytest.mark.parametrize(
    "unsafe_name",
    [
        "",
        ".",
        "..",
        "../Empresas0.zip",
        "sub/Empresas0.zip",
        "sub\\Empresas0.zip",
        "Empresas..0.zip",
        "Empresas0\x00.zip",
        "Empresas0\n.zip",
        "Empresas0\x7f.zip",
        "C:Empresas0.zip",
    ],
)
def test_rfb_table_partition_rejects_unsafe_remote_filename(unsafe_name: str) -> None:
    """Impede instanciação de partição com nome remoto contendo traversal, separador ou controle."""
    with pytest.raises(ValueError):
        RfbTablePartition(
            remote_filename=unsafe_name,
            table_canonical_name="empresas",
            download_url="https://mock/Empresas0.zip",
        )
