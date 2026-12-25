"""Testes unitários para o repositório de checkpoints do pipeline (JSON)."""

import json
from pathlib import Path

import pytest
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.partition_models import (
    PartitionProcessingRecord,
    RfbPartitionStage,
    RfbTablePartition,
)


def test_checkpoint_store_rejects_corrupted_json_with_recovery_guidance(
    tmp_path: Path,
) -> None:
    """Recusa JSON corrompido em vez de ignorá-lo em silêncio e orienta como se recuperar."""
    corrupted_file = tmp_path / "pipeline_checkpoint.json"
    corrupted_file.write_text("{arquivo_invalido_sem_fechar", encoding="utf-8")

    with pytest.raises(ValueError) as exc_info:
        JsonCheckpointManifestStore(corrupted_file)

    msg = str(exc_info.value)
    assert str(corrupted_file) in msg
    assert "remova" in msg.lower() or "corrija" in msg.lower()
    # Não sobrescreveu nem apagou o arquivo corrompido
    assert corrupted_file.read_text(encoding="utf-8") == "{arquivo_invalido_sem_fechar"


@pytest.mark.parametrize(
    "tampered_payload",
    [
        "[]",
        '"texto_solto"',
        '{"Empresas0.zip": "nao_eh_objeto"}',
        '{"Empresas0.zip": 123}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "estagio_desconhecido"}}',
        '{"Empresas0.zip": {"table": "empresas"}}',
        '{"Empresas0.zip": {"table": 999, "stage": "pending_download"}}',
        '{"Empresas0.zip": {"table": "", "stage": "pending_download"}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "conversion_completed", "rows_converted": "10"}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "conversion_completed", "rows_converted": true}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "conversion_completed", "rows_converted": -5}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "conversion_completed", "parquet_path": 42}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "conversion_completed", "source": 123}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "conversion_completed", "snapshot": ["lista"]}}',
        '{"Empresas0.zip": {"table": "empresas", "stage": "processing_failed", "error_message": 500}}',
        '{"../Empresas0.zip": {"table": "empresas", "stage": "pending_download"}}',
    ],
)
def test_checkpoint_store_rejects_tampered_structure_stages_and_types(
    tmp_path: Path,
    tampered_payload: str,
) -> None:
    """Recusa entradas não-objeto, estágios desconhecidos, tipos errados e chaves inseguras."""
    manifest_path = tmp_path / "pipeline_checkpoint.json"
    manifest_path.write_text(tampered_payload, encoding="utf-8")

    with pytest.raises(ValueError) as exc_info:
        JsonCheckpointManifestStore(manifest_path)

    assert "remova" in str(exc_info.value).lower() or "corrija" in str(exc_info.value).lower()


def test_checkpoint_store_rejects_parquet_path_outside_output_directory(
    tmp_path: Path,
) -> None:
    """Recusa parquet_path fora do diretório de saída com instrução de recuperação."""
    out_dir = tmp_path / "saida"
    out_dir.mkdir()
    outside_parquet = tmp_path / "fora" / "empresas0.parquet"
    manifest_path = out_dir / "pipeline_checkpoint.json"
    manifest_path.write_text(
        json.dumps(
            {
                "Empresas0.zip": {
                    "table": "empresas",
                    "stage": "conversion_completed",
                    "parquet_path": str(outside_parquet),
                    "rows_converted": 10,
                }
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="fora do diretório|remova"):
        JsonCheckpointManifestStore(manifest_path)


def test_checkpoint_store_default_stage(tmp_path: Path) -> None:
    """Verifica se partições não registradas retornam PENDING_DOWNLOAD por padrão."""
    manifest_path = tmp_path / "checkpoint.json"
    store = JsonCheckpointManifestStore(manifest_path)

    stage = store.get_partition_stage("Empresas0.zip")
    assert stage == RfbPartitionStage.PENDING_DOWNLOAD
    assert not store.is_partition_completed("Empresas0.zip")


def test_checkpoint_store_record_and_persist(tmp_path: Path) -> None:
    """Verifica a persistência de progresso e leitura atômica do arquivo de manifesto."""
    manifest_path = tmp_path / "checkpoint.json"
    store = JsonCheckpointManifestStore(manifest_path)

    partition = RfbTablePartition(
        remote_filename="Empresas0.zip",
        table_canonical_name="empresas",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Empresas0.zip",
    )
    record = PartitionProcessingRecord(
        partition=partition,
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        parquet_output_path=tmp_path / "empresas_0.parquet",
        rows_converted=15000,
    )
    store.record_partition_progress(record)

    assert store.is_partition_completed("Empresas0.zip")
    assert store.get_partition_stage("Empresas0.zip") == RfbPartitionStage.CONVERSION_COMPLETED

    # Testa se o arquivo físico foi gravado e pode ser lido por uma nova instância
    assert manifest_path.is_file()
    new_store = JsonCheckpointManifestStore(manifest_path)
    assert new_store.is_partition_completed("Empresas0.zip")
    assert new_store.get_partition_stage("Empresas0.zip") == RfbPartitionStage.CONVERSION_COMPLETED

    data = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert "Empresas0.zip" in data
    assert data["Empresas0.zip"]["rows_converted"] == 15000


def test_checkpoint_store_failed_stage(tmp_path: Path) -> None:
    """Garante que estágios de falha registrem a mensagem de erro no manifesto."""
    manifest_path = tmp_path / "checkpoint.json"
    store = JsonCheckpointManifestStore(manifest_path)

    partition = RfbTablePartition(
        remote_filename="Socios0.zip",
        table_canonical_name="socios",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Socios0.zip",
    )
    record = PartitionProcessingRecord(
        partition=partition,
        stage=RfbPartitionStage.PROCESSING_FAILED,
        error_message="Falha de conexão com o servidor RFB",
    )
    store.record_partition_progress(record)

    assert store.get_partition_stage("Socios0.zip") == RfbPartitionStage.PROCESSING_FAILED
    assert not store.is_partition_completed("Socios0.zip")


def test_checkpoint_store_creates_deep_nested_directories_automatically(tmp_path: Path) -> None:
    """Prevenção de bug: Garante que diretórios aninhados inexistentes sejam criados automaticamente."""
    nested_path = tmp_path / "level1" / "level2" / "checkpoints" / "manifest.json"
    store = JsonCheckpointManifestStore(nested_path)

    partition = RfbTablePartition(
        remote_filename="Cnaes.zip",
        table_canonical_name="cnaes",
        download_url="https://dadosabertos.rfb.gov.br/CNPJ/Cnaes.zip",
    )
    record = PartitionProcessingRecord(
        partition=partition,
        stage=RfbPartitionStage.CONVERSION_COMPLETED,
        rows_converted=1200,
    )
    store.record_partition_progress(record)

    assert nested_path.is_file()
    assert store.is_partition_completed("Cnaes.zip")

