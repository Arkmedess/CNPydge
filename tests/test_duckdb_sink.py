"""Suíte de testes TDD para o contrato abstrato DataSink e o conector analítico DuckDbSink.

Cobre 100% de cnpydge.sinks (linhas e branches), incluindo:
- Contrato abstrato DataSink (ABC).
- Cenários BDD: Mode.EXTERNAL_VIEWS (zero-copy, < 5 MB, múltiplas partições em diretório plano)
  e rollback transacional sem estado parcial (banco novo e banco pré-existente).
- Mode.PHYSICAL_TABLES com criação de tabelas físicas colunares, sem índices secundários e
  transição limpa entre VIEW e BASE TABLE.
- Escape seguro de caminhos e identificadores SQL com espaços, aspas simples e aspas duplas.
- Idempotência em reexecuções, retomada de partições via checkpoint sob Rolling Eviction,
  tratamento de locks/erros de conexão e comportamento sem a dependência opcional duckdb.
"""

from __future__ import annotations

import importlib
import sys
import zipfile
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import cnpydge
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from cnpydge.network import RemoteFileMetadata
from cnpydge.pipeline.checkpoint_manifest_store import JsonCheckpointManifestStore
from cnpydge.pipeline.disk_cleanup_policy import BalancedRollingEvictionPolicy
from cnpydge.pipeline.partition_models import (
    DiskRetentionProfile,
    RfbPartitionStage,
)
from cnpydge.pipeline.rfb_pipeline_orchestrator import RfbPipelineOrchestrator
from cnpydge.sinks import DataSink, DuckDbSink, DuckDbSinkMode, Mode


def _write_empresas_parquet(path: Path, rows: list[tuple[str, str, float]]) -> int:
    """Grava partição Parquet sintética com o esquema canônico de empresas."""
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "cnpj_basico": pa.array([r[0] for r in rows], type=pa.string()),
            "razao_social": pa.array([r[1] for r in rows], type=pa.string()),
            "capital_social": pa.array([r[2] for r in rows], type=pa.float64()),
        }
    )
    pq.write_table(table, path)
    return len(rows)


def _write_cnaes_parquet(path: Path, rows: list[tuple[int, str]]) -> int:
    """Grava partição Parquet sintética com o esquema de domínio cnaes (coluna codigo)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table(
        {
            "codigo": pa.array([r[0] for r in rows], type=pa.uint32()),
            "descricao": pa.array([r[1] for r in rows], type=pa.string()),
        }
    )
    pq.write_table(table, path)
    return len(rows)


def _write_custom_parquet(path: Path, values: list[str]) -> int:
    """Grava partição Parquet sem colunas cnpj_basico ou codigo."""
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.table({"observacao": pa.array(values, type=pa.string())})
    pq.write_table(table, path)
    return len(values)


def test_datasink_abc_cannot_be_instantiated_directly() -> None:
    """Garante que DataSink seja abstrato e exija implementação dos quatro métodos."""
    with pytest.raises(TypeError):
        DataSink()  # type: ignore[abstract]

    class IncompleteSink(DataSink):
        def initialize(self, destination: str | Path, **kwargs: Any) -> None:
            pass

    with pytest.raises(TypeError):
        IncompleteSink()  # type: ignore[abstract]

    assert issubclass(DuckDbSink, DataSink)
    assert DuckDbSink.Mode is Mode
    assert DuckDbSinkMode is Mode


def test_bdd_external_views_creates_cnpj_duckdb_counts_rows_and_stays_under_5mb(
    tmp_path: Path,
) -> None:
    """BDD 1: Mode.EXTERNAL_VIEWS cria cnpj.duckdb < 5 MB e consulta todas as partições da tabela."""
    emp0 = tmp_path / "empresas0.parquet"
    emp1 = tmp_path / "empresas1.parquet"
    cnaes = tmp_path / "cnaes.parquet"

    _write_empresas_parquet(
        emp0,
        [("12345678", "ALFA LTDA", 1000.0), ("87654321", "BETA SA", 2500.0)],
    )
    _write_empresas_parquet(
        emp1,
        [("11223344", "GAMA ME", 500.0)],
    )
    # Coexiste no mesmo diretório plano com esquema diferente para validar isolamento por tabela
    _write_cnaes_parquet(cnaes, [(6201501, "DESENVOLVIMENTO DE SOFTWARE")])

    sink = DuckDbSink(mode=Mode.EXTERNAL_VIEWS)
    assert sink.mode == Mode.EXTERNAL_VIEWS
    assert sink.database_path is None

    sink.initialize(tmp_path)
    db_path = tmp_path / "cnpj.duckdb"
    assert sink.database_path == db_path

    sink.consume_partition("empresas", emp0, 2)
    sink.consume_partition("empresas", emp1, 1)
    # Reconsumo do mesmo caminho na mesma transação não deve duplicar entradas na view
    sink.consume_partition("empresas", emp1, 1)
    sink.finalize(catalog_manifest=None)

    assert db_path.is_file()
    assert db_path.stat().st_size < 5 * 1024 * 1024

    with duckdb.connect(str(db_path), read_only=True) as conn:
        count_row = conn.execute("SELECT COUNT(*) FROM empresas").fetchone()
        assert count_row == (3,)
        type_row = conn.execute(
            "SELECT table_type FROM information_schema.tables WHERE table_name = 'empresas'"
        ).fetchone()
        assert type_row == ("VIEW",)


def test_physical_tables_materializes_data_without_indexes_and_switches_modes(
    tmp_path: Path,
) -> None:
    """Valida Mode.PHYSICAL_TABLES, ausência de índices e transição limpa entre VIEW e BASE TABLE."""
    parquet_dir = tmp_path / "parquets"
    db_file = tmp_path / "analitico" / "custom.duckdb"

    emp0 = parquet_dir / "empresas0.parquet"
    emp1 = parquet_dir / "empresas1.parquet"
    cnaes0 = parquet_dir / "cnaes.parquet"
    notes0 = parquet_dir / "notas.parquet"

    _write_empresas_parquet(
        emp0, [("00000001", "UM", 10.0), ("00000002", "DOIS", 20.0)]
    )
    _write_empresas_parquet(emp1, [("00000003", "TRES", 30.0)])
    _write_cnaes_parquet(cnaes0, [(6201501, "SOFTWARE"), (6202300, "CONSULTORIA")])
    _write_custom_parquet(notes0, ["obs-1"])

    # 1. Cria primeiro como EXTERNAL_VIEWS no arquivo explícito custom.duckdb
    view_sink = DuckDbSink(mode=Mode.EXTERNAL_VIEWS)
    view_sink.initialize(db_file)
    view_sink.consume_partition("empresas", emp0, 2)
    view_sink.finalize(None)

    # 2. Sobrescreve modo via initialize(..., mode=Mode.PHYSICAL_TABLES) convertendo VIEW -> TABLE
    phys_sink = DuckDbSink(mode=Mode.EXTERNAL_VIEWS)
    phys_sink.initialize(db_file, mode=Mode.PHYSICAL_TABLES)
    assert phys_sink.mode == Mode.PHYSICAL_TABLES
    phys_sink.consume_partition("empresas", emp0, 2)
    phys_sink.consume_partition("empresas", emp1, 1)
    phys_sink.consume_partition("cnaes", cnaes0, 2)
    phys_sink.consume_partition("notas", notes0, 1)
    phys_sink.finalize({"schema_version": "1.0"})

    # Remove os Parquets originais para provar que os dados foram fisicamente copiados
    emp0.unlink()
    emp1.unlink()

    with duckdb.connect(str(db_file), read_only=True) as conn:
        assert conn.execute("SELECT COUNT(*) FROM empresas").fetchone() == (3,)
        assert conn.execute("SELECT COUNT(*) FROM cnaes").fetchone() == (2,)
        assert conn.execute("SELECT COUNT(*) FROM notas").fetchone() == (1,)
        # Índice ART custou 2,6x em disco e ~500 MB a mais de RAM na carga de 4M linhas.
        assert conn.execute("SELECT COUNT(*) FROM duckdb_indexes()").fetchone() == (0,)

    # 3. Converte de volta BASE TABLE -> VIEW para validar o caminho simétrico de substituição
    back_to_view = DuckDbSink(mode=Mode.EXTERNAL_VIEWS)
    back_to_view.initialize(db_file)
    back_to_view.consume_partition("cnaes", cnaes0, 2)
    back_to_view.finalize(None)

    with duckdb.connect(str(db_file), read_only=True) as conn:
        type_row = conn.execute(
            "SELECT table_type FROM information_schema.tables WHERE table_name = 'cnaes'"
        ).fetchone()
        assert type_row == ("VIEW",)


@pytest.mark.parametrize("sink_mode", [Mode.EXTERNAL_VIEWS, Mode.PHYSICAL_TABLES])
def test_bdd_rollback_leaves_no_partial_state_on_fresh_or_existing_db(
    tmp_path: Path,
    sink_mode: Mode,
) -> None:
    """BDD 2: rollback() desfaz views/tabelas parciais e preserva estado anterior confirmado."""
    emp_pq = tmp_path / "empresas0.parquet"
    cnae_pq = tmp_path / "cnaes.parquet"
    _write_empresas_parquet(emp_pq, [("12345678", "EMPRESA OK", 100.0)])
    _write_cnaes_parquet(cnae_pq, [(6201501, "CNAE BASE")])

    # Caso A: Banco novo onde 'empresas' foi consumida e falha ocorre em 'estabelecimentos'
    fresh_dir = tmp_path / "fresh"
    fresh_sink = DuckDbSink(mode=sink_mode)
    fresh_sink.rollback()  # Seguro antes de initialize()
    fresh_sink.initialize(fresh_dir)
    fresh_sink.consume_partition("empresas", emp_pq, 1)
    fresh_sink.rollback()
    fresh_sink.rollback()  # Idempotente quando chamado duas vezes

    fresh_db = fresh_dir / "cnpj.duckdb"
    if fresh_db.exists():
        with duckdb.connect(str(fresh_db), read_only=True) as conn:
            tables = conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()"
            ).fetchall()
            assert tables == []

    # Caso B: Banco pré-existente com 'cnaes' já comitado; falha parcial na carga seguinte
    existing_dir = tmp_path / "existing"
    seed_sink = DuckDbSink(mode=sink_mode)
    seed_sink.initialize(existing_dir)
    seed_sink.consume_partition("cnaes", cnae_pq, 1)
    seed_sink.finalize(None)

    failed_sink = DuckDbSink(mode=sink_mode)
    failed_sink.initialize(existing_dir)
    failed_sink.consume_partition("empresas", emp_pq, 1)
    failed_sink.rollback()

    with duckdb.connect(str(existing_dir / "cnpj.duckdb"), read_only=True) as conn:
        remaining = [
            row[0]
            for row in conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()"
            ).fetchall()
        ]
        assert remaining == ["cnaes"]
        assert conn.execute("SELECT COUNT(*) FROM cnaes").fetchone() == (1,)


@pytest.mark.parametrize("sink_mode", [Mode.EXTERNAL_VIEWS, Mode.PHYSICAL_TABLES])
def test_sql_escaping_for_paths_and_identifiers_with_quotes_and_spaces(
    tmp_path: Path,
    sink_mode: Mode,
) -> None:
    """Garante escape seguro de caminhos e nomes de tabela contendo espaços, aspas simples e duplas."""
    tricky_dir = tmp_path / "pasta com espaço" / 'd\'água "setor 1"'
    tricky_parquet = tricky_dir / "partição '0' \"especial\".parquet"
    _write_empresas_parquet(
        tricky_parquet,
        [("99887766", ' O\'CONNOR & "FILHOS" LTDA ', 42.0)],
    )

    tricky_table = 'empresas "especiais" d\'água 2026'
    db_path = tricky_dir / "banco 'analítico'.duckdb"

    sink = DuckDbSink(mode=sink_mode)
    sink.initialize(db_path)
    sink.consume_partition(tricky_table, tricky_parquet, 1)
    sink.finalize(None)

    quoted_ident = '"' + tricky_table.replace('"', '""') + '"'
    with duckdb.connect(str(db_path), read_only=True) as conn:
        row = conn.execute(
            f"SELECT cnpj_basico, capital_social FROM {quoted_ident}"
        ).fetchone()
        assert row == ("99887766", 42.0)


def test_duckdb_sink_validation_errors_reinit_and_lock_handling(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Valida guard-clauses, re-inicialização, arquivos ausentes e conflito de lock."""
    pq_file = tmp_path / "empresas0.parquet"
    _write_empresas_parquet(pq_file, [("12345678", "TESTE", 1.0)])

    sink = DuckDbSink()
    with pytest.raises(RuntimeError, match="initialize"):
        sink.consume_partition("empresas", pq_file, 1)

    with pytest.raises(RuntimeError, match="initialize"):
        sink.finalize(None)

    sink.initialize(tmp_path / "db1.duckdb")
    # Re-inicializar fecha/desfaz a conexão anterior com segurança antes de abrir a nova
    sink.initialize(tmp_path / "db2.duckdb")

    with pytest.raises(ValueError, match="Identificador"):
        sink.consume_partition("   ", pq_file, 1)

    with pytest.raises(ValueError, match="nulo"):
        sink.consume_partition("emp\x00bad", pq_file, 1)

    # Caminho com byte nulo deve ser rejeitado pelo validador de string SQL
    from cnpydge.sinks.duckdb_sink import _quote_sql_string

    with pytest.raises(ValueError, match="nulo"):
        _quote_sql_string("/caminho/\x00/invalido.parquet")

    # Partição com 0 linhas e sem arquivo físico é ignorada sem erro
    sink.consume_partition("vazia", tmp_path / "ausente_zero.parquet", 0)

    # Partição com >0 linhas e sem arquivo físico levanta FileNotFoundError
    with pytest.raises(FileNotFoundError, match="Parquet"):
        sink.consume_partition("empresas", tmp_path / "ausente.parquet", 5)

    sink.rollback()

    # Simula falha de lock concorrente ao abrir o arquivo DuckDB
    monkeypatch.setattr(
        duckdb,
        "connect",
        MagicMock(
            side_effect=duckdb.IOException(
                'Could not set lock on file "cnpj.duckdb": Conflicting lock is held'
            )
        ),
    )
    locked_sink = DuckDbSink()
    with pytest.raises(RuntimeError, match="lock"):
        locked_sink.initialize(tmp_path / "locked.duckdb")


def test_rollback_suppresses_already_closed_connection_error(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Garante que rollback() finalize a limpeza mesmo se ROLLBACK falhar em conexão corrompida."""
    fake_conn = MagicMock()

    def execute_side_effect(sql: str, *args: Any) -> Any:
        if sql == "ROLLBACK":
            raise duckdb.ConnectionException("Connection already closed")
        return MagicMock()

    fake_conn.execute.side_effect = execute_side_effect
    monkeypatch.setattr(duckdb, "connect", MagicMock(return_value=fake_conn))

    sink = DuckDbSink()
    sink.initialize(tmp_path / "broken.duckdb")
    sink.rollback()
    fake_conn.close.assert_called_once()


def test_optional_duckdb_dependency_graceful_import_and_clear_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Sem duckdb instalado, o pacote importa normalmente e DuckDbSink falha com mensagem clara."""
    monkeypatch.setitem(sys.modules, "duckdb", None)

    import cnpydge.sinks.duckdb_sink as duckdb_sink_mod

    importlib.reload(duckdb_sink_mod)
    assert hasattr(cnpydge, "DataSink")
    assert hasattr(duckdb_sink_mod, "DuckDbSink")

    with pytest.raises(RuntimeError, match=r"cnpydge\[duckdb\]"):
        duckdb_sink_mod.DuckDbSink()


@pytest.mark.parametrize("sink_mode", [Mode.EXTERNAL_VIEWS, Mode.PHYSICAL_TABLES])
def test_pipeline_checkpoint_resume_with_rolling_eviction_and_idempotent_rerun(
    tmp_path: Path,
    sample_empresa_csv_content: str,
    sample_socio_csv_content: str,
    sink_mode: Mode,
) -> None:
    """Valida rollback na falha, retomada por checkpoint com Rolling Eviction e reexecução idempotente."""
    output_dir = tmp_path / "out"
    work_dir = tmp_path / "work"
    remote_dir = tmp_path / "remote"
    remote_dir.mkdir(parents=True)

    emp_zip = remote_dir / "Empresas0.zip"
    with zipfile.ZipFile(emp_zip, "w") as zf:
        zf.writestr("Empresas0.csv", sample_empresa_csv_content)

    soc_zip = remote_dir / "Socios0.zip"
    soc_zip.write_bytes(b"ZIP_CORROMPIDO_NA_PRIMEIRA_EXECUCAO")

    download_calls: list[str] = []

    def mock_downloader(url: str, dest: Path) -> Path:
        name = Path(url).name
        download_calls.append(name)
        dest.write_bytes((remote_dir / name).read_bytes())
        return dest

    mock_crawler = MagicMock()
    mock_crawler.catalog.return_value = [
        RemoteFileMetadata(
            name="Empresas0.zip",
            url="https://mock/Empresas0.zip",
            size_bytes=emp_zip.stat().st_size,
        ),
        RemoteFileMetadata(
            name="Socios0.zip",
            url="https://mock/Socios0.zip",
            size_bytes=soc_zip.stat().st_size,
        ),
    ]

    checkpoint_store = JsonCheckpointManifestStore(
        output_dir / "pipeline_checkpoint.json"
    )

    # 1ª Execução: Empresas0 conclui (e sofre Rolling Eviction de .zip/.csv), Socios0 falha -> rollback
    orchestrator_run1 = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        retention_profile=DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
        checkpoint_store=checkpoint_store,
        cleanup_policy=BalancedRollingEvictionPolicy(),
        downloader_fn=mock_downloader,
        crawler=mock_crawler,
        sink=DuckDbSink(mode=sink_mode),
    )

    with pytest.raises(zipfile.BadZipFile):
        orchestrator_run1.run_pipeline()

    # Rolling eviction expurgou temporários de Empresas0, mas Parquet e checkpoint ficaram salvos
    assert not (work_dir / "Empresas0.zip").exists()
    assert not (work_dir / "Empresas0.csv").exists()
    assert (output_dir / "empresas0.parquet").is_file()
    assert checkpoint_store.is_partition_completed("Empresas0.zip")

    # Rollback garantiu que nenhuma tabela/view parcial 'empresas' ficou no banco após a falha
    db_path = output_dir / "cnpj.duckdb"
    if db_path.exists():
        with duckdb.connect(str(db_path), read_only=True) as conn:
            partial_tables = conn.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = current_schema()"
            ).fetchall()
            assert partial_tables == []

    # 2ª Execução: Corrige Socios0.zip no servidor; Empresas0 vem do checkpoint sem novo download
    with zipfile.ZipFile(soc_zip, "w") as zf:
        zf.writestr("Socios0.csv", sample_socio_csv_content)
    download_calls.clear()

    orchestrator_run2 = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        retention_profile=DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
        checkpoint_store=JsonCheckpointManifestStore(
            output_dir / "pipeline_checkpoint.json"
        ),
        cleanup_policy=BalancedRollingEvictionPolicy(),
        downloader_fn=mock_downloader,
        crawler=mock_crawler,
        sink=DuckDbSink(mode=sink_mode),
    )
    records_run2 = orchestrator_run2.run_pipeline()
    assert len(records_run2) == 2
    assert all(r.stage == RfbPartitionStage.CONVERSION_COMPLETED for r in records_run2)
    assert download_calls == ["Socios0.zip"]  # Empresas0.zip NÃO foi rebaixado!

    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT COUNT(*) FROM empresas").fetchone() == (2,)
        assert conn.execute("SELECT COUNT(*) FROM socios").fetchone() == (1,)

    # 3ª Execução: Reexecução completa 100% via checkpoint -> idempotência estrita (sem duplicar linhas)
    download_calls.clear()
    orchestrator_run3 = RfbPipelineOrchestrator(
        output_directory=output_dir,
        working_directory=work_dir,
        retention_profile=DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
        checkpoint_store=JsonCheckpointManifestStore(
            output_dir / "pipeline_checkpoint.json"
        ),
        cleanup_policy=BalancedRollingEvictionPolicy(),
        downloader_fn=mock_downloader,
        crawler=mock_crawler,
        sink=DuckDbSink(mode=sink_mode),
    )
    orchestrator_run3.run_pipeline()
    assert download_calls == []

    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert conn.execute("SELECT COUNT(*) FROM empresas").fetchone() == (2,)
        assert conn.execute("SELECT COUNT(*) FROM socios").fetchone() == (1,)


@pytest.mark.parametrize("mode", list(Mode))
def test_corrupted_parquet_raises_runtime_error(tmp_path: Path, mode: Mode) -> None:
    """A CLI só trata RuntimeError: erro do DuckDB não pode escapar como traceback."""
    corrupted = tmp_path / "empresas0.parquet"
    corrupted.write_bytes(b"isto nao e parquet")
    sink = DuckDbSink(mode=mode)
    sink.initialize(tmp_path)

    with pytest.raises(RuntimeError, match="empresas"):
        sink.consume_partition("empresas", corrupted, 1)

    sink.rollback()


@pytest.mark.parametrize("sink_mode", [Mode.EXTERNAL_VIEWS, Mode.PHYSICAL_TABLES])
def test_partial_rerun_keeps_previously_loaded_partitions(
    tmp_path: Path, sample_empresa_csv_content: str, sink_mode: Mode
) -> None:
    """Uma execução limitada não pode encolher a tabela já carregada."""
    output_dir = tmp_path / "out"
    names = ["Empresas0.zip", "Empresas1.zip"]

    def downloader(url: str, dest: Path) -> Path:
        with zipfile.ZipFile(dest, "w") as zf:
            zf.writestr(dest.with_suffix(".csv").name, sample_empresa_csv_content)
        return dest

    crawler = MagicMock()
    crawler.catalog.return_value = [
        RemoteFileMetadata(name=name, url=f"https://mock/{name}", size_bytes=1)
        for name in names
    ]

    def run(**limits: int) -> None:
        RfbPipelineOrchestrator(
            output_directory=output_dir,
            working_directory=tmp_path / "work",
            downloader_fn=downloader,
            crawler=crawler,
            sink=DuckDbSink(mode=sink_mode),
        ).run_pipeline(**limits)

    def count() -> int:
        with duckdb.connect(str(output_dir / "cnpj.duckdb"), read_only=True) as conn:
            return conn.execute("SELECT COUNT(*) FROM empresas").fetchone()[0]

    run()
    full_count = count()
    run(max_partitions=1)

    assert full_count == 4
    assert count() == full_count

    # Um Parquet apagado pelo usuário não derruba a execução parcial: fica de fora.
    (output_dir / "empresas1.parquet").unlink()
    run(max_partitions=1)
    assert count() == 2


def test_physical_tables_joins_partitions_and_sorts_on_finalize(
    tmp_path: Path,
) -> None:
    """Mode.PHYSICAL_TABLES junta partições na finalize() ordenando por cnpj_basico, codigo ou sem ordem."""
    emp0 = tmp_path / "empresas0.parquet"
    emp1 = tmp_path / "empresas1.parquet"
    cnaes0 = tmp_path / "cnaes0.parquet"
    cnaes1 = tmp_path / "cnaes1.parquet"
    notas0 = tmp_path / "notas0.parquet"
    notas1 = tmp_path / "notas1.parquet"

    _write_empresas_parquet(
        emp0, [("50000000", "CINCO", 50.0), ("10000000", "UM", 10.0)]
    )
    _write_empresas_parquet(
        emp1,
        [
            ("30000000", "TRES", 30.0),
            ("05000000", "MEIO", 5.0),
            ("20000000", "DOIS", 20.0),
        ],
    )
    _write_cnaes_parquet(cnaes0, [(6202300, "CONSULTORIA"), (6201501, "SOFTWARE")])
    _write_cnaes_parquet(cnaes1, [(4711301, "HIPERMERCADO")])
    _write_custom_parquet(notas0, ["z-nota", "a-nota"])
    _write_custom_parquet(notas1, ["m-nota"])

    db_path = tmp_path / "ordenado" / "cnpj.duckdb"
    sink = DuckDbSink(mode=Mode.PHYSICAL_TABLES)
    sink.initialize(db_path)
    sink.consume_partition("empresas", emp0, 2)
    sink.consume_partition("empresas", emp1, 3)
    sink.consume_partition("cnaes", cnaes0, 2)
    sink.consume_partition("cnaes", cnaes1, 1)
    sink.consume_partition("notas", notas0, 2)
    sink.consume_partition("notas", notas1, 1)
    sink.finalize(None)

    with duckdb.connect(str(db_path), read_only=True) as conn:
        empresas_cnpjs = [
            row[0]
            for row in conn.execute("SELECT cnpj_basico FROM empresas").fetchall()
        ]
        cnaes_codigos = [
            row[0] for row in conn.execute("SELECT codigo FROM cnaes").fetchall()
        ]
        notas_vals = [
            row[0] for row in conn.execute("SELECT observacao FROM notas").fetchall()
        ]
        index_count = conn.execute("SELECT COUNT(*) FROM duckdb_indexes()").fetchone()

    assert empresas_cnpjs == [
        "05000000",
        "10000000",
        "20000000",
        "30000000",
        "50000000",
    ]
    assert cnaes_codigos == [4711301, 6201501, 6202300]
    assert notas_vals == ["z-nota", "a-nota", "m-nota"]
    assert index_count == (0,)


def test_duckdb_sink_memory_limit_and_adjacent_spill_cleanup(
    tmp_path: Path,
) -> None:
    """Configura memory_limit (padrão 5GB) e temp_directory ao lado do banco sem deixar sobras."""
    default_sink = DuckDbSink()
    assert default_sink.memory_limit == "5GB"

    unlimited_sink = DuckDbSink(mode=Mode.PHYSICAL_TABLES, memory_limit=None)
    assert unlimited_sink.memory_limit is None

    with pytest.raises(ValueError, match="memória"):
        DuckDbSink(memory_limit="   ")

    db_dir = tmp_path / "destino_banco"
    db_path = db_dir / "cnpj.duckdb"
    custom_sink = DuckDbSink(mode=Mode.PHYSICAL_TABLES, memory_limit="128MB")
    assert custom_sink.memory_limit == "128MB"

    custom_sink.initialize(db_path)
    assert custom_sink._conn is not None
    temp_dir_setting = str(
        custom_sink._conn.execute(
            "SELECT current_setting('temp_directory')"
        ).fetchone()[0]
    )
    mem_setting = str(
        custom_sink._conn.execute("SELECT current_setting('memory_limit')").fetchone()[
            0
        ]
    )
    assert Path(temp_dir_setting).parent == db_dir.resolve()
    assert any(token in mem_setting.upper() for token in ("128", "122"))

    # Simula arquivo derramado no diretório de spill durante ordenação pesada
    spill_dir = Path(temp_dir_setting)
    spill_dir.mkdir(parents=True, exist_ok=True)
    (spill_dir / "duckdb_temp_storage_0.block").write_bytes(b"spill")

    emp_pq = tmp_path / "empresas0.parquet"
    _write_empresas_parquet(emp_pq, [("00000002", "B", 2.0), ("00000001", "A", 1.0)])
    custom_sink.consume_partition("empresas", emp_pq, 2)
    custom_sink.finalize(None)

    assert not spill_dir.exists()
    assert [p.name for p in db_dir.iterdir()] == ["cnpj.duckdb"]

    # Mesmo comportamento de limpeza do diretório de spill em rollback e falha na finalize()
    rollback_sink = DuckDbSink(mode=Mode.PHYSICAL_TABLES, memory_limit="128MB")
    rollback_sink.initialize(db_path)
    spill_dir.mkdir(parents=True, exist_ok=True)
    (spill_dir / "orphan.block").write_bytes(b"spill")
    rollback_sink.consume_partition("empresas", emp_pq, 2)
    emp_pq.unlink()
    with pytest.raises(RuntimeError, match="finalizar"):
        rollback_sink.finalize(None)

    assert not spill_dir.exists()
    with duckdb.connect(str(db_path), read_only=True) as conn:
        assert [
            r[0] for r in conn.execute("SELECT cnpj_basico FROM empresas").fetchall()
        ] == ["00000001", "00000002"]

    bad_limit_sink = DuckDbSink(memory_limit="limite_invalido_xyz")
    with pytest.raises(RuntimeError):
        bad_limit_sink.initialize(db_dir / "invalido.duckdb")
    assert [p.name for p in db_dir.iterdir()] == ["cnpj.duckdb"]
