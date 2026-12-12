"""Suíte de testes rigorosa para o orquestrador de conversão do CNPydge."""

from pathlib import Path

import cnpydge
import pytest


def test_to_parquet_missing_source(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Garante emissão de log ERROR e levantamento de FileNotFoundError quando a origem inexiste."""
    missing_file = tmp_path / "inexistente.csv"
    dest_file = tmp_path / "saida.parquet"

    with pytest.raises(FileNotFoundError):
        cnpydge.to_parquet(missing_file, dest_file, kind="empresas")

    assert "não encontrado" in caplog.text


def test_to_parquet_invalid_kind(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Garante emissão de log ERROR e levantamento de ValueError para tabela desconhecida."""
    src = tmp_path / "teste.csv"
    src.write_text("dummy", encoding="utf-8")
    dst = tmp_path / "saida.parquet"

    with pytest.raises(ValueError, match="não suportada"):
        cnpydge.to_parquet(src, dst, kind="tabela_inexistente")

    assert "não suportada" in caplog.text


@pytest.mark.parametrize(
    ("kind", "fixture_name", "expected_rows"),
    [
        ("empresas", "sample_empresa_csv_content", 2),
        ("socios", "sample_socio_csv_content", 1),
        ("estabelecimentos", "sample_estabelecimento_csv_content", 1),
        ("simples", "sample_simples_csv_content", 1),
        ("cnaes", "sample_cnae_csv_content", 1),
        ("municipios", "sample_municipio_csv_content", 1),
    ],
)
def test_to_parquet_all_entity_kinds_integrity(
    kind: str,
    fixture_name: str,
    expected_rows: int,
    request: pytest.FixtureRequest,
    tmp_path: Path,
) -> None:
    """Garante a conversão e integridade física de Parquet para todas as entidades suportadas.

    Prevenção de bug: Valida que cada entidade cadastral é processada pelo motor nativo
    e produz um arquivo Parquet com o cabeçalho e rodapé mágicos ('PAR1') do padrão Apache.
    """
    csv_content: str = request.getfixturevalue(fixture_name)
    src = tmp_path / f"{kind}.csv"
    dst = tmp_path / f"{kind}.parquet"
    src.write_text(csv_content, encoding="utf-8")

    total_rows = cnpydge.to_parquet(src, dst, kind=kind)

    assert total_rows == expected_rows
    assert dst.is_file()
    assert (
        dst.stat().st_size > 12
    )  # Mínimo para conter cabeçalho, metadata e rodapé PAR1

    content_bytes = dst.read_bytes()
    # Padrão Apache Parquet: 4 bytes iniciais e finais são 'PAR1'
    assert content_bytes[:4] == b"PAR1", (
        f"Cabeçalho mágico Parquet inválido para {kind}"
    )
    assert content_bytes[-4:] == b"PAR1", f"Rodapé mágico Parquet inválido para {kind}"


def test_to_parquet_empty_file_edge_case(tmp_path: Path) -> None:
    """Garante que a conversão de um arquivo vazio retorne 0 linhas sem pânico no Rust."""
    src = tmp_path / "vazio.csv"
    dst = tmp_path / "vazio.parquet"
    src.write_text("", encoding="utf-8")

    total_rows = cnpydge.to_parquet(src, dst, kind="empresas")

    assert total_rows == 0
    assert not dst.exists()


def test_to_parquet_engine_error_logged(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    """Valida o registro de log ERROR com causa raiz quando o motor nativo encontra erro de I/O."""
    src = tmp_path / "empresas.csv"
    src.write_text(
        '"12345678";"EMPRESA TESTE";"2062";"49";"1000,00";"01";""\n',
        encoding="utf-8",
    )
    # Passar um diretório existente como dst força erro de criação de arquivo no Rust
    dst_dir = tmp_path / "diretorio_invalido"
    dst_dir.mkdir()

    with pytest.raises(RuntimeError):
        cnpydge.to_parquet(src, dst_dir, kind="empresas")

    assert "Falha no motor nativo" in caplog.text


def test_to_parquet_empresas_schema_integrity(
    tmp_path: Path, sample_empresa_csv_content: str
) -> None:
    """Garante que a conversão de empresas via EmpresaDescriptor gera o Parquet íntegro."""
    src = tmp_path / "empresas.csv"
    src.write_text(sample_empresa_csv_content, encoding="utf-8")
    dst = tmp_path / "empresas.parquet"

    rows = cnpydge.to_parquet(src, dst, kind="empresas")
    assert rows == 2
    assert dst.is_file()
    assert dst.stat().st_size > 0


def test_to_parquet_socios_schema_integrity(
    tmp_path: Path, sample_socio_csv_content: str
) -> None:
    """Garante que a conversão de sócios via SocioDescriptor gera o Parquet íntegro."""
    src = tmp_path / "socios.csv"
    src.write_text(sample_socio_csv_content, encoding="utf-8")
    dst = tmp_path / "socios.parquet"

    rows = cnpydge.to_parquet(src, dst, kind="socios")
    assert rows == 1
    assert dst.is_file()
    assert dst.stat().st_size > 0


def test_to_parquet_estabelecimentos_schema_integrity(
    tmp_path: Path, sample_estabelecimento_csv_content: str
) -> None:
    """Garante que a conversão de estabelecimentos via EstabelecimentoDescriptor gera o Parquet íntegro."""
    src = tmp_path / "estabelecimentos.csv"
    src.write_text(sample_estabelecimento_csv_content, encoding="utf-8")
    dst = tmp_path / "estabelecimentos.parquet"

    rows = cnpydge.to_parquet(src, dst, kind="estabelecimentos")
    assert rows == 1
    assert dst.is_file()
    assert dst.stat().st_size > 0


def test_to_parquet_simples_schema_integrity(
    tmp_path: Path, sample_simples_csv_content: str
) -> None:
    """Garante que a conversão de simples nacional via SimplesDescriptor gera o Parquet íntegro."""
    src = tmp_path / "simples.csv"
    src.write_text(sample_simples_csv_content, encoding="utf-8")
    dst = tmp_path / "simples.parquet"

    rows = cnpydge.to_parquet(src, dst, kind="simples")
    assert rows == 1
    assert dst.is_file()
    assert dst.stat().st_size > 0


def test_to_parquet_cnaes_schema_integrity(
    tmp_path: Path, sample_cnae_csv_content: str
) -> None:
    """Garante que a conversão de cnaes via DominioDescriptor<u32> gera o Parquet íntegro."""
    src = tmp_path / "cnaes.csv"
    src.write_text(sample_cnae_csv_content, encoding="utf-8")
    dst = tmp_path / "cnaes.parquet"

    rows = cnpydge.to_parquet(src, dst, kind="cnaes")
    assert rows == 1
    assert dst.is_file()
    assert dst.stat().st_size > 0


def test_to_parquet_municipios_schema_integrity(
    tmp_path: Path, sample_municipio_csv_content: str
) -> None:
    """Garante que a conversão de municipios via DominioDescriptor<u16> gera o Parquet íntegro."""
    src = tmp_path / "municipios.csv"
    src.write_text(sample_municipio_csv_content, encoding="utf-8")
    dst = tmp_path / "municipios.parquet"

    rows = cnpydge.to_parquet(src, dst, kind="municipios")
    assert rows == 1
    assert dst.is_file()
    assert dst.stat().st_size > 0


def test_to_parquet_iso8859_1_accented_rows_preserved(tmp_path: Path) -> None:
    """Garante que CSVs da RFB em ISO-8859-1 sejam preservados como UTF-8 no Parquet."""
    import pyarrow.parquet as pq

    cases = [
        (
            "empresas",
            '"12345678";"COMÉRCIO SÃO JOÃO LTDA";"2062";"49";"1500,50";"03";""\n',
            "razao_social",
            "COMÉRCIO SÃO JOÃO LTDA",
        ),
        (
            "socios",
            '"12345678";"2";"JOÃO DA CONCEIÇÃO";"***123456**";"49";"20200115";"";"***000000**";"JOSÉ SILVA";"05";"5"\n',
            "nome_socio",
            "JOÃO DA CONCEIÇÃO",
        ),
        (
            "estabelecimentos",
            '"12345678";"0001";"95";"1";"CAFÉ SÃO JOSÉ";"02";"20210510";"00";"";"";"20210510";"6201501";"";"PRAÇA";"DA SÉ";"10";"";"CENTRO";"01001000";"SP";"7107";"";"";"";"";"";"";"";"";""\n',
            "nome_fantasia",
            "CAFÉ SÃO JOSÉ",
        ),
        (
            "municipios",
            '"7107";"SÃO PAULO"\n',
            "descricao",
            "SÃO PAULO",
        ),
    ]

    for kind, content, col_name, expected_value in cases:
        src = tmp_path / f"{kind}_latin1.csv"
        dst = tmp_path / f"{kind}_latin1.parquet"
        src.write_bytes(content.encode("latin-1"))

        rows = cnpydge.to_parquet(src, dst, kind=kind)
        assert rows == 1, f"Falha ao converter linha Latin-1 para {kind}"
        table = pq.read_table(dst)
        assert table.num_rows == 1
        assert table[col_name][0].as_py() == expected_value


def test_to_parquet_preserves_last_line_without_trailing_newline(
    tmp_path: Path,
) -> None:
    """Garante que a última linha sem '\\n' final seja processada em todas as entidades."""
    cases = [
        (
            "empresas",
            '"12345678";"EMPRESA UM";"2062";"49";"100,00";"03";""\r\n"87654321";"EMPRESA DOIS";"2062";"49";"200,00";"05";""',
        ),
        (
            "socios",
            '"12345678";"2";"SOCIO UM";"***111111**";"49";"20200101";"";"";"";"";"4"\r\n"87654321";"2";"SOCIO DOIS";"***222222**";"49";"20200101";"";"";"";"";"5"',
        ),
        (
            "estabelecimentos",
            '"12345678";"0001";"95";"1";"MATRIZ";"02";"20210510";"00";"";"";"20210510";"6201501";"";"RUA";"UM";"1";"";"CENTRO";"01001000";"SP";"7107";"";"";"";"";"";"";"";"";""\r\n"87654321";"0001";"10";"1";"FILIAL";"02";"20210510";"00";"";"";"20210510";"6201501";"";"RUA";"DOIS";"2";"";"CENTRO";"01001000";"SP";"7107";"";"";"";"";"";"";"";"";""',
        ),
        (
            "simples",
            '"12345678";"S";"20200101";"";"N";"";""\r\n"87654321";"N";"";"";"S";"20210101";""',
        ),
    ]

    for kind, content in cases:
        src = tmp_path / f"{kind}_no_eof_nl.csv"
        dst = tmp_path / f"{kind}_no_eof_nl.parquet"
        src.write_bytes(content.encode("utf-8"))

        rows = cnpydge.to_parquet(src, dst, kind=kind)
        assert rows == 2, f"Última linha sem newline perdida para {kind}"
