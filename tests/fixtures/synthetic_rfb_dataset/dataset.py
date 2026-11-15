"""Especificação canônica e gerador determinístico do Golden Dataset sintético das 10 tabelas da RFB."""

from __future__ import annotations

import io
import zipfile
from dataclasses import dataclass
from pathlib import Path
from typing import Final

import pyarrow as pa

DATASET_DIR: Final[Path] = Path(__file__).resolve().parent
_FIXED_ZIP_TIMESTAMP: Final[tuple[int, int, int, int, int, int]] = (
    2026,
    11,
    1,
    0,
    0,
    0,
)


@dataclass(frozen=True, slots=True)
class GoldenTableSpec:
    """Contrato imutável de uma tabela sintética do Golden Dataset para testes E2E."""

    table: str
    zip_filename: str
    csv_filename: str
    parquet_filename: str
    csv_content: str
    expected_rows: int
    expected_fields: tuple[tuple[str, pa.DataType, bool], ...]


def _domain_fields(code_type: pa.DataType) -> tuple[tuple[str, pa.DataType, bool], ...]:
    """Retorna o contrato de schema Arrow padronizado para tabelas auxiliares de domínio."""
    return (
        ("codigo", code_type, False),
        ("descricao", pa.string(), False),
    )


GOLDEN_TABLES: Final[tuple[GoldenTableSpec, ...]] = (
    GoldenTableSpec(
        table="empresas",
        zip_filename="Empresas0.zip",
        csv_filename="K3241.K03200Y0.D61101.EMPRECSV",
        parquet_filename="empresas0.parquet",
        csv_content=(
            '"12345678";"AÇOUGUE & MERCEARIA SÃO JOSÉ LTDA";"2062";"49";"150000,50";"03";""\n'
            '"12ABC345";"INDÚSTRIA & COMÉRCIO ESPERANÇA S.A.";"2054";"05";"5000000,00";"05";"BRASÍLIA"\n'
        ),
        expected_rows=2,
        expected_fields=(
            ("cnpj_basico", pa.string(), False),
            ("razao_social", pa.string(), False),
            ("natureza_juridica", pa.uint16(), False),
            ("qualificacao_responsavel", pa.uint16(), False),
            ("capital_social", pa.float64(), False),
            ("porte", pa.uint8(), False),
            ("ente_federativo", pa.string(), True),
        ),
    ),
    GoldenTableSpec(
        table="estabelecimentos",
        zip_filename="Estabelecimentos0.zip",
        csv_filename="K3241.K03200Y0.D61101.ESTABELE",
        parquet_filename="estabelecimentos0.parquet",
        csv_content=(
            '"12345678";"0001";"95";"1";"MATRIZ SÃO PAULO";"02";"20210510";"00";"";"";'
            '"20210510";"6201501";"4711302";"AVENIDA";"PAULISTA";"1000";"SALA 10";'
            '"BELA VISTA";"01310100";"SP";"7107";"11";"33334444";"";"";"";"";'
            '"contato@empresa.com.br";"";""\n'
            '"12ABC345";"0002";"09";"2";"";"02";"20240115";"00";"NEW YORK";"249";'
            '"20240115";"4711302";"";"RUA";"DAS FLORES";"50";"";"CENTRO";"70040010";'
            '"DF";"9701";"61";"99998888";"";"";"";"";"filial@esperanca.com.br";"RECUPERAÇÃO";"20250201"\n'
        ),
        expected_rows=2,
        expected_fields=(
            ("cnpj_basico", pa.string(), False),
            ("cnpj_ordem", pa.string(), False),
            ("cnpj_dv", pa.string(), False),
            ("matriz_filial", pa.uint8(), False),
            ("nome_fantasia", pa.string(), True),
            ("situacao_cadastral", pa.uint8(), False),
            ("data_situacao_cadastral", pa.uint32(), True),
            ("motivo_situacao_cadastral", pa.uint16(), False),
            ("nome_cidade_exterior", pa.string(), True),
            ("pais", pa.uint16(), True),
            ("data_inicio_atividade", pa.uint32(), True),
            ("cnae_fiscal_principal", pa.uint32(), False),
            ("cnae_fiscal_secundaria", pa.string(), True),
            ("tipo_logradouro", pa.string(), True),
            ("logradouro", pa.string(), True),
            ("numero", pa.string(), True),
            ("complemento", pa.string(), True),
            ("bairro", pa.string(), True),
            ("cep", pa.string(), True),
            ("uf", pa.string(), True),
            ("municipio", pa.uint16(), True),
            ("ddd_1", pa.string(), True),
            ("telefone_1", pa.string(), True),
            ("ddd_2", pa.string(), True),
            ("telefone_2", pa.string(), True),
            ("ddd_fax", pa.string(), True),
            ("fax", pa.string(), True),
            ("correio_eletronico", pa.string(), True),
            ("situacao_especial", pa.string(), True),
            ("data_situacao_especial", pa.uint32(), True),
        ),
    ),
    GoldenTableSpec(
        table="socios",
        zip_filename="Socios0.zip",
        csv_filename="K3241.K03200Y0.D61101.SOCIOCSV",
        parquet_filename="socios0.parquet",
        csv_content=(
            '"12345678";"2";"JOÃO DA SILVA CONCEIÇÃO";"***123456**";"49";"20210615";"";"";"";"";"5"\n'
            '"12ABC345";"3";"GLOBAL HOLDINGS INC";"00000000000191";"05";"20240115";"249";"***111222**";"MARIA DA CONCEIÇÃO";"05";"4"\n'
        ),
        expected_rows=2,
        expected_fields=(
            ("cnpj_basico", pa.string(), False),
            ("identificador_socio", pa.uint8(), False),
            ("nome_socio", pa.string(), False),
            ("cpf_cnpj_socio", pa.string(), False),
            ("qualificacao_socio", pa.uint16(), False),
            ("data_entrada_sociedade", pa.uint32(), False),
            ("pais", pa.uint16(), True),
            ("representante_legal", pa.string(), True),
            ("nome_representante", pa.string(), True),
            ("qualificacao_representante", pa.uint16(), True),
            ("faixa_etaria", pa.uint8(), False),
        ),
    ),
    GoldenTableSpec(
        table="simples",
        zip_filename="Simples.zip",
        csv_filename="F.K03200$W.SIMPLES.CSV.D61101",
        parquet_filename="simples.parquet",
        csv_content=(
            '"12345678";"S";"20210510";"";"N";"";""\n'
            '"12ABC345";"N";"20240115";"20241231";"S";"20240115";""\n'
        ),
        expected_rows=2,
        expected_fields=(
            ("cnpj_basico", pa.string(), False),
            ("opcao_simples", pa.string(), True),
            ("data_opcao_simples", pa.uint32(), True),
            ("data_exclusao_simples", pa.uint32(), True),
            ("opcao_mei", pa.string(), True),
            ("data_opcao_mei", pa.uint32(), True),
            ("data_exclusao_mei", pa.uint32(), True),
        ),
    ),
    GoldenTableSpec(
        table="cnaes",
        zip_filename="Cnaes.zip",
        csv_filename="F.K03200$Z.D61101.CNAECSV",
        parquet_filename="cnaes.parquet",
        csv_content=(
            '"6201501";"DESENVOLVIMENTO DE PROGRAMAS DE COMPUTADOR SOB ENCOMENDA"\n'
            '"4711302";"COMÉRCIO VAREJISTA DE MERCADORIAS EM GERAL"\n'
        ),
        expected_rows=2,
        expected_fields=_domain_fields(pa.uint32()),
    ),
    GoldenTableSpec(
        table="motivos",
        zip_filename="Motivos.zip",
        csv_filename="F.K03200$Z.D61101.MOTICSV",
        parquet_filename="motivos.parquet",
        csv_content=(
            '"00";"SEM MOTIVO"\n'
            '"01";"EXTINÇÃO POR ENCERRAMENTO LIQUIDAÇÃO VOLUNTÁRIA"\n'
        ),
        expected_rows=2,
        expected_fields=_domain_fields(pa.uint16()),
    ),
    GoldenTableSpec(
        table="municipios",
        zip_filename="Municipios.zip",
        csv_filename="F.K03200$Z.D61101.MUNICCSV",
        parquet_filename="municipios.parquet",
        csv_content=('"7107";"SÃO PAULO"\n"9701";"BRASÍLIA"\n'),
        expected_rows=2,
        expected_fields=_domain_fields(pa.uint16()),
    ),
    GoldenTableSpec(
        table="naturezas",
        zip_filename="Naturezas.zip",
        csv_filename="F.K03200$Z.D61101.NATJUCSV",
        parquet_filename="naturezas.parquet",
        csv_content=(
            '"2062";"SOCIEDADE EMPRESÁRIA LIMITADA"\n'
            '"2054";"SOCIEDADE ANÔNIMA FECHADA"\n'
        ),
        expected_rows=2,
        expected_fields=_domain_fields(pa.uint16()),
    ),
    GoldenTableSpec(
        table="paises",
        zip_filename="Paises.zip",
        csv_filename="F.K03200$Z.D61101.PAISCSV",
        parquet_filename="paises.parquet",
        csv_content=('"105";"BRASIL"\n"249";"ESTADOS UNIDOS"\n'),
        expected_rows=2,
        expected_fields=_domain_fields(pa.uint16()),
    ),
    GoldenTableSpec(
        table="qualificacoes",
        zip_filename="Qualificacoes.zip",
        csv_filename="F.K03200$Z.D61101.QUALSCSV",
        parquet_filename="qualificacoes.parquet",
        csv_content=('"05";"ADMINISTRADOR"\n"49";"SÓCIO-ADMINISTRADOR"\n'),
        expected_rows=2,
        expected_fields=_domain_fields(pa.uint16()),
    ),
)


def build_deterministic_zip_bytes(spec: GoldenTableSpec) -> bytes:
    """Constrói os bytes de um arquivo ZIP determinístico contendo o CSV da tabela."""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, mode="w", compression=zipfile.ZIP_DEFLATED) as zf:
        info = zipfile.ZipInfo(
            filename=spec.csv_filename,
            date_time=_FIXED_ZIP_TIMESTAMP,
        )
        info.compress_type = zipfile.ZIP_DEFLATED
        zf.writestr(info, spec.csv_content.encode("utf-8"))
    return buffer.getvalue()


def materialize_golden_zips(target_dir: Path = DATASET_DIR) -> list[Path]:
    """Grava os 10 arquivos ZIP sintéticos do Golden Dataset no diretório informado."""
    target_dir.mkdir(parents=True, exist_ok=True)
    generated: list[Path] = []
    for spec in GOLDEN_TABLES:
        zip_path = target_dir / spec.zip_filename
        zip_path.write_bytes(build_deterministic_zip_bytes(spec))
        generated.append(zip_path)
    return generated


if __name__ == "__main__":
    materialize_golden_zips()
