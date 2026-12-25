"""Validação binária de integridade, truncamento e esquema de arquivos Apache Parquet."""

from __future__ import annotations

import struct
from dataclasses import dataclass
from pathlib import Path
from typing import Final

_PARQUET_MAGIC: Final[bytes] = b"PAR1"
_MIN_PARQUET_BYTES: Final[int] = 12
_MAX_PARQUET_FOOTER_BYTES: Final[int] = 64 * 1024 * 1024

# Parquet Thrift Type enum
_PHYSICAL_INT32: Final[int] = 1
_PHYSICAL_DOUBLE: Final[int] = 5
_PHYSICAL_BYTE_ARRAY: Final[int] = 6

# Parquet Thrift ConvertedType enum
_CONVERTED_UTF8: Final[int] = 0
_CONVERTED_UINT8: Final[int] = 11
_CONVERTED_UINT16: Final[int] = 12
_CONVERTED_UINT32: Final[int] = 13

type ColumnSpec = tuple[str, str]

_DOMAIN_UINT16_SCHEMA: Final[tuple[ColumnSpec, ...]] = (
    ("codigo", "uint16"),
    ("descricao", "utf8"),
)

EXPECTED_RFB_PARQUET_SCHEMAS: Final[dict[str, tuple[ColumnSpec, ...]]] = {
    "empresas": (
        ("cnpj_basico", "utf8"),
        ("razao_social", "utf8"),
        ("natureza_juridica", "uint16"),
        ("qualificacao_responsavel", "uint16"),
        ("capital_social", "float64"),
        ("porte", "uint8"),
        ("ente_federativo", "utf8"),
    ),
    "estabelecimentos": (
        ("cnpj_basico", "utf8"),
        ("cnpj_ordem", "utf8"),
        ("cnpj_dv", "utf8"),
        ("matriz_filial", "uint8"),
        ("nome_fantasia", "utf8"),
        ("situacao_cadastral", "uint8"),
        ("data_situacao_cadastral", "uint32"),
        ("motivo_situacao_cadastral", "uint16"),
        ("nome_cidade_exterior", "utf8"),
        ("pais", "uint16"),
        ("data_inicio_atividade", "uint32"),
        ("cnae_fiscal_principal", "uint32"),
        ("cnae_fiscal_secundaria", "utf8"),
        ("tipo_logradouro", "utf8"),
        ("logradouro", "utf8"),
        ("numero", "utf8"),
        ("complemento", "utf8"),
        ("bairro", "utf8"),
        ("cep", "utf8"),
        ("uf", "utf8"),
        ("municipio", "uint16"),
        ("ddd_1", "utf8"),
        ("telefone_1", "utf8"),
        ("ddd_2", "utf8"),
        ("telefone_2", "utf8"),
        ("ddd_fax", "utf8"),
        ("fax", "utf8"),
        ("correio_eletronico", "utf8"),
        ("situacao_especial", "utf8"),
        ("data_situacao_especial", "uint32"),
    ),
    "socios": (
        ("cnpj_basico", "utf8"),
        ("identificador_socio", "uint8"),
        ("nome_socio", "utf8"),
        ("cpf_cnpj_socio", "utf8"),
        ("qualificacao_socio", "uint16"),
        ("data_entrada_sociedade", "uint32"),
        ("pais", "uint16"),
        ("representante_legal", "utf8"),
        ("nome_representante", "utf8"),
        ("qualificacao_representante", "uint16"),
        ("faixa_etaria", "uint8"),
    ),
    "simples": (
        ("cnpj_basico", "utf8"),
        ("opcao_simples", "utf8"),
        ("data_opcao_simples", "uint32"),
        ("data_exclusao_simples", "uint32"),
        ("opcao_mei", "utf8"),
        ("data_opcao_mei", "uint32"),
        ("data_exclusao_mei", "uint32"),
    ),
    "cnaes": (
        ("codigo", "uint32"),
        ("descricao", "utf8"),
    ),
    "motivos": _DOMAIN_UINT16_SCHEMA,
    "municipios": _DOMAIN_UINT16_SCHEMA,
    "naturezas": _DOMAIN_UINT16_SCHEMA,
    "paises": _DOMAIN_UINT16_SCHEMA,
    "qualificacoes": _DOMAIN_UINT16_SCHEMA,
}

_TABLE_ALIASES: Final[dict[str, str]] = {
    "empresa": "empresas",
    "socio": "socios",
    "estabelecimento": "estabelecimentos",
    "simples_nacional": "simples",
    "mei": "simples",
    "cnae": "cnaes",
    "motivo": "motivos",
    "municipio": "municipios",
    "natureza": "naturezas",
    "pais": "paises",
    "qualificacao": "qualificacoes",
}


@dataclass(slots=True)
class _SchemaNode:
    """Elemento individual decodificado da árvore `FileMetaData.schema`."""

    name: str = ""
    physical_type: int | None = None
    converted_type: int | None = None
    logical_tag: str | None = None
    num_children: int | None = None


@dataclass(slots=True)
class _ColumnSpan:
    """Intervalo de bytes comprimidos ocupado por um ColumnChunk no arquivo."""

    compressed_size: int = 0
    data_offset: int = 0
    dict_offset: int | None = None


@dataclass(slots=True)
class _RowGroupSummary:
    """Metadados essenciais de um RowGroup para checagem de truncamento."""

    num_rows: int = 0
    columns: list[_ColumnSpan] | None = None


class _ThriftCompactDecoder:
    """Decodificador mínimo de Thrift Compact Protocol para o rodapé FileMetaData do Parquet."""

    def __init__(self, payload: bytes) -> None:
        self._buf: bytes = payload
        self._len: int = len(payload)
        self._pos: int = 0

    def read_byte(self) -> int:
        if self._pos >= self._len:
            raise ValueError("Rodapé Thrift Parquet truncado.")
        val = self._buf[self._pos]
        self._pos += 1
        return val

    def read_varint(self) -> int:
        result = 0
        shift = 0
        while True:
            byte = self.read_byte()
            result |= (byte & 0x7F) << shift
            if (byte & 0x80) == 0:
                return result
            shift += 7
            if shift > 70:
                raise ValueError("Varint inválido no rodapé Parquet.")

    def read_zigzag(self) -> int:
        raw = self.read_varint()
        return (raw >> 1) ^ -(raw & 1)

    def read_binary(self) -> bytes:
        size = self.read_varint()
        if size < 0 or self._pos + size > self._len:
            raise ValueError("String/binário truncado no rodapé Parquet.")
        chunk = self._buf[self._pos : self._pos + size]
        self._pos += size
        return chunk

    def read_field_header(self, last_id: int) -> tuple[int, int] | None:
        header = self.read_byte()
        if header == 0:
            return None
        delta = header >> 4
        field_type = header & 0x0F
        field_id = self.read_zigzag() if delta == 0 else last_id + delta
        return field_id, field_type

    def read_list_header(self) -> tuple[int, int]:
        hdr = self.read_byte()
        size = hdr >> 4
        elem_type = hdr & 0x0F
        if size == 15:
            size = self.read_varint()
        return size, elem_type

    def skip_value(self, field_type: int) -> None:
        if field_type in (1, 2):
            return
        if field_type == 3:
            self.read_byte()
            return
        if field_type in (4, 5, 6):
            self.read_varint()
            return
        if field_type == 7:
            self._advance_fixed(8)
            return
        if field_type == 8:
            self.read_binary()
            return
        if field_type in (9, 10):
            size, elem_type = self.read_list_header()
            for _ in range(size):
                self.skip_value(elem_type)
            return
        if field_type == 11:
            self._skip_map()
            return
        if field_type == 12:
            self._skip_struct()
            return
        if field_type == 13:
            self._advance_fixed(16)
            return
        raise ValueError(f"Tipo Thrift desconhecido no rodapé Parquet: {field_type}.")

    def _advance_fixed(self, count: int) -> None:
        if self._pos + count > self._len:
            raise ValueError("Campo fixo truncado no rodapé Parquet.")
        self._pos += count

    def _skip_map(self) -> None:
        size = self.read_varint()
        if size == 0:
            return
        kv_types = self.read_byte()
        key_type = kv_types >> 4
        val_type = kv_types & 0x0F
        for _ in range(size):
            self.skip_value(key_type)
            self.skip_value(val_type)

    def _skip_struct(self) -> None:
        last_id = 0
        while (field := self.read_field_header(last_id)) is not None:
            last_id, field_type = field
            self.skip_value(field_type)


def _decode_logical_type(dec: _ThriftCompactDecoder) -> str | None:
    """Decodifica união LogicalType (Parquet v2) identificando STRING e inteiros sem sinal."""
    tag: str | None = None
    last_id = 0
    while (field := dec.read_field_header(last_id)) is not None:
        last_id, field_type = field
        if last_id == 1 and field_type == 12:
            dec.skip_value(12)
            tag = "string"
        elif last_id == 6 and field_type == 12:
            tag = _decode_int_logical_type(dec)
        else:
            dec.skip_value(field_type)
    return tag


def _decode_int_logical_type(dec: _ThriftCompactDecoder) -> str | None:
    """Lê IntType(bitWidth, isSigned) da união LogicalType."""
    bit_width: int | None = None
    is_signed: bool | None = None
    last_id = 0
    while (field := dec.read_field_header(last_id)) is not None:
        last_id, field_type = field
        if last_id == 1 and field_type == 3:
            bit_width = dec.read_byte()
        elif last_id == 2 and field_type in (1, 2):
            is_signed = field_type == 1
        else:
            dec.skip_value(field_type)
    if is_signed is False and bit_width in (8, 16, 32):
        return f"uint{bit_width}"
    return None


def _decode_schema_element(dec: _ThriftCompactDecoder) -> _SchemaNode:
    """Decodifica um SchemaElement individual do FileMetaData."""
    node = _SchemaNode()
    last_id = 0
    while (field := dec.read_field_header(last_id)) is not None:
        last_id, field_type = field
        if last_id == 1 and field_type == 5:
            node.physical_type = dec.read_zigzag()
        elif last_id == 4 and field_type == 8:
            node.name = dec.read_binary().decode("utf-8", errors="replace")
        elif last_id == 5 and field_type == 5:
            node.num_children = dec.read_zigzag()
        elif last_id == 6 and field_type == 5:
            node.converted_type = dec.read_zigzag()
        elif last_id == 10 and field_type == 12:
            node.logical_tag = _decode_logical_type(dec)
        else:
            dec.skip_value(field_type)
    return node


def _decode_column_chunk(dec: _ThriftCompactDecoder) -> _ColumnSpan:
    """Extrai deslocamentos e tamanho comprimido do ColumnMetaData de um ColumnChunk."""
    span = _ColumnSpan()
    last_id = 0
    while (field := dec.read_field_header(last_id)) is not None:
        last_id, field_type = field
        if last_id == 3 and field_type == 12:
            meta_last = 0
            while (mfield := dec.read_field_header(meta_last)) is not None:
                meta_last, mtype = mfield
                if meta_last == 7 and mtype == 6:
                    span.compressed_size = dec.read_zigzag()
                elif meta_last == 9 and mtype == 6:
                    span.data_offset = dec.read_zigzag()
                elif meta_last == 11 and mtype == 6:
                    span.dict_offset = dec.read_zigzag()
                else:
                    dec.skip_value(mtype)
        else:
            dec.skip_value(field_type)
    return span


def _decode_row_group(dec: _ThriftCompactDecoder) -> _RowGroupSummary:
    """Decodifica contagem de linhas e spans de colunas de um RowGroup."""
    summary = _RowGroupSummary(columns=[])
    last_id = 0
    while (field := dec.read_field_header(last_id)) is not None:
        last_id, field_type = field
        if last_id == 1 and field_type == 9:
            count, elem_type = dec.read_list_header()
            if elem_type != 12:
                raise ValueError("Lista de colunas inválida em RowGroup Parquet.")
            summary.columns = [_decode_column_chunk(dec) for _ in range(count)]
        elif last_id == 3 and field_type == 6:
            summary.num_rows = dec.read_zigzag()
        else:
            dec.skip_value(field_type)
    return summary


def _parse_file_metadata(
    footer_bytes: bytes,
) -> tuple[list[_SchemaNode], int, list[_RowGroupSummary]]:
    """Decodifica FileMetaData validando campos obrigatórios de esquema, linhas e row_groups."""
    dec = _ThriftCompactDecoder(footer_bytes)
    schema: list[_SchemaNode] = []
    num_rows: int | None = None
    row_groups: list[_RowGroupSummary] = []

    last_id = 0
    while (field := dec.read_field_header(last_id)) is not None:
        last_id, field_type = field
        if last_id == 2 and field_type == 9:
            count, elem_type = dec.read_list_header()
            if elem_type != 12:
                raise ValueError("Esquema Thrift inválido no rodapé Parquet.")
            schema = [_decode_schema_element(dec) for _ in range(count)]
        elif last_id == 3 and field_type == 6:
            num_rows = dec.read_zigzag()
        elif last_id == 4 and field_type == 9:
            count, elem_type = dec.read_list_header()
            if elem_type != 12:
                raise ValueError("Lista de row_groups inválida no rodapé Parquet.")
            row_groups = [_decode_row_group(dec) for _ in range(count)]
        else:
            dec.skip_value(field_type)

    if len(schema) < 2 or num_rows is None or num_rows < 0:
        raise ValueError("Metadados Parquet incompletos ou corrompidos.")
    return schema, num_rows, row_groups


def _classify_column_type(node: _SchemaNode) -> str:
    """Converte tipo físico + converted/logical type em rótulo canônico de validação."""
    if node.physical_type == _PHYSICAL_DOUBLE and node.converted_type is None:
        return "float64"
    if node.physical_type == _PHYSICAL_BYTE_ARRAY and (
        node.converted_type == _CONVERTED_UTF8 or node.logical_tag == "string"
    ):
        return "utf8"
    if node.physical_type == _PHYSICAL_INT32:
        if node.converted_type == _CONVERTED_UINT8 or node.logical_tag == "uint8":
            return "uint8"
        if node.converted_type == _CONVERTED_UINT16 or node.logical_tag == "uint16":
            return "uint16"
        if node.converted_type == _CONVERTED_UINT32 or node.logical_tag == "uint32":
            return "uint32"
    return f"type({node.physical_type},{node.converted_type},{node.logical_tag})"


def _verify_row_groups_within_bounds(
    parquet_path: Path,
    num_rows: int,
    row_groups: list[_RowGroupSummary],
    data_end_offset: int,
    expected_col_count: int,
) -> None:
    """Confirma que os dados comprimidos de todos os row_groups cabem na região de dados do arquivo."""
    if num_rows > 0 and (not row_groups or data_end_offset <= 4):
        raise ValueError(
            f"Arquivo Parquet truncado em '{parquet_path}': {num_rows} linhas declaradas sem dados de row_groups."
        )
    if sum(rg.num_rows for rg in row_groups) != num_rows:
        raise ValueError(
            f"Arquivo Parquet corrompido em '{parquet_path}': soma de linhas dos row_groups diverge do rodapé."
        )
    for rg in row_groups:
        cols = rg.columns or []
        if len(cols) != expected_col_count:
            raise ValueError(
                f"Arquivo Parquet corrompido em '{parquet_path}': contagem de colunas divergente em row_group."
            )
        for span in cols:
            if span.compressed_size <= 0:
                continue
            start_offset = (
                span.dict_offset
                if span.dict_offset is not None and span.dict_offset > 0
                else span.data_offset
            )
            if (
                start_offset < 4
                or start_offset + span.compressed_size > data_end_offset
            ):
                raise ValueError(
                    f"Arquivo Parquet truncado em '{parquet_path}': dados de coluna fora dos limites do arquivo."
                )


def validate_completed_parquet(parquet_path: Path, table_name: str) -> int:
    """Valida existência, framing binário, integridade contra truncamento e esquema da tabela.

    Args:
        parquet_path: Caminho local do arquivo `.parquet`.
        table_name: Nome da tabela canônica da partição (ex.: `'empresas'`).

    Returns:
        Contagem de linhas registrada no rodapé `FileMetaData` do arquivo Parquet.

    Raises:
        FileNotFoundError: Se o arquivo Parquet não existir no disco.
        ValueError: Se o arquivo for link simbólico, estiver truncado/corrompido ou
            apresentar esquema incompatível com `table_name`.
    """
    if parquet_path.is_symlink():
        raise ValueError(
            f"Arquivo Parquet recusado por ser link simbólico: '{parquet_path}'."
        )
    if not parquet_path.is_file():
        raise FileNotFoundError(
            f"Arquivo Parquet ausente para partição marcada como concluída ('{table_name}'): '{parquet_path}'."
        )

    file_size = parquet_path.stat().st_size
    if file_size < _MIN_PARQUET_BYTES:
        raise ValueError(
            f"Arquivo Parquet truncado ou inválido em '{parquet_path}' ({file_size} bytes)."
        )

    with parquet_path.open("rb") as handle:
        head_magic = handle.read(4)
        handle.seek(file_size - 8)
        tail = handle.read(8)
        footer_len = struct.unpack("<I", tail[:4])[0]
        tail_magic = tail[4:]

        if head_magic != _PARQUET_MAGIC or tail_magic != _PARQUET_MAGIC:
            raise ValueError(
                f"Arquivo Parquet truncado ou corrompido (assinatura PAR1 ausente) em '{parquet_path}'."
            )
        if (
            footer_len <= 0
            or footer_len > _MAX_PARQUET_FOOTER_BYTES
            or _MIN_PARQUET_BYTES + footer_len > file_size
        ):
            raise ValueError(
                f"Arquivo Parquet truncado em '{parquet_path}': tamanho de rodapé inválido ({footer_len} bytes)."
            )

        data_end_offset = file_size - 8 - footer_len
        handle.seek(data_end_offset)
        footer_bytes = handle.read(footer_len)

    schema_nodes, num_rows, row_groups = _parse_file_metadata(footer_bytes)
    root_children = schema_nodes[0].num_children
    leaf_nodes = schema_nodes[1:]
    if root_children is not None and len(leaf_nodes) != root_children:
        raise ValueError(
            f"Esquema Parquet aninhado ou malformado inesperado em '{parquet_path}'."
        )

    _verify_row_groups_within_bounds(
        parquet_path=parquet_path,
        num_rows=num_rows,
        row_groups=row_groups,
        data_end_offset=data_end_offset,
        expected_col_count=len(leaf_nodes),
    )

    normalized_table = table_name.strip().lower()
    canonical_table = _TABLE_ALIASES.get(normalized_table, normalized_table)
    expected_schema = EXPECTED_RFB_PARQUET_SCHEMAS.get(canonical_table)
    if expected_schema is not None:
        actual_schema = tuple(
            (node.name, _classify_column_type(node)) for node in leaf_nodes
        )
        if actual_schema != expected_schema:
            raise ValueError(
                f"Esquema Parquet inesperado para a tabela '{canonical_table}' em '{parquet_path}': "
                f"obtido {list(actual_schema)}, esperado {list(expected_schema)}."
            )

    return num_rows
