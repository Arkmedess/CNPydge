from typing import Literal

type TableKindStr = Literal[
    "empresas",
    "socios",
    "estabelecimentos",
    "simples",
    "cnaes",
    "motivos",
    "municipios",
    "naturezas",
    "paises",
    "qualificacoes",
]

def version() -> str:
    """Retorna a versão semântica da engine nativa compilada em Rust.

    Returns:
        String contendo a versão definida no Cargo.toml do motor nativo.
    """

def to_parquet(src: str, dst: str, kind: TableKindStr | str | None = None) -> int:
    """Converte um arquivo CSV do CNPJ para Parquet em disco liberando o GIL.

    Args:
        src: Caminho do arquivo CSV de origem no disco.
        dst: Caminho de saída do arquivo Parquet gerado.
        kind: Identificador da tabela suportada (ex.: 'empresas', 'socios', etc.).

    Returns:
        Número total de registros convertidos e gravados.

    Raises:
        RuntimeError: Se ocorrer erro de I/O, parsing de registros ou esquema Arrow inválido.
    """

def zip_to_parquet(
    src: str,
    dst: str,
    kind: TableKindStr | str,
    *,
    header_offset: int,
    compressed_size: int,
    uncompressed_size: int,
    crc32: int,
    deflated: bool,
) -> int:
    """Converte o único membro de um ZIP para Parquet, sem gravar o CSV em disco.

    Args:
        src: Caminho do ZIP de origem.
        dst: Caminho de saída do arquivo Parquet gerado.
        kind: Identificador da tabela suportada.
        header_offset: Posição do cabeçalho local do membro.
        compressed_size: Tamanho comprimido declarado.
        uncompressed_size: Tamanho descomprimido declarado.
        crc32: Soma de verificação declarada.
        deflated: Se o conteúdo usa DEFLATE; senão, está apenas guardado.

    Returns:
        Número total de registros convertidos e gravados.

    Raises:
        RuntimeError: Se o conteúdo divergir do declarado ou a conversão falhar.
    """

def write_company_store(
    dst: str,
    *,
    empresas: list[str],
    estabelecimentos: list[str],
    socios: list[str],
    simples: list[str],
) -> int:
    """Cria o arquivo de fichas a partir dos Parquets das quatro tabelas, em qualquer ordem.

    Returns:
        Total de empresas gravadas.

    Raises:
        RuntimeError: Se uma fonte faltar, tiver CNPJ inválido ou a escrita falhar.
    """

def compare_company_stores(old: str, new: str, dst: str) -> dict[str, dict[str, int]]:
    """Compara os arquivos de fichas de dois meses e grava as mudanças em Parquet.

    Returns:
        Por tabela, o número de linhas incluídas, alteradas e removidas.

    Raises:
        RuntimeError: Se um arquivo estiver corrompido ou a escrita falhar.
    """

class CompanyStore:
    """Leitura direta de fichas por CNPJ básico, segura para várias threads."""

    def __init__(self, path: str) -> None: ...
    def __len__(self) -> int: ...
    def get(self, cnpj_basico: str) -> bytes | None:
        """Retorna a ficha em JSON (UTF-8) ou `None` se a empresa não existir."""
