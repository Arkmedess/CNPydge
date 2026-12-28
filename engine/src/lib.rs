//! Motor nativo compilado em Rust com bindings PyO3 para processamento analítico do CNPJ.
//!
//! Fornece bindings de alta vazão para descarregar o parsing e a conversão de arquivos
//! massivos do CNPJ diretamente para Apache Parquet com liberação explícita do GIL.

#![allow(unsafe_op_in_unsafe_fn, clippy::useless_conversion)]

pub mod converter;
pub mod dominio;
pub mod empresa;
pub mod estabelecimento;
pub mod ficha;
pub mod ficha_montagem;
pub mod mudancas;
pub mod reader;
pub mod simples;
pub mod socio;
pub mod util;
pub mod zip_stream;

use converter::TableKind;
use ficha::{Fichas, TABELAS};
use ficha_montagem::{Fontes, write_fichas};
use mudancas::{Tipo, compare_fichas};
use pyo3::exceptions::PyRuntimeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use zip_stream::ZipMember;

/// Retorna a versão semântica do motor nativo compilado em Rust.
///
/// ### Retorno
/// Retorna a versão estática declarada no `Cargo.toml` (`CARGO_PKG_VERSION`).
#[pyfunction]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Converte um arquivo CSV do CNPJ para Apache Parquet liberando o GIL do Python.
///
/// ### Parâmetros
/// - `py`: Marcador de thread do runtime Python utilizado para manipulação do GIL.
/// - `src`: Caminho para o arquivo CSV de origem no disco.
/// - `dst`: Caminho de destino onde o arquivo Parquet colunar será criado.
/// - `kind`: Nome opcional da entidade cadastral do CNPJ (padrão: `"empresas"`).
///
/// ### Retorno
/// Retorna `PyResult<usize>` contendo o número total de linhas processadas e persistidas.
///
/// ### Erros
/// Lança `PyRuntimeError` caso o arquivo fonte não possa ser lido, o tipo da tabela
/// não seja reconhecido ou ocorra falha de serialização nos batches Arrow/Parquet.
///
/// ### Concorrência
/// Toda a operação de leitura mapeada, parsing e escrita colunar é executada sob
/// `py.allow_threads`, liberando totalmente o GIL do interpretador Python.
#[pyfunction]
#[pyo3(signature = (src, dst, kind=None))]
fn to_parquet(py: Python<'_>, src: &str, dst: &str, kind: Option<&str>) -> PyResult<usize> {
    let table_kind: TableKind = match kind {
        Some(k) => TableKind::parse(k).map_err(|e| PyRuntimeError::new_err(e.to_string()))?,
        None => TableKind::Empresas,
    };

    py.allow_threads(|| {
        converter::to_parquet(src, dst, table_kind)
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    })
}

/// Converte o único membro de um ZIP para Parquet, sem CSV em disco e sem o GIL.
///
/// ### Parâmetros
/// - `src`, `dst`: Caminhos do ZIP de origem e do Parquet de destino.
/// - `kind`: Nome da tabela do CNPJ.
/// - `header_offset`, `compressed_size`, `uncompressed_size`, `crc32`, `deflated`: Dados do membro,
///   lidos do diretório central do ZIP e validados por quem chama.
///
/// ### Erros
/// Lança `PyRuntimeError` se o conteúdo divergir do declarado ou a conversão falhar.
#[pyfunction]
#[pyo3(signature = (src, dst, kind, *, header_offset, compressed_size, uncompressed_size, crc32, deflated))]
#[allow(clippy::too_many_arguments)]
fn zip_to_parquet(
    py: Python<'_>,
    src: &str,
    dst: &str,
    kind: &str,
    header_offset: u64,
    compressed_size: u64,
    uncompressed_size: u64,
    crc32: u32,
    deflated: bool,
) -> PyResult<usize> {
    let member = ZipMember {
        header_offset,
        compressed_size,
        uncompressed_size,
        crc32,
        deflated,
    };
    py.allow_threads(|| {
        let table_kind = TableKind::parse(kind)?;
        zip_stream::zip_to_parquet(Path::new(src), Path::new(dst), table_kind, member)
    })
    .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

/// Cria o arquivo de fichas a partir dos Parquets das quatro tabelas, em qualquer ordem.
///
/// ### Retorno
/// Total de empresas gravadas.
///
/// ### Erros
/// Lança `PyRuntimeError` se uma fonte faltar, tiver CNPJ inválido ou a escrita falhar.
#[pyfunction]
#[pyo3(signature = (dst, *, empresas, estabelecimentos, socios, simples))]
fn write_company_store(
    py: Python<'_>,
    dst: PathBuf,
    empresas: Vec<PathBuf>,
    estabelecimentos: Vec<PathBuf>,
    socios: Vec<PathBuf>,
    simples: Vec<PathBuf>,
) -> PyResult<u64> {
    let fontes = Fontes {
        empresas,
        estabelecimentos,
        socios,
        simples,
    };
    py.allow_threads(|| write_fichas(&fontes, &dst))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))
}

/// Compara os arquivos de fichas de dois meses e grava as mudanças em Parquet.
///
/// ### Retorno
/// Linhas incluídas, alteradas e removidas por tabela.
///
/// ### Erros
/// Lança `PyRuntimeError` se um arquivo estiver corrompido ou a escrita falhar.
#[pyfunction]
fn compare_company_stores(
    py: Python<'_>,
    old: PathBuf,
    new: PathBuf,
    dst: PathBuf,
) -> PyResult<BTreeMap<&'static str, BTreeMap<&'static str, u64>>> {
    let contagens = py
        .allow_threads(|| compare_fichas(&old, &new, &dst))
        .map_err(|e| PyRuntimeError::new_err(e.to_string()))?;
    let por_tipo = |totais: [u64; 3]| {
        Tipo::TODOS
            .map(Tipo::name)
            .into_iter()
            .zip(totais)
            .collect()
    };
    Ok(TABELAS.into_iter().zip(contagens.map(por_tipo)).collect())
}

/// Leitura direta de fichas por CNPJ básico, segura para várias threads.
#[pyclass(frozen)]
struct CompanyStore {
    fichas: Fichas,
}

#[pymethods]
impl CompanyStore {
    #[new]
    fn new(path: &str) -> PyResult<Self> {
        Fichas::open(Path::new(path))
            .map(|fichas| Self { fichas })
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }

    fn __len__(&self) -> usize {
        usize::try_from(self.fichas.len()).unwrap_or(usize::MAX)
    }

    /// Retorna a ficha em JSON (UTF-8) ou `None` se a empresa não existir.
    fn get<'py>(
        &self,
        py: Python<'py>,
        cnpj_basico: &str,
    ) -> PyResult<Option<Bound<'py, PyBytes>>> {
        py.allow_threads(|| self.fichas.get(cnpj_basico.as_bytes()))
            .map(|ficha| ficha.map(|json| PyBytes::new_bound(py, &json)))
            .map_err(|e| PyRuntimeError::new_err(e.to_string()))
    }
}

/// Ponto de entrada e registro de funções do módulo nativo CPython (`cnpydge._core`).
#[pymodule]
fn _core(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(version, m)?)?;
    m.add_function(wrap_pyfunction!(to_parquet, m)?)?;
    m.add_function(wrap_pyfunction!(zip_to_parquet, m)?)?;
    m.add_function(wrap_pyfunction!(write_company_store, m)?)?;
    m.add_function(wrap_pyfunction!(compare_company_stores, m)?)?;
    m.add_class::<CompanyStore>()?;
    Ok(())
}
