//! Montagem do arquivo de fichas a partir dos Parquets, em qualquer ordem de linhas.
//!
//! 1. Cada linha vira um registro curto e vai para o balde do seu início de CNPJ, em disco.
//! 2. Cada balde cabe na memória: é ordenado, agrupado por empresa e comprimido sozinho.

use crate::converter::ConvertErr;
use crate::ficha::{
    Bloco, Blocos, Campos, Chave, Dicionario, Gravador, MARCA_LINHA, MAXIMO_CAMPOS,
};
use arrow::array::{Array, AsArray, Float64Array, RecordBatch, StringArray};
use arrow::array::{UInt8Array, UInt16Array, UInt32Array};
use arrow::datatypes::{DataType, Float64Type, UInt8Type, UInt16Type, UInt32Type};
use parquet::arrow::arrow_reader::{ArrowReaderMetadata, ParquetRecordBatchReaderBuilder};
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::fs::{File, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::{Mutex, MutexGuard, PoisonError};

const COLUNA_CHAVE: &str = "cnpj_basico";
const COLUNA_ORDEM: &str = "cnpj_ordem";
const LINHAS_POR_LOTE: usize = 8 * 1024;
/// Três caracteres dão até 100 mil empresas por balde na numeração só com dígitos.
const TAMANHO_PREFIXO: usize = 3;
/// Registros acumulados por balde antes de ir para o disco.
const TAMANHO_PEDACO: usize = 64 * 1024;
const NIVEL_TEMPORARIO: i32 = 1;
/// Cada thread segura um balde inteiro; o teto mantém a memória baixa em máquinas grandes.
const MAXIMO_THREADS: usize = 8;
const BALDES_DE_AMOSTRA: usize = 16;
const BLOCOS_POR_AMOSTRA: usize = 32;
/// Chave, tabela, ordem do estabelecimento e tamanho da linha.
const CABECALHO_REGISTRO: usize = 8 + 1 + 4 + 4;

type Prefixo = [u8; TAMANHO_PREFIXO];

/// Parquets de cada tabela; as linhas podem estar em qualquer ordem.
#[derive(Debug, Clone, Default)]
pub struct Fontes {
    /// Uma linha por empresa; define quais fichas existem.
    pub empresas: Vec<PathBuf>,
    /// Matriz e filiais.
    pub estabelecimentos: Vec<PathBuf>,
    /// Quadro societário.
    pub socios: Vec<PathBuf>,
    /// Opções pelo Simples e pelo MEI.
    pub simples: Vec<PathBuf>,
}

/// Cria o arquivo de fichas e retorna o total de empresas gravadas.
///
/// Os temporários ficam ao lado do destino e são apagados ao final, com ou sem erro.
///
/// ### Erros
/// Retorna `ConvertErr` em falha de leitura ou escrita e quando um CNPJ básico é inválido.
pub fn write_fichas(fontes: &Fontes, dst: &Path) -> Result<u64, ConvertErr> {
    let threads = std::thread::available_parallelism().map_or(1, |n| n.get());
    let threads = threads.min(MAXIMO_THREADS);
    rayon::ThreadPoolBuilder::new()
        .num_threads(threads)
        .build()
        .map_err(|_| ConvertErr::InvalidFicha("falha ao criar as threads"))?
        .install(|| {
            let (campos, partes) = plan(fontes)?;
            let temporarios = Temporarios::new(dst);
            partes
                .par_iter()
                .try_for_each(|parte| parte.distribute(&temporarios))?;
            assemble(temporarios, &campos, dst, threads * 2)
        })
}

/// Um grupo de linhas de um Parquet: a menor unidade de trabalho da distribuição.
struct Parte<'a> {
    tabela: usize,
    caminho: &'a Path,
    metadados: ArrowReaderMetadata,
    grupo: usize,
}

fn plan(fontes: &Fontes) -> Result<(Campos, Vec<Parte<'_>>), ConvertErr> {
    let arquivos = [
        &fontes.empresas,
        &fontes.estabelecimentos,
        &fontes.socios,
        &fontes.simples,
    ];
    let mut campos = Campos::default();
    let mut partes = Vec::new();
    for (tabela, caminhos) in arquivos.into_iter().enumerate() {
        for caminho in caminhos {
            let metadados = ArrowReaderMetadata::load(&File::open(caminho)?, Default::default())?;
            let nomes: Vec<String> = metadados
                .schema()
                .fields()
                .iter()
                .map(|campo| campo.name().clone())
                .filter(|nome| nome != COLUNA_CHAVE)
                .collect();
            if nomes.len() > MAXIMO_CAMPOS {
                return Err(ConvertErr::InvalidFicha("tabela com campos demais"));
            }
            if campos[tabela].is_empty() {
                campos[tabela] = nomes;
            } else if campos[tabela] != nomes {
                return Err(ConvertErr::InvalidFicha("arquivos com colunas diferentes"));
            }
            partes.extend(
                (0..metadados.metadata().num_row_groups()).map(|grupo| Parte {
                    tabela,
                    caminho,
                    metadados: metadados.clone(),
                    grupo,
                }),
            );
        }
    }
    Ok((campos, partes))
}

impl Parte<'_> {
    fn distribute(&self, temporarios: &Temporarios) -> Result<(), ConvertErr> {
        let arquivo = File::open(self.caminho)?;
        let lotes =
            ParquetRecordBatchReaderBuilder::new_with_metadata(arquivo, self.metadados.clone())
                .with_row_groups(vec![self.grupo])
                .with_batch_size(LINHAS_POR_LOTE)
                .build()?;
        let mut baldes: BTreeMap<Prefixo, Vec<u8>> = BTreeMap::new();
        for lote in lotes {
            let lote = lote?;
            let linhas = Linhas::new(&lote, self.tabela)?;
            for i in 0..lote.num_rows() {
                let chave = linhas.key(i)?;
                let balde = baldes.entry(prefix(chave)).or_default();
                linhas.write_record(balde, chave, i);
                if balde.len() >= TAMANHO_PEDACO {
                    temporarios.append(prefix(chave), balde)?;
                    balde.clear();
                }
            }
        }
        baldes
            .iter()
            .filter(|(_, balde)| !balde.is_empty())
            .try_for_each(|(prefixo, balde)| temporarios.append(*prefixo, balde))
    }
}

fn prefix(chave: Chave) -> Prefixo {
    [chave[0], chave[1], chave[2]]
}

/// Coluna com o tipo já resolvido, para não repetir a conversão a cada célula.
enum Coluna<'a> {
    Texto(&'a StringArray),
    U8(&'a UInt8Array),
    U16(&'a UInt16Array),
    U32(&'a UInt32Array),
    F64(&'a Float64Array),
}

impl<'a> Coluna<'a> {
    fn new(coluna: &'a dyn Array) -> Result<Self, ConvertErr> {
        Ok(match coluna.data_type() {
            DataType::Utf8 => Self::Texto(coluna.as_string()),
            DataType::UInt8 => Self::U8(coluna.as_primitive::<UInt8Type>()),
            DataType::UInt16 => Self::U16(coluna.as_primitive::<UInt16Type>()),
            DataType::UInt32 => Self::U32(coluna.as_primitive::<UInt32Type>()),
            DataType::Float64 => Self::F64(coluna.as_primitive::<Float64Type>()),
            _ => return Err(ConvertErr::InvalidFicha("tipo de coluna não suportado")),
        })
    }

    /// Escreve o campo no formato JSON; valores vazios ficam de fora.
    fn write(&self, saida: &mut Vec<u8>, campo: u8, i: usize) {
        match self {
            Self::Texto(textos) if textos.is_valid(i) && !textos.value(i).is_empty() => {
                saida.push(campo);
                write_json_string(saida, textos.value(i));
            }
            Self::U8(numeros) if numeros.is_valid(i) => {
                saida.push(campo);
                write_integer(saida, u32::from(numeros.value(i)));
            }
            Self::U16(numeros) if numeros.is_valid(i) => {
                saida.push(campo);
                write_integer(saida, u32::from(numeros.value(i)));
            }
            Self::U32(numeros) if numeros.is_valid(i) => {
                saida.push(campo);
                write_integer(saida, numeros.value(i));
            }
            Self::F64(numeros) if numeros.is_valid(i) => {
                saida.push(campo);
                // Escrever em um Vec não falha.
                let _ = write!(saida, "{}", numeros.value(i));
            }
            _ => {}
        }
    }
}

struct Linhas<'a> {
    tabela: usize,
    chaves: &'a StringArray,
    ordens: Option<&'a StringArray>,
    colunas: Vec<Coluna<'a>>,
}

impl<'a> Linhas<'a> {
    fn new(lote: &'a RecordBatch, tabela: usize) -> Result<Self, ConvertErr> {
        let esquema = lote.schema();
        let texto = |nome| {
            let coluna = lote.column_by_name(nome)?;
            coluna.as_string_opt::<i32>()
        };
        let colunas = lote
            .columns()
            .iter()
            .zip(esquema.fields())
            .filter(|(_, campo)| campo.name() != COLUNA_CHAVE)
            .map(|(coluna, _)| Coluna::new(coluna.as_ref()))
            .collect::<Result<_, _>>()?;
        Ok(Self {
            tabela,
            chaves: texto(COLUNA_CHAVE).ok_or(ConvertErr::InvalidFicha("tabela sem CNPJ"))?,
            ordens: texto(COLUNA_ORDEM),
            colunas,
        })
    }

    fn key(&self, i: usize) -> Result<Chave, ConvertErr> {
        let chave = self.chaves.value(i).as_bytes().try_into();
        chave.map_err(|_| ConvertErr::InvalidFicha("CNPJ básico sem 8 caracteres"))
    }

    fn write_record(&self, saida: &mut Vec<u8>, chave: Chave, i: usize) {
        let ordem = self
            .ordens
            .and_then(|o| o.value(i).as_bytes().try_into().ok());
        saida.extend_from_slice(&chave);
        saida.push(self.tabela as u8);
        saida.extend_from_slice(&ordem.unwrap_or([0u8; 4]));
        let posicao_tamanho = saida.len();
        saida.extend_from_slice(&[0; 4]);
        let inicio = saida.len();
        saida.push(MARCA_LINHA + self.tabela as u8);
        for (campo, coluna) in (1u8..).zip(&self.colunas) {
            coluna.write(saida, campo, i);
        }
        let tamanho = (saida.len() - inicio) as u32;
        saida[posicao_tamanho..inicio].copy_from_slice(&tamanho.to_le_bytes());
    }
}

fn write_integer(saida: &mut Vec<u8>, mut numero: u32) {
    let mut digitos = [0u8; 10];
    let mut inicio = digitos.len();
    loop {
        inicio -= 1;
        digitos[inicio] = b'0' + (numero % 10) as u8;
        numero /= 10;
        if numero == 0 {
            break;
        }
    }
    saida.extend_from_slice(&digitos[inicio..]);
}

fn write_json_string(saida: &mut Vec<u8>, texto: &str) {
    let especial = |byte: u8| byte < 0x20 || byte == b'"' || byte == b'\\';
    saida.push(b'"');
    if !texto.bytes().any(especial) {
        saida.extend_from_slice(texto.as_bytes());
        saida.push(b'"');
        return;
    }
    for byte in texto.bytes() {
        match byte {
            b'"' | b'\\' => saida.extend_from_slice(&[b'\\', byte]),
            0..0x20 => {
                let _ = write!(saida, "\\u{byte:04x}");
            }
            _ => saida.push(byte),
        }
    }
    saida.push(b'"');
}

/// Baldes em disco: um arquivo por primeiro caractere do CNPJ, apagado assim que é usado.
struct Temporarios {
    base: PathBuf,
    estado: Mutex<Estado>,
}

#[derive(Default)]
struct Estado {
    arquivos: BTreeMap<u8, (File, u64)>,
    baldes: BTreeMap<Prefixo, Vec<Pedaco>>,
}

#[derive(Clone, Copy)]
struct Pedaco {
    posicao: u64,
    comprimido: usize,
    original: usize,
}

impl Temporarios {
    fn new(dst: &Path) -> Self {
        Self {
            base: dst.to_path_buf(),
            estado: Mutex::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, Estado> {
        self.estado.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn path(&self, inicial: u8) -> PathBuf {
        let mut nome = self.base.as_os_str().to_owned();
        nome.push(format!(".{inicial:02x}.tmp"));
        nome.into()
    }

    fn append(&self, prefixo: Prefixo, registros: &[u8]) -> Result<(), ConvertErr> {
        let dados = zstd::bulk::compress(registros, NIVEL_TEMPORARIO)?;
        let mut estado = self.state();
        let Estado { arquivos, baldes } = &mut *estado;
        let (arquivo, posicao) = match arquivos.entry(prefixo[0]) {
            Entry::Occupied(aberto) => aberto.into_mut(),
            Entry::Vacant(vaga) => {
                let caminho = self.path(prefixo[0]);
                // Sobra de uma rodada interrompida; `create_new` recusa link plantado no lugar.
                let _ = std::fs::remove_file(&caminho);
                let novo = OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(caminho)?;
                vaga.insert((novo, 0))
            }
        };
        arquivo.write_all(&dados)?;
        baldes.entry(prefixo).or_default().push(Pedaco {
            posicao: *posicao,
            comprimido: dados.len(),
            original: registros.len(),
        });
        *posicao += dados.len() as u64;
        Ok(())
    }

    fn read(&self, prefixo: Prefixo, pedacos: &[Pedaco]) -> Result<Vec<u8>, ConvertErr> {
        let mut arquivo = File::open(self.path(prefixo[0]))?;
        let mut registros = Vec::with_capacity(pedacos.iter().map(|p| p.original).sum());
        let mut comprimido = Vec::new();
        for pedaco in pedacos {
            comprimido.resize(pedaco.comprimido, 0);
            arquivo.seek(SeekFrom::Start(pedaco.posicao))?;
            arquivo.read_exact(&mut comprimido)?;
            registros.extend(zstd::bulk::decompress(&comprimido, pedaco.original)?);
        }
        Ok(registros)
    }

    fn remove(&self, inicial: u8) {
        self.state().arquivos.remove(&inicial);
        let _ = std::fs::remove_file(self.path(inicial));
    }
}

impl Drop for Temporarios {
    fn drop(&mut self) {
        let iniciais: Vec<u8> = self.state().arquivos.keys().copied().collect();
        iniciais
            .into_iter()
            .for_each(|inicial| self.remove(inicial));
    }
}

fn assemble(
    temporarios: Temporarios,
    campos: &Campos,
    dst: &Path,
    baldes_por_vez: usize,
) -> Result<u64, ConvertErr> {
    let baldes: Vec<(Prefixo, Vec<Pedaco>)> = std::mem::take(&mut temporarios.state().baldes)
        .into_iter()
        .collect();
    let montar = |(prefixo, pedacos): &(Prefixo, Vec<Pedaco>)| {
        group_companies(&temporarios.read(*prefixo, pedacos)?)
    };

    let salto = baldes.len().div_ceil(BALDES_DE_AMOSTRA).max(1);
    let amostras: Vec<Bloco> = baldes
        .par_iter()
        .step_by(salto)
        .map(|balde| Ok(spread_sample(montar(balde)?.lista)))
        .collect::<Result<Vec<_>, ConvertErr>>()?
        .into_iter()
        .flatten()
        .collect();
    let dicionario = Dicionario::train(&amostras);

    let mut gravador = Gravador::new(dst, campos, &dicionario)?;
    for mesma_inicial in baldes.chunk_by(|a, b| a.0[0] == b.0[0]) {
        for janela in mesma_inicial.chunks(baldes_por_vez) {
            let prontos = janela
                .par_iter()
                .map(|balde| montar(balde)?.compress(&dicionario))
                .collect::<Result<Vec<_>, ConvertErr>>()?;
            prontos.iter().try_for_each(|p| gravador.write(p))?;
        }
        temporarios.remove(mesma_inicial[0].0[0]);
    }
    gravador.finish()
}

/// Poucos blocos espalhados pelo balde, suficientes para treinar o dicionário.
fn spread_sample(blocos: Vec<Bloco>) -> Vec<Bloco> {
    let salto = blocos.len().div_ceil(BLOCOS_POR_AMOSTRA).max(1);
    blocos.into_iter().step_by(salto).collect()
}

/// Uma linha do balde. A ordem dos campos é a ordem em que as linhas entram na ficha; o texto
/// no fim deixa o resultado igual mesmo quando as threads gravam em outra sequência.
#[derive(PartialEq, Eq, PartialOrd, Ord)]
struct Registro<'a> {
    chave: Chave,
    tabela: u8,
    ordem: [u8; 4],
    linha: &'a [u8],
}

fn group_companies(dados: &[u8]) -> Result<Blocos, ConvertErr> {
    let mut registros =
        parse_records(dados).ok_or(ConvertErr::InvalidFicha("balde temporário corrompido"))?;
    registros.sort_unstable();
    let mut blocos = Blocos::default();
    let mut linhas: Vec<&[u8]> = Vec::new();
    for empresa in registros.chunk_by(|a, b| a.chave == b.chave) {
        let fim_repetidas = empresa.partition_point(|r| r.tabela == 0);
        let (repetidas, outras) = empresa.split_at(fim_repetidas);
        // A Receita repete empresas com uma das linhas quase vazia: vale a mais completa.
        let Some(principal) = repetidas.iter().max_by_key(|r| r.linha.len()) else {
            continue;
        };
        linhas.clear();
        linhas.push(principal.linha);
        linhas.extend(outras.iter().map(|r| r.linha));
        blocos.push(principal.chave, &linhas)?;
    }
    Ok(blocos)
}

fn parse_records(mut dados: &[u8]) -> Option<Vec<Registro<'_>>> {
    let mut registros = Vec::with_capacity(dados.len() / 128);
    while !dados.is_empty() {
        let (cabecalho, resto) = dados.split_at_checked(CABECALHO_REGISTRO)?;
        let tamanho = u32::from_le_bytes(cabecalho[13..].try_into().ok()?) as usize;
        let (linha, resto) = resto.split_at_checked(tamanho)?;
        registros.push(Registro {
            chave: cabecalho[..8].try_into().ok()?,
            tabela: cabecalho[8],
            ordem: cabecalho[9..13].try_into().ok()?,
            linha,
        });
        dados = resto;
    }
    Some(registros)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ficha::Fichas;
    use arrow::array::ArrayRef;
    use parquet::arrow::ArrowWriter;
    use parquet::file::properties::WriterProperties;
    use std::sync::Arc;

    fn folder(nome: &str) -> PathBuf {
        let pasta = std::env::temp_dir().join(format!("cnpydge_{}_{nome}", std::process::id()));
        std::fs::create_dir_all(&pasta).expect("criar pasta");
        pasta
    }

    fn write_parquet(caminho: &Path, colunas: Vec<(&str, ArrayRef)>) {
        let lote = RecordBatch::try_from_iter_with_nullable(
            colunas.into_iter().map(|(nome, dados)| (nome, dados, true)),
        )
        .expect("lote");
        let arquivo = File::create(caminho).expect("criar");
        let opcoes = WriterProperties::builder()
            .set_max_row_group_size(700)
            .build();
        let mut writer = ArrowWriter::try_new(arquivo, lote.schema(), Some(opcoes)).expect("abrir");
        writer.write(&lote).expect("gravar");
        writer.close().expect("fechar");
    }

    fn text(valores: Vec<String>) -> ArrayRef {
        Arc::new(StringArray::from(valores))
    }

    /// Duas filiais por empresa, gravadas da última para a primeira.
    fn sources(pasta: &Path, chaves: &[String]) -> Fontes {
        let total = chaves.len();
        let caminho = |nome: &str| pasta.join(format!("{nome}.parquet"));
        write_parquet(
            &caminho("empresas"),
            vec![
                ("cnpj_basico", text(chaves.to_vec())),
                (
                    "razao_social",
                    text(chaves.iter().map(|c| format!("AÇÃO \"{c}\"\t")).collect()),
                ),
                ("capital", Arc::new(Float64Array::from(vec![1500.5; total]))),
            ],
        );
        write_parquet(
            &caminho("estabelecimentos"),
            vec![
                ("cnpj_basico", text([chaves, chaves].concat())),
                (
                    "cnpj_ordem",
                    text(
                        [
                            vec!["0002".to_string(); total],
                            vec!["0001".to_string(); total],
                        ]
                        .concat(),
                    ),
                ),
                (
                    "municipio",
                    Arc::new(UInt16Array::from(vec![7107; total * 2])),
                ),
                ("vazio", text(vec![String::new(); total * 2])),
            ],
        );
        // Só a primeira empresa tem sócio e Simples; "00000000" não existe em empresas.
        for nome in ["socios", "simples"] {
            write_parquet(
                &caminho(nome),
                vec![
                    (
                        "cnpj_basico",
                        text(vec![chaves[0].clone(), "00000000".to_string()]),
                    ),
                    ("valor", text(vec!["Y".into(), "X".into()])),
                ],
            );
        }
        Fontes {
            empresas: vec![caminho("empresas")],
            estabelecimentos: vec![caminho("estabelecimentos")],
            socios: vec![caminho("socios")],
            simples: vec![caminho("simples")],
        }
    }

    fn keys(total: usize) -> Vec<String> {
        (1..=total)
            .map(|i| format!("{:08}", i * 20_000 + i))
            .collect()
    }

    #[test]
    fn test_every_company_is_found_and_missing_ones_are_not() {
        let pasta = folder("fichas_ok");
        let mut chaves = keys(4000);
        // O CNPJ passou a aceitar letras em 2026.
        chaves.push("A1B2C3D4".to_string());
        let destino = pasta.join("fichas");
        let total = write_fichas(&sources(&pasta, &chaves), &destino).expect("gravar");
        assert_eq!(total, 4001);

        let fichas = Fichas::open(&destino).expect("abrir");
        assert_eq!(fichas.len(), 4001);
        for chave in &chaves {
            let ficha = fichas.get(chave.as_bytes()).expect("ler").expect("achar");
            assert!(ficha.starts_with(format!("{{\"cnpj_basico\":\"{chave}\"").as_bytes()));
        }
        for ausente in ["00000000", "00000003", "99999999", "123", ""] {
            assert_eq!(fichas.get(ausente.as_bytes()).expect("ler"), None);
        }
        let primeira = fichas.get(b"00020001").expect("ler").expect("achar");
        assert_eq!(
            String::from_utf8(primeira).expect("utf8"),
            "{\"cnpj_basico\":\"00020001\",\"razao_social\":\"AÇÃO \\\"00020001\\\"\\u0009\",\
             \"capital\":1500.5,\"estabelecimentos\":[{\"cnpj_ordem\":\"0001\",\"municipio\":7107},\
             {\"cnpj_ordem\":\"0002\",\"municipio\":7107}],\"socios\":[{\"valor\":\"Y\"}],\
             \"simples\":{\"valor\":\"Y\"}}"
        );
        let sobras = std::fs::read_dir(&pasta).expect("listar").count();
        assert_eq!(sobras, 5, "temporários esquecidos");
        let _ = std::fs::remove_dir_all(pasta);
    }

    #[test]
    fn test_most_complete_of_repeated_companies_wins() {
        let pasta = folder("fichas_repetida");
        let mut fontes = sources(&pasta, &["00000001".to_string()]);
        let vazia = pasta.join("vazia.parquet");
        write_parquet(
            &vazia,
            vec![
                ("cnpj_basico", text(vec!["00000001".into()])),
                ("razao_social", text(vec![String::new()])),
                ("capital", Arc::new(Float64Array::from(vec![0.0]))),
            ],
        );
        fontes.empresas.push(vazia);
        let destino = pasta.join("fichas");
        assert_eq!(write_fichas(&fontes, &destino).expect("gravar"), 1);
        let fichas = Fichas::open(&destino).expect("abrir");
        let ficha = fichas.get(b"00000001").expect("ler").expect("achar");
        assert!(String::from_utf8(ficha).expect("utf8").contains("AÇÃO"));
        let _ = std::fs::remove_dir_all(pasta);
    }

    #[test]
    fn test_invalid_key_is_refused_without_leftovers() {
        let pasta = folder("fichas_chave");
        let fontes = sources(&pasta, &["00000001".to_string(), "123".to_string()]);
        let destino = pasta.join("fichas");
        assert!(write_fichas(&fontes, &destino).is_err());
        assert_eq!(std::fs::read_dir(&pasta).expect("listar").count(), 4);
        let _ = std::fs::remove_dir_all(pasta);
    }

    #[test]
    fn test_integers_are_written_in_full() {
        for numero in [0, 7, 10, 7107, u32::MAX] {
            let mut saida = Vec::new();
            write_integer(&mut saida, numero);
            assert_eq!(String::from_utf8(saida).expect("utf8"), numero.to_string());
        }
    }

    #[test]
    fn test_damaged_file_is_refused() {
        let pasta = folder("fichas_dano");
        let caminho = pasta.join("fichas");
        write_fichas(&sources(&pasta, &keys(4000)), &caminho).expect("gravar");
        let original = std::fs::read(&caminho).expect("ler");
        let u64_at = |i: usize| u64::from_le_bytes(original[i..i + 8].try_into().expect("u64"));
        let inicio_rodape = original.len() - 36;
        let inicio_blocos = u64_at(u64_at(inicio_rodape) as usize + 8) as usize;
        assert!(inicio_blocos > 2000, "sem dicionário");

        for tamanho in [0, 7, 20, original.len() - 1] {
            std::fs::write(&caminho, &original[..tamanho]).expect("truncar");
            assert!(Fichas::open(&caminho).is_err(), "{tamanho}");
        }
        // Assinatura, nomes dos campos, dicionário, índice e rodapé.
        for posicao in [
            0,
            9,
            15,
            inicio_blocos - 1,
            inicio_rodape - 1,
            inicio_rodape + 9,
        ] {
            let mut alterado = original.clone();
            alterado[posicao] ^= 1;
            std::fs::write(&caminho, &alterado).expect("alterar");
            assert!(Fichas::open(&caminho).is_err(), "{posicao}");
        }

        let mut bloco = original;
        bloco[inicio_blocos + 5] ^= 1;
        std::fs::write(&caminho, &bloco).expect("alterar");
        let fichas = Fichas::open(&caminho).expect("índice íntegro");
        assert!(fichas.get(b"00020001").is_err());
        let _ = std::fs::remove_dir_all(pasta);
    }
}
