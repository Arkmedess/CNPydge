//! Arquivo de fichas: uma empresa por registro, com leitura direta por CNPJ básico em JSON.
//!
//! Formato: assinatura, nomes dos campos, dicionário de compressão, blocos Zstandard com
//! registros em ordem de CNPJ, índice com o primeiro CNPJ de cada bloco e rodapé de tamanho
//! fixo. Uma consulta lê e descomprime um só bloco.
//!
//! Dentro do bloco cada linha começa com a marca da tabela, e cada campo com um byte no lugar
//! do nome. Esses bytes nunca aparecem no texto, e o JSON só é montado para a empresa pedida.

use crate::converter::ConvertErr;
use flate2::Crc;
use memmap2::Mmap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;
use zstd::bulk::{Compressor, Decompressor};
use zstd::dict::{DecoderDictionary, EncoderDictionary, from_samples};
use zstd::zstd_safe::get_frame_content_size;

const ASSINATURA: &[u8; 8] = b"CNPJFCH1";
const TAMANHO_CHAVE: usize = 8;
/// Chave, posição do bloco e CRC-32 do bloco comprimido.
const TAMANHO_ENTRADA: usize = TAMANHO_CHAVE + 8 + 4;
/// Posição do índice, número de blocos, número de empresas, CRC-32 de tudo que não é bloco e
/// assinatura.
const TAMANHO_RODAPE: usize = 8 + 8 + 8 + 4 + 8;
/// Blocos maiores comprimem melhor; menores deixam a consulta mais rápida.
const TAMANHO_BLOCO: usize = 16 * 1024;
/// Limite de memória por consulta, mesmo com um arquivo adulterado.
const MAIOR_BLOCO: usize = 256 * 1024 * 1024;
const TAMANHO_AMOSTRA: usize = 1024;
const TAMANHO_DICIONARIO: usize = 32 * 1024;
/// Níveis maiores e dicionário maior poupam 7% do arquivo, mas dobram o tempo de montagem.
const NIVEL_COMPRESSAO: i32 = 6;

pub(crate) const TABELAS: [&str; 4] = ["empresas", "estabelecimentos", "socios", "simples"];
/// Primeira marca de linha; a tabela é a distância até ela. Não existe em texto UTF-8.
pub(crate) const MARCA_LINHA: u8 = 0xF8;
const ULTIMA_MARCA: u8 = MARCA_LINHA + TABELAS.len() as u8 - 1;
/// Campos usam os bytes de controle, que no JSON só aparecem escapados.
pub(crate) const MAXIMO_CAMPOS: usize = 0x1F;

pub(crate) type Chave = [u8; TAMANHO_CHAVE];

/// Nomes dos campos de cada tabela, na ordem dos bytes que os representam.
pub(crate) type Campos = [Vec<String>; TABELAS.len()];

/// Empresas vizinhas ainda sem compressão.
pub(crate) struct Bloco {
    primeira: Chave,
    dados: Vec<u8>,
}

/// Junta fichas em blocos, na ordem em que chegam.
#[derive(Default)]
pub(crate) struct Blocos {
    pub(crate) lista: Vec<Bloco>,
    pub(crate) empresas: u64,
}

impl Blocos {
    pub(crate) fn push(&mut self, chave: Chave, linhas: &[&[u8]]) -> Result<(), ConvertErr> {
        let tamanho = linhas.iter().map(|linha| linha.len()).sum::<usize>();
        if tamanho >= MAIOR_BLOCO - TAMANHO_BLOCO {
            return Err(ConvertErr::InvalidFicha("ficha maior que 256 MB"));
        }
        let cheio = self
            .lista
            .last()
            .is_none_or(|bloco| bloco.dados.len() + tamanho > TAMANHO_BLOCO);
        if cheio {
            self.lista.push(Bloco {
                primeira: chave,
                dados: Vec::with_capacity(TAMANHO_BLOCO),
            });
        }
        if let Some(bloco) = self.lista.last_mut() {
            bloco.dados.extend_from_slice(&chave);
            bloco.dados.extend((tamanho as u32).to_le_bytes());
            for linha in linhas {
                bloco.dados.extend_from_slice(linha);
            }
        }
        self.empresas += 1;
        Ok(())
    }

    pub(crate) fn compress(&self, dicionario: &Dicionario) -> Result<Comprimidos, ConvertErr> {
        let mut compressor = Compressor::with_prepared_dictionary(&dicionario.preparado)?;
        let blocos = self
            .lista
            .iter()
            .map(|bloco| Ok((bloco.primeira, compressor.compress(&bloco.dados)?)))
            .collect::<Result<_, ConvertErr>>()?;
        Ok(Comprimidos {
            blocos,
            empresas: self.empresas,
        })
    }
}

/// Blocos prontos para gravar.
pub(crate) struct Comprimidos {
    blocos: Vec<(Chave, Vec<u8>)>,
    empresas: u64,
}

/// Trechos comuns a todas as fichas, para que blocos pequenos também comprimam bem.
pub(crate) struct Dicionario {
    bytes: Vec<u8>,
    preparado: EncoderDictionary<'static>,
}

impl Dicionario {
    pub(crate) fn train(blocos: &[Bloco]) -> Self {
        let amostras: Vec<&[u8]> = blocos
            .iter()
            .flat_map(|bloco| bloco.dados.chunks(TAMANHO_AMOSTRA))
            .collect();
        // Com poucas empresas não há o que treinar: o arquivo sai sem dicionário.
        let bytes = from_samples(&amostras, TAMANHO_DICIONARIO).unwrap_or_default();
        let preparado = EncoderDictionary::copy(&bytes, NIVEL_COMPRESSAO);
        Self { bytes, preparado }
    }
}

/// Grava o arquivo de fichas em ordem de CNPJ.
pub(crate) struct Gravador {
    arquivo: BufWriter<File>,
    posicao: u64,
    soma: Crc,
    indice: Vec<u8>,
    empresas: u64,
}

impl Gravador {
    pub(crate) fn new(
        dst: &Path,
        campos: &Campos,
        dicionario: &Dicionario,
    ) -> Result<Self, ConvertErr> {
        let campos = campos.each_ref().map(|nomes| nomes.join(",")).join("\n");
        let mut cabecalho = ASSINATURA.to_vec();
        cabecalho.extend((campos.len() as u32).to_le_bytes());
        cabecalho.extend_from_slice(campos.as_bytes());
        cabecalho.extend_from_slice(&dicionario.bytes);

        let mut arquivo = BufWriter::with_capacity(1 << 20, File::create(dst)?);
        arquivo.write_all(&cabecalho)?;
        let mut soma = Crc::new();
        soma.update(&cabecalho);
        Ok(Self {
            arquivo,
            posicao: cabecalho.len() as u64,
            soma,
            indice: Vec::new(),
            empresas: 0,
        })
    }

    pub(crate) fn write(&mut self, comprimidos: &Comprimidos) -> Result<(), ConvertErr> {
        for (primeira, dados) in &comprimidos.blocos {
            self.indice.extend_from_slice(primeira);
            self.indice.extend(self.posicao.to_le_bytes());
            self.indice.extend(crc32(dados).to_le_bytes());
            self.arquivo.write_all(dados)?;
            self.posicao += dados.len() as u64;
        }
        self.empresas += comprimidos.empresas;
        Ok(())
    }

    /// Grava o índice, garante os dados em disco e retorna o total de empresas.
    pub(crate) fn finish(mut self) -> Result<u64, ConvertErr> {
        let blocos = (self.indice.len() / TAMANHO_ENTRADA) as u64;
        self.soma.update(&self.indice);
        self.arquivo.write_all(&self.indice)?;
        self.arquivo.write_all(&self.posicao.to_le_bytes())?;
        self.arquivo.write_all(&blocos.to_le_bytes())?;
        self.arquivo.write_all(&self.empresas.to_le_bytes())?;
        self.arquivo.write_all(&self.soma.sum().to_le_bytes())?;
        self.arquivo.write_all(ASSINATURA)?;
        let arquivo = self.arquivo.into_inner().map_err(|e| e.into_error())?;
        arquivo.sync_all()?;
        Ok(self.empresas)
    }
}

fn crc32(dados: &[u8]) -> u32 {
    let mut crc = Crc::new();
    crc.update(dados);
    crc.sum()
}

/// Leitor do arquivo de fichas; pode ser usado por várias threads ao mesmo tempo.
pub struct Fichas {
    mapa: Mmap,
    /// Por tabela, cada campo já no formato `"nome":`.
    rotulos: [Vec<Vec<u8>>; TABELAS.len()],
    dicionario: DecoderDictionary<'static>,
    inicio_indice: usize,
    blocos: usize,
    empresas: u64,
}

impl Fichas {
    /// Abre o arquivo e confere assinatura, limites, dicionário e índice.
    ///
    /// ### Erros
    /// Retorna `ConvertErr` se o arquivo não existir, estiver truncado ou corrompido.
    pub fn open(caminho: &Path) -> Result<Self, ConvertErr> {
        let arquivo = File::open(caminho)?;
        // SAFETY: O arquivo é publicado pronto e só é trocado por outro, nunca alterado.
        let mapa = unsafe { Mmap::map(&arquivo)? };
        let fichas =
            Self::parse(mapa).ok_or(ConvertErr::InvalidFicha("arquivo de fichas inválido"))?;
        // Cada consulta usa poucos KB: sem isto o sistema leria centenas de KB à frente.
        #[cfg(unix)]
        fichas.mapa.advise(memmap2::Advice::Random)?;
        Ok(fichas)
    }

    fn parse(mapa: Mmap) -> Option<Self> {
        let fim_indice = mapa.len().checked_sub(TAMANHO_RODAPE)?;
        let rodape = &mapa[fim_indice..];
        if !mapa.starts_with(ASSINATURA) || !rodape.ends_with(ASSINATURA) {
            return None;
        }
        let inicio_indice = usize::try_from(read_u64(rodape, 0)?).ok()?;
        let blocos = usize::try_from(read_u64(rodape, 8)?).ok()?;
        let empresas = read_u64(rodape, 16)?;
        let tamanho_indice = blocos.checked_mul(TAMANHO_ENTRADA)?;
        if inicio_indice.checked_add(tamanho_indice) != Some(fim_indice) {
            return None;
        }
        let indice = &mapa[inicio_indice..fim_indice];
        let inicio_blocos = match blocos {
            0 => inicio_indice,
            _ => usize::try_from(read_u64(indice, TAMANHO_CHAVE)?).ok()?,
        };
        let cabecalho = mapa.get(..inicio_blocos.min(inicio_indice))?;
        let mut soma = Crc::new();
        soma.update(cabecalho);
        soma.update(indice);
        if soma.sum() != read_u32(rodape, 24)? {
            return None;
        }
        let cabecalho = cabecalho.get(ASSINATURA.len()..)?;
        let fim_campos = 4 + read_u32(cabecalho, 0)? as usize;
        let rotulos = parse_labels(cabecalho.get(4..fim_campos)?)?;
        let dicionario = DecoderDictionary::copy(cabecalho.get(fim_campos..)?);
        Some(Self {
            mapa,
            rotulos,
            dicionario,
            inicio_indice,
            blocos,
            empresas,
        })
    }

    /// Total de empresas no arquivo.
    pub fn len(&self) -> u64 {
        self.empresas
    }

    /// Indica se não há nenhuma empresa.
    pub fn is_empty(&self) -> bool {
        self.empresas == 0
    }

    /// Busca a ficha de uma empresa, em JSON, pelo CNPJ básico.
    ///
    /// ### Erros
    /// Retorna `ConvertErr` se o bloco lido estiver corrompido.
    pub fn get(&self, cnpj_basico: &[u8]) -> Result<Option<Vec<u8>>, ConvertErr> {
        let Ok(chave) = Chave::try_from(cnpj_basico) else {
            return Ok(None);
        };
        let Some(indice) = self.find_block(chave) else {
            return Ok(None);
        };
        self.read_block(indice)
            .and_then(|dados| {
                let linhas = find_record(&dados, chave)?;
                Some(linhas.map(|linhas| self.to_json(chave, linhas)))
            })
            .ok_or(ConvertErr::InvalidFicha("bloco de fichas corrompido"))
    }

    /// Nomes dos campos de cada tabela, na ordem dos bytes que os representam.
    pub(crate) fn field_names(&self) -> Campos {
        self.rotulos.each_ref().map(|rotulos| {
            let nome = |r: &Vec<u8>| String::from_utf8_lossy(&r[1..r.len() - 2]).into_owned();
            rotulos.iter().map(nome).collect()
        })
    }

    /// Divide o arquivo em faixas de CNPJ, a primeira e a última sem limite externo.
    pub(crate) fn key_ranges(
        &self,
        blocos_por_faixa: usize,
    ) -> Vec<(Option<Chave>, Option<Chave>)> {
        let cortes: Vec<Option<Chave>> = (blocos_por_faixa..self.blocos)
            .step_by(blocos_por_faixa)
            .filter_map(|i| self.entry(i)[..TAMANHO_CHAVE].try_into().ok())
            .map(Some)
            .collect();
        let inicios = std::iter::once(None).chain(cortes.iter().copied());
        inicios.zip(cortes.iter().copied().chain([None])).collect()
    }

    /// Descomprime os blocos que podem ter empresas de `de` (inclusive) até `ate` (exclusive).
    ///
    /// ### Erros
    /// Retorna `ConvertErr` se algum bloco estiver corrompido.
    pub(crate) fn read_range(
        &self,
        de: Option<Chave>,
        ate: Option<Chave>,
    ) -> Result<Faixa, ConvertErr> {
        let inicio = de.and_then(|chave| self.find_block(chave)).unwrap_or(0);
        let fim = ate.map_or(self.blocos, |chave| {
            self.find_block(chave).map_or(0, |ultimo| ultimo + 1)
        });
        // A leitura em ordem compensa adiantar o disco, ao contrário das consultas avulsas.
        #[cfg(unix)]
        if let (Some(primeiro), Some(ultimo)) = (self.block_offset(inicio), self.block_offset(fim))
            && primeiro < ultimo
            && ultimo <= self.mapa.len()
        {
            let _ = self
                .mapa
                .advise_range(memmap2::Advice::WillNeed, primeiro, ultimo - primeiro);
        }
        (inicio..fim)
            .map(|i| self.read_block(i).filter(|dados| is_well_formed(dados)))
            .collect::<Option<Vec<_>>>()
            .map(Faixa)
            .ok_or(ConvertErr::InvalidFicha("bloco de fichas corrompido"))
    }

    /// Posição do último bloco cuja primeira chave não passa da procurada.
    fn find_block(&self, chave: Chave) -> Option<usize> {
        let (mut inicio, mut fim) = (0, self.blocos);
        while inicio < fim {
            let meio = (inicio + fim) / 2;
            if self.entry(meio)[..TAMANHO_CHAVE] <= chave[..] {
                inicio = meio + 1;
            } else {
                fim = meio;
            }
        }
        inicio.checked_sub(1)
    }

    fn entry(&self, indice: usize) -> &[u8] {
        let inicio = self.inicio_indice + indice * TAMANHO_ENTRADA;
        &self.mapa[inicio..inicio + TAMANHO_ENTRADA]
    }

    fn block_offset(&self, indice: usize) -> Option<usize> {
        if indice == self.blocos {
            return Some(self.inicio_indice);
        }
        usize::try_from(read_u64(self.entry(indice), TAMANHO_CHAVE)?).ok()
    }

    fn read_block(&self, indice: usize) -> Option<Vec<u8>> {
        let limites = self.block_offset(indice)?..self.block_offset(indice + 1)?;
        let comprimido = self.mapa.get(limites)?;
        if crc32(comprimido) != read_u32(self.entry(indice), TAMANHO_CHAVE + 8)? {
            return None;
        }
        // Uma ficha enorme ocupa um bloco maior que o normal; o tamanho real está nele próprio.
        let tamanho = get_frame_content_size(comprimido).ok()??;
        let tamanho = usize::try_from(tamanho)
            .ok()
            .filter(|&t| t <= MAIOR_BLOCO)?;
        Decompressor::with_prepared_dictionary(&self.dicionario)
            .and_then(|mut leitor| leitor.decompress(comprimido, tamanho))
            .ok()
    }

    pub(crate) fn to_json(&self, chave: Chave, dados: &[u8]) -> Vec<u8> {
        let [empresas, estabelecimentos, socios, simples] = split_rows(dados);
        let mut json = Vec::with_capacity(dados.len() * 3);
        json.extend_from_slice(b"{\"cnpj_basico\":\"");
        json.extend_from_slice(&chave);
        json.push(b'"');
        for linha in empresas {
            self.write_fields(&mut json, 0, linha);
        }
        for (tabela, linhas) in [(1, estabelecimentos), (2, socios)] {
            json.extend_from_slice(format!(",\"{}\":[", TABELAS[tabela]).as_bytes());
            for (posicao, linha) in linhas.into_iter().enumerate() {
                json.extend_from_slice(if posicao == 0 { b"{" } else { b",{" });
                self.write_fields(&mut json, tabela, linha);
                json.push(b'}');
            }
            json.push(b']');
        }
        for linha in simples.into_iter().take(1) {
            json.extend_from_slice(b",\"simples\":{");
            self.write_fields(&mut json, 3, linha);
            json.push(b'}');
        }
        json.push(b'}');
        json
    }

    /// Uma linha de uma tabela como objeto JSON.
    pub(crate) fn row_to_json(&self, tabela: usize, linha: &[u8]) -> Vec<u8> {
        let mut json = vec![b'{'];
        self.write_fields(&mut json, tabela, linha);
        json.push(b'}');
        json
    }

    fn write_fields(&self, json: &mut Vec<u8>, tabela: usize, linha: &[u8]) {
        for &byte in linha {
            if !(1..=MAXIMO_CAMPOS as u8).contains(&byte) {
                json.push(byte);
                continue;
            }
            if json.last() != Some(&b'{') {
                json.push(b',');
            }
            if let Some(rotulo) = self.rotulos[tabela].get(usize::from(byte) - 1) {
                json.extend_from_slice(rotulo);
            }
        }
    }
}

fn parse_labels(campos: &[u8]) -> Option<[Vec<Vec<u8>>; TABELAS.len()]> {
    let tabelas: Vec<Vec<Vec<u8>>> = std::str::from_utf8(campos)
        .ok()?
        .split('\n')
        .map(|nomes| nomes.split(',').map(|n| format!("\"{n}\":").into_bytes()))
        .map(Iterator::collect)
        .collect();
    tabelas.try_into().ok()
}

/// Separa as linhas por tabela, já sem a marca do começo.
pub(crate) fn split_rows(dados: &[u8]) -> [Vec<&[u8]>; TABELAS.len()] {
    let mut linhas: [Vec<&[u8]>; TABELAS.len()] = Default::default();
    let marca = |byte: &u8| (MARCA_LINHA..=ULTIMA_MARCA).contains(byte);
    let mut resto = dados;
    while let Some((primeiro, depois)) = resto.split_first() {
        let fim = depois.iter().position(marca).unwrap_or(depois.len());
        if marca(primeiro) {
            linhas[usize::from(primeiro - MARCA_LINHA)].push(&depois[..fim]);
        }
        resto = &depois[fim..];
    }
    linhas
}

/// Separa uma linha em pares de byte do campo e valor.
pub(crate) fn split_fields(linha: &[u8]) -> impl Iterator<Item = (u8, &[u8])> {
    let campo = |byte: &u8| (1..=MAXIMO_CAMPOS as u8).contains(byte);
    let mut resto = linha;
    std::iter::from_fn(move || {
        let (&byte, depois) = resto.split_first()?;
        let fim = depois.iter().position(campo).unwrap_or(depois.len());
        resto = &depois[fim..];
        Some((byte, &depois[..fim]))
    })
}

/// Blocos vizinhos já descomprimidos.
pub(crate) struct Faixa(Vec<Vec<u8>>);

impl Faixa {
    /// Empresas da faixa, em ordem de CNPJ.
    pub(crate) fn records(
        &self,
        de: Option<Chave>,
        ate: Option<Chave>,
    ) -> impl Iterator<Item = (Chave, &[u8])> {
        self.0
            .iter()
            .flat_map(|dados| split_records(dados))
            .skip_while(move |(chave, _)| de.is_some_and(|de| *chave < de))
            .take_while(move |(chave, _)| ate.is_none_or(|ate| *chave < ate))
    }
}

fn split_records(mut dados: &[u8]) -> impl Iterator<Item = (Chave, &[u8])> {
    const CABECALHO: usize = TAMANHO_CHAVE + 4;
    std::iter::from_fn(move || {
        let chave = dados.get(..TAMANHO_CHAVE)?.try_into().ok()?;
        let fim = CABECALHO + read_u32(dados, TAMANHO_CHAVE)? as usize;
        let ficha = dados.get(CABECALHO..fim)?;
        dados = &dados[fim..];
        Some((chave, ficha))
    })
}

fn is_well_formed(dados: &[u8]) -> bool {
    let lido: usize = split_records(dados)
        .map(|(_, ficha)| TAMANHO_CHAVE + 4 + ficha.len())
        .sum();
    lido == dados.len()
}

/// Procura a empresa no bloco. `None` indica bloco malformado; `Some(None)`, empresa ausente.
fn find_record(mut dados: &[u8], procurada: Chave) -> Option<Option<&[u8]>> {
    const CABECALHO: usize = TAMANHO_CHAVE + 4;
    while !dados.is_empty() {
        let fim = CABECALHO + read_u32(dados, TAMANHO_CHAVE)? as usize;
        let ficha = dados.get(CABECALHO..fim)?;
        if dados[..TAMANHO_CHAVE] == procurada {
            return Some(Some(ficha));
        }
        dados = &dados[fim..];
    }
    Some(None)
}

fn read_u64(dados: &[u8], posicao: usize) -> Option<u64> {
    let bytes = dados.get(posicao..posicao + 8)?;
    Some(u64::from_le_bytes(bytes.try_into().ok()?))
}

fn read_u32(dados: &[u8], posicao: usize) -> Option<u32> {
    let bytes = dados.get(posicao..posicao + 4)?;
    Some(u32::from_le_bytes(bytes.try_into().ok()?))
}
