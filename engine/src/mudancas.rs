//! Comparação entre os arquivos de fichas de dois meses.
//!
//! Os dois já estão em ordem de CNPJ, então basta lê-los lado a lado, uma faixa de CNPJ por
//! thread. Empresas iguais são descartadas comparando bytes, sem interpretar campos.

use crate::converter::ConvertErr;
use crate::ficha::{Chave, Fichas, TABELAS, split_fields, split_rows};
use arrow::array::{ArrayRef, RecordBatch, StringBuilder};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use rayon::prelude::*;
use std::cmp::Ordering;
use std::fs::File;
use std::path::Path;
use std::sync::Arc;

/// Blocos do mês novo por faixa: cerca de 4 MB descomprimidos de cada lado.
const BLOCOS_POR_FAIXA: usize = 256;
const EMPRESAS: usize = 0;
/// Colunas que identificam uma linha dentro da empresa. A Receita não numera os sócios.
const IDENTIDADE: [&[&str]; TABELAS.len()] =
    [&[], &["cnpj_ordem"], &["nome_socio", "cpf_cnpj_socio"], &[]];
const COLUNAS: [&str; 7] = [
    "cnpj_basico",
    "tabela",
    "chave",
    "tipo",
    "campo",
    "antes",
    "depois",
];

/// O que aconteceu com uma linha entre os dois meses.
#[derive(Clone, Copy)]
pub enum Tipo {
    /// Só existe no mês novo.
    Incluido,
    /// Existe nos dois, com algum campo diferente.
    Alterado,
    /// Só existe no mês antigo.
    Removido,
}

impl Tipo {
    /// Todos os tipos, na ordem das contagens.
    pub const TODOS: [Tipo; 3] = [Tipo::Incluido, Tipo::Alterado, Tipo::Removido];

    /// Nome gravado na coluna `tipo`.
    pub fn name(self) -> &'static str {
        match self {
            Self::Incluido => "incluido",
            Self::Alterado => "alterado",
            Self::Removido => "removido",
        }
    }
}

/// Linhas incluídas, alteradas e removidas de cada tabela, na ordem de `TABELAS`.
pub type Contagens = [[u64; Tipo::TODOS.len()]; TABELAS.len()];

/// Compara dois arquivos de fichas e grava as diferenças em Parquet, em ordem de CNPJ.
///
/// Cada campo alterado vira uma linha, com o valor anterior e o novo em JSON. Linhas incluídas
/// ou removidas levam o registro inteiro. Campos que só um dos arquivos tem são ignorados: são
/// mudança do motor, não da Receita.
///
/// ### Erros
/// Retorna `ConvertErr` se um dos arquivos estiver corrompido ou a escrita falhar.
pub fn compare_fichas(antigo: &Path, novo: &Path, dst: &Path) -> Result<Contagens, ConvertErr> {
    let par = Par::new(Fichas::open(antigo)?, Fichas::open(novo)?)?;
    let opcoes = WriterProperties::builder()
        .set_compression(Compression::SNAPPY)
        .build();
    let vazio = Saida::default().finish()?;
    let mut gravador = ArrowWriter::try_new(File::create(dst)?, vazio.schema(), Some(opcoes))?;
    let mut total = Contagens::default();
    let faixas = par.novo.key_ranges(BLOCOS_POR_FAIXA);
    for janela in faixas.chunks(rayon::current_num_threads() * 2) {
        let prontas = janela
            .par_iter()
            .map(|&(de, ate)| par.compare_range(de, ate))
            .collect::<Result<Vec<_>, ConvertErr>>()?;
        for (lote, contagens) in prontas {
            gravador.write(&lote)?;
            for (soma, parcela) in total.iter_mut().flatten().zip(contagens.iter().flatten()) {
                *soma += parcela;
            }
        }
    }
    gravador.into_inner()?.sync_all()?;
    Ok(total)
}

/// Campo comum aos dois arquivos: nome e byte que o representa em cada um.
struct Campo {
    nome: String,
    antigo: u8,
    novo: u8,
}

struct Par {
    antigo: Fichas,
    novo: Fichas,
    campos: [Vec<Campo>; TABELAS.len()],
    /// Com os mesmos campos, fichas iguais têm os mesmos bytes.
    mesmo_formato: bool,
}

impl Par {
    fn new(antigo: Fichas, novo: Fichas) -> Result<Self, ConvertErr> {
        let nomes = [antigo.field_names(), novo.field_names()];
        let campos = std::array::from_fn(|tabela| {
            (1u8..)
                .zip(&nomes[1][tabela])
                .filter_map(|(byte, nome)| {
                    let posicao = nomes[0][tabela].iter().position(|n| n == nome)?;
                    Some(Campo {
                        nome: nome.clone(),
                        antigo: posicao as u8 + 1,
                        novo: byte,
                    })
                })
                .collect::<Vec<_>>()
        });
        let identificavel = |tabela: usize| {
            IDENTIDADE[tabela]
                .iter()
                .all(|id| campos[tabela].iter().any(|c: &Campo| c.nome == *id))
        };
        if !(0..TABELAS.len()).all(identificavel) {
            return Err(ConvertErr::InvalidFicha("faltam colunas para comparar"));
        }
        Ok(Self {
            mesmo_formato: nomes[0] == nomes[1],
            antigo,
            novo,
            campos,
        })
    }

    fn compare_range(
        &self,
        de: Option<Chave>,
        ate: Option<Chave>,
    ) -> Result<(RecordBatch, Contagens), ConvertErr> {
        let (blocos_antigos, blocos_novos) = (
            self.antigo.read_range(de, ate)?,
            self.novo.read_range(de, ate)?,
        );
        let mut antigas = blocos_antigos.records(de, ate).peekable();
        let mut novas = blocos_novos.records(de, ate).peekable();
        let mut saida = Saida::default();
        loop {
            let ordem = match (antigas.peek(), novas.peek()) {
                (None, None) => break,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some((antiga, _)), Some((nova, _))) => antiga.cmp(nova),
            };
            let antiga = antigas.next_if(|_| ordem.is_le());
            let nova = novas.next_if(|_| ordem.is_ge());
            match (antiga, nova) {
                (Some((chave, antes)), Some((_, depois))) => {
                    if !self.mesmo_formato || antes != depois {
                        self.compare_company(&mut saida, chave, antes, depois);
                    }
                }
                (Some((chave, antes)), None) => {
                    let ficha = self.antigo.to_json(chave, antes);
                    saida.push_row(chave, EMPRESAS, b"", Tipo::Removido, &ficha);
                }
                (None, Some((chave, depois))) => {
                    let ficha = self.novo.to_json(chave, depois);
                    saida.push_row(chave, EMPRESAS, b"", Tipo::Incluido, &ficha);
                }
                (None, None) => {}
            }
        }
        let contagens = saida.contagens;
        Ok((saida.finish()?, contagens))
    }

    fn compare_company(&self, saida: &mut Saida, chave: Chave, antes: &[u8], depois: &[u8]) {
        let (antigas, novas) = (split_rows(antes), split_rows(depois));
        for tabela in 0..TABELAS.len() {
            if self.mesmo_formato && antigas[tabela] == novas[tabela] {
                continue;
            }
            let mut antigas = self.identify(tabela, &antigas[tabela], |campo| campo.antigo);
            let mut novas = self.identify(tabela, &novas[tabela], |campo| campo.novo);
            // Linhas iguais saem antes, para que repetidas não sejam casadas com a errada.
            cancel_equal(&mut antigas, &mut novas);
            self.compare_rows(saida, chave, tabela, &antigas, &novas);
        }
    }

    /// Alinha os campos comuns de cada linha e a identifica dentro da empresa.
    fn identify<'a>(
        &self,
        tabela: usize,
        linhas: &[&'a [u8]],
        byte: impl Fn(&Campo) -> u8,
    ) -> Vec<Linha<'a>> {
        let campos = &self.campos[tabela];
        let mut linhas: Vec<Linha> = linhas
            .iter()
            .map(|&original| {
                let presentes: Vec<_> = split_fields(original).collect();
                let valores: Vec<Option<&[u8]>> = campos
                    .iter()
                    .map(|campo| {
                        let achado = presentes.iter().find(|(b, _)| *b == byte(campo));
                        achado.map(|(_, valor)| *valor)
                    })
                    .collect();
                let partes: Vec<&[u8]> = IDENTIDADE[tabela]
                    .iter()
                    .filter_map(|id| campos.iter().position(|campo| campo.nome == *id))
                    .map(|posicao| unquote(valores[posicao].unwrap_or_default()))
                    .collect();
                Linha {
                    identidade: partes.join(&b'|'),
                    valores,
                    original,
                }
            })
            .collect();
        linhas.sort_unstable();
        linhas
    }

    fn compare_rows(
        &self,
        saida: &mut Saida,
        chave: Chave,
        tabela: usize,
        antigas: &[Linha],
        novas: &[Linha],
    ) {
        let (mut i, mut j) = (0, 0);
        loop {
            let ordem = match (antigas.get(i), novas.get(j)) {
                (None, None) => return,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(antiga), Some(nova)) => antiga.identidade.cmp(&nova.identidade),
            };
            match ordem {
                Ordering::Less => {
                    let linha = &antigas[i];
                    let json = self.antigo.row_to_json(tabela, linha.original);
                    saida.push_row(chave, tabela, &linha.identidade, Tipo::Removido, &json);
                }
                Ordering::Greater => {
                    let linha = &novas[j];
                    let json = self.novo.row_to_json(tabela, linha.original);
                    saida.push_row(chave, tabela, &linha.identidade, Tipo::Incluido, &json);
                }
                Ordering::Equal => {
                    saida.contagens[tabela][Tipo::Alterado as usize] += 1;
                    let pares = antigas[i].valores.iter().zip(&novas[j].valores);
                    for (campo, (antes, depois)) in self.campos[tabela].iter().zip(pares) {
                        if antes != depois {
                            let identidade = &antigas[i].identidade;
                            saida.push_field(
                                chave,
                                tabela,
                                identidade,
                                &campo.nome,
                                [*antes, *depois],
                            );
                        }
                    }
                }
            }
            i += usize::from(ordem.is_le());
            j += usize::from(ordem.is_ge());
        }
    }
}

/// Linha de uma tabela, com os valores na ordem dos campos comuns.
struct Linha<'a> {
    identidade: Vec<u8>,
    valores: Vec<Option<&'a [u8]>>,
    original: &'a [u8],
}

impl Linha<'_> {
    fn comparable(&self) -> (&[u8], &[Option<&[u8]>]) {
        (&self.identidade, &self.valores)
    }
}

impl PartialEq for Linha<'_> {
    fn eq(&self, outra: &Self) -> bool {
        self.comparable() == outra.comparable()
    }
}

impl Eq for Linha<'_> {}

impl PartialOrd for Linha<'_> {
    fn partial_cmp(&self, outra: &Self) -> Option<Ordering> {
        Some(self.cmp(outra))
    }
}

impl Ord for Linha<'_> {
    fn cmp(&self, outra: &Self) -> Ordering {
        self.comparable().cmp(&outra.comparable())
    }
}

/// Remove das duas listas ordenadas as linhas que existem em ambas, uma a uma.
fn cancel_equal(antigas: &mut Vec<Linha>, novas: &mut Vec<Linha>) {
    let mut manter = (vec![true; antigas.len()], vec![true; novas.len()]);
    let (mut i, mut j) = (0, 0);
    while let (Some(antiga), Some(nova)) = (antigas.get(i), novas.get(j)) {
        let ordem = antiga.cmp(nova);
        if ordem.is_eq() {
            (manter.0[i], manter.1[j]) = (false, false);
        }
        i += usize::from(ordem.is_le());
        j += usize::from(ordem.is_ge());
    }
    let (mut mantidas_antigas, mut mantidas_novas) = (manter.0.into_iter(), manter.1.into_iter());
    antigas.retain(|_| mantidas_antigas.next().unwrap_or(true));
    novas.retain(|_| mantidas_novas.next().unwrap_or(true));
}

fn unquote(valor: &[u8]) -> &[u8] {
    valor
        .strip_prefix(b"\"")
        .and_then(|v| v.strip_suffix(b"\""))
        .unwrap_or(valor)
}

/// Mudanças de uma faixa, ainda em memória.
#[derive(Default)]
struct Saida {
    colunas: [StringBuilder; COLUNAS.len()],
    contagens: Contagens,
}

impl Saida {
    fn push_row(
        &mut self,
        chave: Chave,
        tabela: usize,
        identidade: &[u8],
        tipo: Tipo,
        json: &[u8],
    ) {
        self.contagens[tabela][tipo as usize] += 1;
        let (antes, depois) = match tipo {
            Tipo::Removido => (Some(json), None),
            _ => (None, Some(json)),
        };
        self.push(chave, tabela, identidade, tipo, None, [antes, depois]);
    }

    fn push_field(
        &mut self,
        chave: Chave,
        tabela: usize,
        identidade: &[u8],
        campo: &str,
        valores: [Option<&[u8]>; 2],
    ) {
        self.push(
            chave,
            tabela,
            identidade,
            Tipo::Alterado,
            Some(campo),
            valores,
        );
    }

    fn push(
        &mut self,
        chave: Chave,
        tabela: usize,
        identidade: &[u8],
        tipo: Tipo,
        campo: Option<&str>,
        [antes, depois]: [Option<&[u8]>; 2],
    ) {
        let valores = [
            Some(&chave[..]),
            Some(TABELAS[tabela].as_bytes()),
            Some(identidade),
            Some(tipo.name().as_bytes()),
            campo.map(str::as_bytes),
            antes,
            depois,
        ];
        for (coluna, valor) in self.colunas.iter_mut().zip(valores) {
            coluna.append_option(valor.map(String::from_utf8_lossy));
        }
    }

    fn finish(mut self) -> Result<RecordBatch, ConvertErr> {
        let colunas = COLUNAS.into_iter().zip(&mut self.colunas);
        Ok(RecordBatch::try_from_iter_with_nullable(colunas.map(
            |(nome, valores)| {
                let anulavel = matches!(nome, "campo" | "antes" | "depois");
                (nome, Arc::new(valores.finish()) as ArrayRef, anulavel)
            },
        ))?)
    }
}
