//! Conversão direta de ZIP para Parquet, sem gravar o CSV intermediário em disco.

use crate::converter::{ConvertErr, ParquetOutput, TableKind};
use flate2::{Crc, bufread::DeflateDecoder};
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::thread;

const TAMANHO_BLOCO: usize = 8 * 1024 * 1024;
/// Sem este teto, um arquivo sem quebras de linha seria acumulado inteiro na memória.
const TAMANHO_MAXIMO_LINHA: usize = 16 * 1024 * 1024;
const TAMANHO_CABECALHO_LOCAL: usize = 30;
const ASSINATURA_CABECALHO_LOCAL: &[u8; 4] = b"PK\x03\x04";

/// Localização e valores declarados do único membro do ZIP, já validados por quem chama.
#[derive(Debug, Clone, Copy)]
pub struct ZipMember {
    /// Posição do cabeçalho local no arquivo.
    pub header_offset: u64,
    /// Bytes comprimidos.
    pub compressed_size: u64,
    /// Bytes depois da descompressão.
    pub uncompressed_size: u64,
    /// CRC-32 do conteúdo descomprimido.
    pub crc32: u32,
    /// Verdadeiro para DEFLATE; falso quando o conteúdo está apenas guardado.
    pub deflated: bool,
}

/// Descomprime e converte em blocos: a memória não cresce com o tamanho do arquivo.
///
/// ### Erros
/// Retorna `ConvertErr` em falha de leitura, conversão ou quando o conteúdo diverge do
/// declarado. Nesses casos o Parquet parcial é apagado.
pub fn zip_to_parquet(
    src: &Path,
    dst: &Path,
    kind: TableKind,
    member: ZipMember,
) -> Result<usize, ConvertErr> {
    zip_to_parquet_in_blocks(src, dst, kind, member, TAMANHO_BLOCO)
}

fn zip_to_parquet_in_blocks(
    src: &Path,
    dst: &Path,
    kind: TableKind,
    member: ZipMember,
    tamanho_bloco: usize,
) -> Result<usize, ConvertErr> {
    let entrada = open_member(src, member)?;
    let threads = rayon::current_num_threads().max(1);
    let resultado = thread::scope(|escopo| {
        let (envio, recepcao) = sync_channel::<Vec<u8>>(threads);
        let leitura =
            escopo.spawn(move || send_line_blocks(entrada, member, tamanho_bloco, &envio));
        let convertido = convert_blocks(recepcao, dst, kind, threads);
        let lido = leitura
            .join()
            .unwrap_or(Err(ConvertErr::CorruptedZip("falha ao descomprimir")));
        // O erro da conversão vem primeiro: ele encerra o canal e derruba a leitura.
        convertido.and_then(|linhas| lido.map(|()| linhas))
    });
    if resultado.is_err() {
        let _ = std::fs::remove_file(dst);
    }
    resultado
}

fn open_member(src: &Path, member: ZipMember) -> Result<Box<dyn Read + Send>, ConvertErr> {
    let mut arquivo = File::open(src)?;
    arquivo.seek(SeekFrom::Start(member.header_offset))?;
    let mut cabecalho = [0u8; TAMANHO_CABECALHO_LOCAL];
    arquivo.read_exact(&mut cabecalho)?;
    if !cabecalho.starts_with(ASSINATURA_CABECALHO_LOCAL) {
        return Err(ConvertErr::CorruptedZip("cabeçalho local inválido"));
    }
    let nome = u16::from_le_bytes([cabecalho[26], cabecalho[27]]);
    let extra = u16::from_le_bytes([cabecalho[28], cabecalho[29]]);
    arquivo.seek(SeekFrom::Current(i64::from(nome) + i64::from(extra)))?;
    let conteudo = BufReader::with_capacity(1 << 20, arquivo).take(member.compressed_size);
    if member.deflated {
        Ok(Box::new(DeflateDecoder::new(conteudo)))
    } else {
        Ok(Box::new(conteudo))
    }
}

/// Lê blocos terminados em quebra de linha e confere tamanho e CRC no fim.
fn send_line_blocks(
    entrada: impl Read,
    member: ZipMember,
    tamanho_bloco: usize,
    envio: &SyncSender<Vec<u8>>,
) -> Result<(), ConvertErr> {
    // Um byte a mais que o declarado basta para detectar excesso sem descomprimir o resto.
    let mut entrada = entrada.take(member.uncompressed_size.saturating_add(1));
    let mut crc = Crc::new();
    let mut resto: Vec<u8> = Vec::new();
    loop {
        let mut bloco = Vec::with_capacity(resto.len() + tamanho_bloco);
        bloco.append(&mut resto);
        let inicio = bloco.len();
        let lidos = (&mut entrada)
            .take(tamanho_bloco as u64)
            .read_to_end(&mut bloco)?;
        crc.update(&bloco[inicio..]);
        if lidos == 0 {
            if !bloco.is_empty() {
                let _ = envio.send(bloco);
            }
            break;
        }
        let Some(fim) = bloco.iter().rposition(|&b| b == b'\n') else {
            if bloco.len() > TAMANHO_MAXIMO_LINHA {
                return Err(ConvertErr::CorruptedZip("linha longa demais"));
            }
            resto = bloco;
            continue;
        };
        resto = bloco.split_off(fim + 1);
        if envio.send(bloco).is_err() {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }
    }
    if entrada.limit() != 1 {
        return Err(ConvertErr::CorruptedZip("tamanho diferente do declarado"));
    }
    if crc.sum() != member.crc32 {
        return Err(ConvertErr::CorruptedZip("soma de verificação não confere"));
    }
    Ok(())
}

fn convert_blocks(
    recepcao: Receiver<Vec<u8>>,
    dst: &Path,
    kind: TableKind,
    threads: usize,
) -> Result<usize, ConvertErr> {
    let mut saida = ParquetOutput::new(dst, kind);
    while let Ok(primeiro) = recepcao.recv() {
        let mut blocos = vec![primeiro];
        blocos.extend(recepcao.try_iter().take(threads - 1));
        saida.write_slices(&blocos)?;
    }
    saida.close()
}

#[cfg(test)]
mod tests {
    use super::*;
    use flate2::{Compression, write::DeflateEncoder};
    use std::io::Write;
    use std::path::PathBuf;

    const LINHAS: usize = 500;

    fn write_zip(nome: &str) -> (PathBuf, PathBuf, ZipMember) {
        let csv: Vec<u8> = (0..LINHAS)
            .map(|i| format!("\"{i:08}\";\"EMPRESA {i}\";\"2062\";\"49\";\"1,00\";\"03\";\"\""))
            .collect::<Vec<_>>()
            .join("\n")
            .into_bytes();
        let mut codificador = DeflateEncoder::new(Vec::new(), Compression::fast());
        codificador.write_all(&csv).expect("comprimir");
        let comprimido = codificador.finish().expect("comprimir");
        let mut crc = Crc::new();
        crc.update(&csv);

        let mut zip = b"lixo antes do cabecalho".to_vec();
        let header_offset = zip.len() as u64;
        zip.extend_from_slice(ASSINATURA_CABECALHO_LOCAL);
        zip.extend_from_slice(&[0u8; 22]);
        zip.extend_from_slice(&3u16.to_le_bytes());
        zip.extend_from_slice(&2u16.to_le_bytes());
        zip.extend_from_slice(b"csvxx");
        zip.extend_from_slice(&comprimido);

        let pasta = std::env::temp_dir();
        let src = pasta.join(format!("cnpydge_{}_{nome}.zip", std::process::id()));
        let dst = src.with_extension("parquet");
        std::fs::write(&src, zip).expect("gravar zip");
        let member = ZipMember {
            header_offset,
            compressed_size: comprimido.len() as u64,
            uncompressed_size: csv.len() as u64,
            crc32: crc.sum(),
            deflated: true,
        };
        (src, dst, member)
    }

    fn convert(nome: &str, ajuste: impl Fn(&mut ZipMember)) -> (Result<usize, ConvertErr>, bool) {
        let (src, dst, mut member) = write_zip(nome);
        ajuste(&mut member);
        let resultado = zip_to_parquet_in_blocks(&src, &dst, TableKind::Empresas, member, 100);
        let existe = dst.exists();
        let _ = std::fs::remove_file(src);
        let _ = std::fs::remove_file(dst);
        (resultado, existe)
    }

    #[test]
    fn test_converts_every_line_across_blocks() {
        let (resultado, existe) = convert("integro", |_| {});
        assert_eq!(resultado.expect("converter"), LINHAS);
        assert!(existe);
    }

    #[test]
    fn test_rejects_content_that_differs_from_declared() {
        type Ajuste = fn(&mut ZipMember);
        let casos: [(&str, Ajuste); 5] = [
            ("crc", |m| m.crc32 ^= 1),
            ("menor", |m| m.uncompressed_size -= 1),
            ("maior", |m| m.uncompressed_size += 1),
            ("truncado", |m| m.compressed_size /= 2),
            ("cabecalho", |m| m.header_offset += 1),
        ];
        for (nome, ajuste) in casos {
            let (resultado, existe) = convert(nome, ajuste);
            assert!(resultado.is_err(), "{nome}");
            assert!(!existe, "{nome}");
        }
    }
}
