//! Utilitários de parsing de campos e remoção de delimitadores com zero-copy.

use std::borrow::Cow;
use std::str;

/// Erros estritos de validação e parsing de campos.
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum ErroCampo {
    /// CNPJ com extensão divergente de 8 dígitos ou caracteres não alfanuméricos.
    CnpjInvalido,
    /// Dígitos não numéricos ou valor superior à capacidade do tipo inteiro.
    NumeroInvalido,
    /// Sequência de bytes que não representa uma string UTF-8 válida.
    TextoInvalido,
    /// Linha com quantidade de colunas separadas por ponto e vírgula insuficiente.
    CamposInsuficientes,
}

/// Remove aspas delimitadoras externas de um campo, se presentes.
///
/// ### Parâmetros
/// - `campo`: Fatia de bytes referente ao valor bruto extraído da coluna.
///
/// ### Retorno
/// Subfatia sem as aspas nas extremidades ou a própria fatia original.
#[inline]
pub fn clean_quotes(campo: &[u8]) -> &[u8] {
    if campo.len() >= 2 && campo.first() == Some(&b'"') && campo.last() == Some(&b'"') {
        &campo[1..campo.len() - 1]
    } else {
        campo
    }
}

/// Divide uma linha CSV delimitada por ponto e vírgula com suporte a aspas duplas em N fatias de bytes.
///
/// ### Parâmetros
/// - `line`: Fatia bruta de bytes referente a uma linha do arquivo CSV.
///
/// ### Retorno
/// Array na pilha contendo exatamente `N` referências zero-copy aos campos identificados.
///
/// ### Erros
/// Retorna `ErroCampo::CamposInsuficientes` caso a linha contenha quantidade divergente de `N` colunas.
#[inline]
pub fn split_csv_line<'a, const N: usize>(line: &'a [u8]) -> Result<[&'a [u8]; N], ErroCampo> {
    let mut campos: [&'a [u8]; N] = [&[]; N];
    let mut indice_campo: usize = 0;
    let mut inicio: usize = 0;
    let mut em_aspas: bool = false;

    for (i, &byte) in line.iter().enumerate() {
        if byte == b'"' {
            em_aspas = !em_aspas;
        } else if byte == b';' && !em_aspas {
            if indice_campo < N {
                campos[indice_campo] = &line[inicio..i];
                indice_campo += 1;
            }
            inicio = i + 1;
        }
    }

    if indice_campo < N && inicio <= line.len() {
        let mut fim: usize = line.len();
        while fim > inicio && (line[fim - 1] == b'\n' || line[fim - 1] == b'\r') {
            fim -= 1;
        }
        campos[indice_campo] = &line[inicio..fim];
        indice_campo += 1;
    }

    if indice_campo != N {
        return Err(ErroCampo::CamposInsuficientes);
    }

    Ok(campos)
}

/// Acumula dígitos ASCII em u64 com detecção de overflow (núcleo único compartilhado).
#[inline]
fn parse_ascii_digits(bytes: &[u8]) -> Result<u64, ErroCampo> {
    if bytes.is_empty() {
        return Ok(0);
    }
    let mut val: u64 = 0;
    for &b in bytes {
        if !b.is_ascii_digit() {
            return Err(ErroCampo::NumeroInvalido);
        }
        val = val
            .checked_mul(10)
            .and_then(|v| v.checked_add((b - b'0') as u64))
            .ok_or(ErroCampo::NumeroInvalido)?;
    }
    Ok(val)
}

/// Converte fatia de bytes de dígitos ASCII em u8.
///
/// ### Parâmetros
/// - `bytes`: Fatia de bytes contendo dígitos numéricos ASCII.
///
/// ### Retorno
/// Valor convertido em `u8`.
///
/// ### Erros
/// Retorna `ErroCampo::NumeroInvalido` se houver caracteres não numéricos ou overflow (> 255).
#[inline]
pub fn parse_u8(bytes: &[u8]) -> Result<u8, ErroCampo> {
    u8::try_from(parse_ascii_digits(bytes)?).map_err(|_| ErroCampo::NumeroInvalido)
}

/// Converte fatia de bytes de dígitos ASCII em u16.
///
/// ### Parâmetros
/// - `bytes`: Fatia de bytes contendo dígitos numéricos ASCII.
///
/// ### Retorno
/// Valor convertido em `u16`.
///
/// ### Erros
/// Retorna `ErroCampo::NumeroInvalido` se houver caracteres não numéricos ou overflow (> 65.535).
#[inline]
pub fn parse_u16(bytes: &[u8]) -> Result<u16, ErroCampo> {
    u16::try_from(parse_ascii_digits(bytes)?).map_err(|_| ErroCampo::NumeroInvalido)
}

/// Converte fatia de bytes de dígitos ASCII em u32.
///
/// ### Parâmetros
/// - `bytes`: Fatia de bytes contendo dígitos numéricos ASCII.
///
/// ### Retorno
/// Valor convertido em `u32`.
///
/// ### Erros
/// Retorna `ErroCampo::NumeroInvalido` se houver caracteres não numéricos ou overflow (> 4.294.967.295).
#[inline]
pub fn parse_u32(bytes: &[u8]) -> Result<u32, ErroCampo> {
    u32::try_from(parse_ascii_digits(bytes)?).map_err(|_| ErroCampo::NumeroInvalido)
}

/// Converte fatia de bytes opcional em Option<u16>.
///
/// ### Parâmetros
/// - `bytes`: Fatia de bytes contendo dígitos numéricos ou vazia.
///
/// ### Retorno
/// `Ok(Some(u16))` se contiver número válido, `Ok(None)` se vazia.
///
/// ### Erros
/// Retorna `ErroCampo::NumeroInvalido` se o conteúdo não for numérico ou sofrer overflow.
#[inline]
pub fn parse_opt_u16(bytes: &[u8]) -> Result<Option<u16>, ErroCampo> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        parse_u16(bytes).map(Some)
    }
}

/// Converte fatia de bytes opcional em Option<u32>.
///
/// ### Parâmetros
/// - `bytes`: Fatia de bytes contendo dígitos numéricos ou vazia.
///
/// ### Retorno
/// `Ok(Some(u32))` se contiver número válido, `Ok(None)` se vazia.
///
/// ### Erros
/// Retorna `ErroCampo::NumeroInvalido` se o conteúdo não for numérico ou sofrer overflow.
#[inline]
pub fn parse_opt_u32(bytes: &[u8]) -> Result<Option<u32>, ErroCampo> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        parse_u32(bytes).map(Some)
    }
}

const CP1252_80_9F: [char; 32] = [
    '\u{20AC}', '\u{0081}', '\u{201A}', '\u{0192}', '\u{201E}', '\u{2026}', '\u{2020}', '\u{2021}',
    '\u{02C6}', '\u{2030}', '\u{0160}', '\u{2039}', '\u{0152}', '\u{008D}', '\u{017D}', '\u{008F}',
    '\u{0090}', '\u{2018}', '\u{2019}', '\u{201C}', '\u{201D}', '\u{2022}', '\u{2013}', '\u{2014}',
    '\u{02DC}', '\u{2122}', '\u{0161}', '\u{203A}', '\u{0153}', '\u{009D}', '\u{017E}', '\u{0178}',
];

#[cold]
fn decode_latin1_to_utf8(bytes: &[u8]) -> Result<String, ErroCampo> {
    let mut out = String::with_capacity(bytes.len() + bytes.len() / 8);
    for &b in bytes {
        match b {
            0x00 => return Err(ErroCampo::TextoInvalido),
            0x80..=0x9F => out.push(CP1252_80_9F[(b - 0x80) as usize]),
            _ => out.push(b as char),
        }
    }
    Ok(out)
}

/// Decodifica fatia de bytes para string UTF-8, aceitando ISO-8859-1/Windows-1252 como fallback.
///
/// ### Parâmetros
/// - `bytes`: Fatia bruta de bytes extraída de campo textual do CSV.
///
/// ### Retorno
/// `Cow::Borrowed` em caminho rápido zero-allocation para ASCII/UTF-8 válido ou `Cow::Owned` convertido.
///
/// ### Erros
/// Retorna `ErroCampo::TextoInvalido` caso a fatia contenha byte nulo (`0x00`).
#[inline]
pub fn decode_str(bytes: &[u8]) -> Result<Cow<'_, str>, ErroCampo> {
    if let Ok(utf8) = str::from_utf8(bytes) {
        if utf8.as_bytes().contains(&0) {
            return Err(ErroCampo::TextoInvalido);
        }
        return Ok(Cow::Borrowed(utf8));
    }
    decode_latin1_to_utf8(bytes).map(Cow::Owned)
}

/// Converte fatia de bytes opcional em Option<Cow<str>>.
///
/// ### Parâmetros
/// - `bytes`: Fatia de bytes UTF-8, ISO-8859-1/Windows-1252 ou vazia.
///
/// ### Retorno
/// `Ok(Some(Cow<str>))` se contiver texto válido, `Ok(None)` se vazia.
///
/// ### Erros
/// Retorna `ErroCampo::TextoInvalido` caso a fatia contenha byte nulo ou falhe na decodificação.
#[inline]
pub fn opt_str(bytes: &[u8]) -> Result<Option<Cow<'_, str>>, ErroCampo> {
    if bytes.is_empty() {
        Ok(None)
    } else {
        decode_str(bytes).map(Some)
    }
}

/// Esconde CPFs em textos livres, como a razão social de empresários individuais.
///
/// Usa o mesmo formato que a Receita aplica aos sócios (`***456789**`), nas duas grafias
/// encontradas na base: 11 dígitos isolados e `123.456.789-01`.
///
/// ### Parâmetros
/// - `texto`: Texto já decodificado.
///
/// ### Retorno
/// O próprio texto, sem cópia, quando não há CPF; senão, uma cópia mascarada.
pub fn mask_cpf(texto: Cow<'_, str>) -> Cow<'_, str> {
    let bytes = texto.as_bytes();
    let mut ocultos: Vec<usize> = Vec::new();
    let mut i: usize = 0;
    while i < bytes.len() {
        let digitos = bytes[i..].iter().take_while(|b| b.is_ascii_digit()).count();
        if digitos == 11 {
            ocultos.extend([i, i + 1, i + 2, i + 9, i + 10]);
        } else if digitos == 3 && starts_with_formatted_cpf(&bytes[i..]) {
            ocultos.extend([i, i + 1, i + 2, i + 12, i + 13]);
        }
        i += digitos.max(1);
    }
    if ocultos.is_empty() {
        return texto;
    }
    let mut mascarado = texto.into_owned();
    for posicao in ocultos {
        mascarado.replace_range(posicao..=posicao, "*");
    }
    Cow::Owned(mascarado)
}

/// Indica se a fatia começa com um CPF no formato `123.456.789-01`.
fn starts_with_formatted_cpf(bytes: &[u8]) -> bool {
    const FORMATO: &[u8; 14] = b"000.000.000-00";
    bytes.len() >= FORMATO.len()
        && !bytes.get(FORMATO.len()).is_some_and(u8::is_ascii_digit)
        && FORMATO.iter().zip(bytes).all(|(&f, &b)| {
            if f == b'0' {
                b.is_ascii_digit()
            } else {
                b == f
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mask_cpf_hides_both_formats() {
        for (texto, esperado) in [
            ("MARIA SILVA 12345678901", "MARIA SILVA ***456789**"),
            ("MARIA SILVA 123.456.789-01", "MARIA SILVA ***.456.789-**"),
            ("12345678901 MARIA", "***456789** MARIA"),
            (
                "JOSÉ 12345678901 E ANA 98765432100",
                "JOSÉ ***456789** E ANA ***654321**",
            ),
        ] {
            assert_eq!(mask_cpf(Cow::Borrowed(texto)), esperado);
        }
    }

    #[test]
    fn test_mask_cpf_keeps_other_numbers_without_copying() {
        for texto in [
            "",
            "PADARIA SÃO JORGE LTDA",
            "12.345.678 MARIA SILVA",
            "EMPRESA 1234567890",
            "EMPRESA 12345678000195",
            "12.345.678/0001-95",
        ] {
            assert!(matches!(mask_cpf(Cow::Borrowed(texto)), Cow::Borrowed(t) if t == texto));
        }
    }

    #[test]
    fn test_parse_u8_valid_and_overflow() {
        assert_eq!(parse_u8(b"0").unwrap(), 0);
        assert_eq!(parse_u8(b"255").unwrap(), 255);
        assert_eq!(parse_u8(b"256").unwrap_err(), ErroCampo::NumeroInvalido);
        assert_eq!(parse_u8(b"").unwrap(), 0);
        assert_eq!(parse_u8(b"abc").unwrap_err(), ErroCampo::NumeroInvalido);
    }

    #[test]
    fn test_parse_u16_valid_and_overflow() {
        assert_eq!(parse_u16(b"65535").unwrap(), 65535);
        assert_eq!(parse_u16(b"65536").unwrap_err(), ErroCampo::NumeroInvalido);
    }

    #[test]
    fn test_parse_u32_valid() {
        assert_eq!(parse_u32(b"12345678").unwrap(), 12345678);
    }

    #[test]
    fn test_parse_opt_helpers() {
        assert_eq!(parse_opt_u16(b"").unwrap(), None);
        assert_eq!(parse_opt_u16(b"123").unwrap(), Some(123));
        assert_eq!(parse_opt_u32(b"").unwrap(), None);
        assert_eq!(parse_opt_u32(b"987654").unwrap(), Some(987654));
    }

    #[test]
    fn test_decode_str_utf8_latin1_and_cp1252() {
        assert_eq!(
            decode_str(b"EMPRESA EXEMPLO").unwrap().as_ref(),
            "EMPRESA EXEMPLO"
        );
        assert_eq!(
            decode_str("COMÉRCIO DE CAFÉ".as_bytes()).unwrap().as_ref(),
            "COMÉRCIO DE CAFÉ"
        );
        assert_eq!(
            decode_str(b"S\xC3O PAULO COM\xC9RCIO E PARTICIPA\xC7\xD5ES")
                .unwrap()
                .as_ref(),
            "SÃO PAULO COMÉRCIO E PARTICIPAÇÕES"
        );
        assert_eq!(
            decode_str(b"CAF\xC9 \x96 MATRIZ").unwrap().as_ref(),
            "CAFÉ \u{2013} MATRIZ"
        );
        assert_eq!(decode_str(b"ABC\x00DEF"), Err(ErroCampo::TextoInvalido));
    }

    #[test]
    fn test_opt_str_latin1_and_empty() {
        assert_eq!(opt_str(b"").unwrap(), None);
        assert_eq!(
            opt_str(b"BRAS\xCDLIA").unwrap().as_deref(),
            Some("BRASÍLIA")
        );
    }
}
