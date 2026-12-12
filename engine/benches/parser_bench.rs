use _core::converter::{TableKind, to_parquet};
use _core::dominio::Dominio;
use _core::empresa::Empresa;
use _core::estabelecimento::Estabelecimento;
use _core::simples::Simples;
use _core::socio::Socio;
use criterion::{BatchSize, Criterion, Throughput, black_box, criterion_group, criterion_main};
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;

const IN_MEMORY_LINES: usize = 10_000;
const PARQUET_EMPRESAS_LINES: usize = 100_000;
const PARQUET_ESTABELECIMENTOS_LINES: usize = 50_000;

/// Garante criação e remoção automática de diretório temporário para benchmarks em disco.
struct TempBenchDir {
    path: PathBuf,
}

impl TempBenchDir {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("{prefix}_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("Falha ao criar diretório temporário de benchmark");
        Self { path: dir }
    }

    fn join(&self, filename: &str) -> PathBuf {
        self.path.join(filename)
    }
}

impl Drop for TempBenchDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.path);
    }
}

fn build_buffer<F>(lines: usize, mut format_line: F) -> Vec<u8>
where
    F: FnMut(usize) -> Vec<u8>,
{
    let mut buf = Vec::with_capacity(lines * 96);
    for idx in 0..lines {
        buf.extend_from_slice(&format_line(idx));
    }
    buf
}

fn write_temp_csv<F>(path: &Path, lines: usize, mut format_line: F)
where
    F: FnMut(usize) -> Vec<u8>,
{
    let file = File::create(path).expect("Falha ao criar CSV temporário de benchmark");
    let mut writer = BufWriter::with_capacity(1024 * 1024, file);
    for idx in 0..lines {
        writer
            .write_all(&format_line(idx))
            .expect("Falha ao gravar linha sintética no CSV de benchmark");
    }
    writer.flush().expect("Falha ao descarregar CSV temporário");
}

fn empresa_ascii_line(idx: usize) -> Vec<u8> {
    format!("\"{idx:08}\";\"EMPRESA EXEMPLO TECNOLOGIA LTDA\";\"2062\";\"49\";\"15000,50\";\"03\";\"\"\n")
        .into_bytes()
}

fn empresa_latin1_line(idx: usize) -> Vec<u8> {
    let mut out = format!("\"{idx:08}\";\"").into_bytes();
    out.extend_from_slice(b"COM\xC9RCIO S\xC3O PAULO E PARTICIPA\xC7\xD5ES");
    out.extend_from_slice(b"\";\"2062\";\"49\";\"15000,50\";\"03\";\"\"\n");
    out
}

fn estabelecimento_latin1_line(idx: usize) -> Vec<u8> {
    let mut out = format!("\"{idx:08}\";\"0001\";\"95\";\"1\";\"").into_bytes();
    out.extend_from_slice(b"CAF\xC9 S\xC3O JOS\xC9");
    out.extend_from_slice(
        b"\";\"02\";\"20210510\";\"00\";\"\";\"\";\"20210510\";\"6201501\";\"\";\"PRA\xC7A\";\"DA S\xC9\";\"10\";\"SALA 2\";\"CENTRO\";\"01001000\";\"SP\";\"7107\";\"11\";\"33334444\";\"\";\"\";\"\";\"\";\"contato@exemplo.com.br\";\"\";\"\"\n",
    );
    out
}

fn socio_latin1_line(idx: usize) -> Vec<u8> {
    let mut out = format!("\"{idx:08}\";\"2\";\"").into_bytes();
    out.extend_from_slice(b"JO\xC3O DA CONCEI\xC7\xC3O");
    out.extend_from_slice(
        b"\";\"***123456**\";\"49\";\"20200115\";\"\";\"***000000**\";\"JOS\xC9 SILVA\";\"05\";\"5\"\n",
    );
    out
}

fn simples_line(idx: usize) -> Vec<u8> {
    format!("\"{idx:08}\";\"S\";\"20200101\";\"\";\"N\";\"\";\"\"\n").into_bytes()
}

fn municipio_latin1_line(idx: usize) -> Vec<u8> {
    let code = (idx % 9999) + 1;
    let mut out = format!("\"{code}\";\"").into_bytes();
    out.extend_from_slice(b"S\xC3O JOS\xC9 DOS CAMPOS");
    out.extend_from_slice(b"\"\n");
    out
}

fn cnae_latin1_line(idx: usize) -> Vec<u8> {
    let code = 1_000_000 + (idx % 8_999_999);
    let mut out = format!("\"{code}\";\"").into_bytes();
    out.extend_from_slice(b"DESENVOLVIMENTO E MANUTEN\xC7\xC3O DE PROGRAMAS");
    out.extend_from_slice(b"\"\n");
    out
}

fn bench_parse_line_in_memory(c: &mut Criterion) {
    let mut group = c.benchmark_group("parse_line_in_memory");

    let empresas_ascii = build_buffer(IN_MEMORY_LINES, empresa_ascii_line);
    group.throughput(Throughput::Bytes(empresas_ascii.len() as u64));
    group.bench_function("empresas_ascii", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in empresas_ascii.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Empresa::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    let empresas_latin1 = build_buffer(IN_MEMORY_LINES, empresa_latin1_line);
    group.throughput(Throughput::Bytes(empresas_latin1.len() as u64));
    group.bench_function("empresas_latin1", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in empresas_latin1.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Empresa::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    let estabs_latin1 = build_buffer(IN_MEMORY_LINES, estabelecimento_latin1_line);
    group.throughput(Throughput::Bytes(estabs_latin1.len() as u64));
    group.bench_function("estabelecimentos_30_cols_latin1", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in estabs_latin1.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Estabelecimento::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    let socios_latin1 = build_buffer(IN_MEMORY_LINES, socio_latin1_line);
    group.throughput(Throughput::Bytes(socios_latin1.len() as u64));
    group.bench_function("socios_11_cols_latin1", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in socios_latin1.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Socio::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    let simples = build_buffer(IN_MEMORY_LINES, simples_line);
    group.throughput(Throughput::Bytes(simples.len() as u64));
    group.bench_function("simples_7_cols", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in simples.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Simples::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    let municipios = build_buffer(IN_MEMORY_LINES, municipio_latin1_line);
    group.throughput(Throughput::Bytes(municipios.len() as u64));
    group.bench_function("dominio_municipios_u16", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in municipios.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Dominio::<u16>::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    let cnaes = build_buffer(IN_MEMORY_LINES, cnae_latin1_line);
    group.throughput(Throughput::Bytes(cnaes.len() as u64));
    group.bench_function("dominio_cnaes_u32", |b| {
        b.iter(|| {
            let mut count = 0usize;
            for line in cnaes.split(|&byte| byte == b'\n') {
                if !line.is_empty() && Dominio::<u32>::parse_line(black_box(line)).is_ok() {
                    count += 1;
                }
            }
            black_box(count)
        });
    });

    group.finish();
}

fn bench_to_parquet_ephemeral(c: &mut Criterion) {
    let temp_dir = TempBenchDir::new("cnpydge_criterion");
    let mut group = c.benchmark_group("to_parquet_ephemeral");

    let empresas_csv = temp_dir.join("empresas_100k.csv");
    let empresas_parquet = temp_dir.join("empresas_100k.parquet");
    write_temp_csv(&empresas_csv, PARQUET_EMPRESAS_LINES, empresa_latin1_line);
    let empresas_size = std::fs::metadata(&empresas_csv)
        .expect("Metadados CSV empresas")
        .len();

    group.throughput(Throughput::Bytes(empresas_size));
    group.bench_function("empresas_100k_latin1", |b| {
        b.iter_batched(
            || (),
            |()| {
                let rows = to_parquet(
                    black_box(&empresas_csv),
                    black_box(&empresas_parquet),
                    TableKind::Empresas,
                )
                .expect("Conversão empresas");
                let _ = std::fs::remove_file(&empresas_parquet);
                black_box(rows)
            },
            BatchSize::SmallInput,
        );
    });
    let _ = std::fs::remove_file(&empresas_csv);

    let estabs_csv = temp_dir.join("estabelecimentos_50k.csv");
    let estabs_parquet = temp_dir.join("estabelecimentos_50k.parquet");
    write_temp_csv(
        &estabs_csv,
        PARQUET_ESTABELECIMENTOS_LINES,
        estabelecimento_latin1_line,
    );
    let estabs_size = std::fs::metadata(&estabs_csv)
        .expect("Metadados CSV estabelecimentos")
        .len();

    group.throughput(Throughput::Bytes(estabs_size));
    group.bench_function("estabelecimentos_50k_latin1", |b| {
        b.iter_batched(
            || (),
            |()| {
                let rows = to_parquet(
                    black_box(&estabs_csv),
                    black_box(&estabs_parquet),
                    TableKind::Estabelecimentos,
                )
                .expect("Conversão estabelecimentos");
                let _ = std::fs::remove_file(&estabs_parquet);
                black_box(rows)
            },
            BatchSize::SmallInput,
        );
    });
    let _ = std::fs::remove_file(&estabs_csv);

    group.finish();
}

criterion_group!(
    name = benches;
    config = Criterion::default()
        .without_plots()
        .sample_size(20)
        .warm_up_time(Duration::from_secs(1))
        .measurement_time(Duration::from_secs(3));
    targets = bench_parse_line_in_memory, bench_to_parquet_ephemeral
);
criterion_main!(benches);
