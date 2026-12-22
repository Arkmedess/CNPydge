# Gargalos Medidos e Otimizações Candidatas

Este documento registra as medições feitas na branch `feat/duckdb-sink` (ambiente Linux x86_64, NVMe Btrfs, limite de cgroup `MemoryMax=4G` e `MemorySwapMax=0`, Python 3.13, DuckDB >= 1.2) após a instrumentação estruturada das etapas da esteira e a ordenação física de `Mode.PHYSICAL_TABLES`.

---

## 1. Números Medidos e Gargalos Atuais

### 1.1 Fluxo ponta a ponta com `DuckDbSink` (`Mode.PHYSICAL_TABLES`)

Carga sintética de **1.000.000 de linhas** de `estabelecimentos` divididas em **2 arquivos ZIP** servidos por HTTP local (`--log-format json`, motor Rust compilado em `--release`):

| Etapa (`stage`) | Duração (s) | Fatia do Tempo | Volume Processado | Vazão (linhas/s) | Observação |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `download` (loopback) | 0,026 | 1,1% | 8,32 MB (ZIP) | — | HTTP local sem latência de rede externa |
| `extraction` (Python `zipfile`) | 0,209 | 8,9% | 221,89 MB (CSV) | — | Descompressão DEFLATE em thread única + escrita do CSV em disco |
| `conversion` (Rust -> Parquet) | 0,690 | 29,2% | 221,89 MB -> 15,00 MB | 1.449.487 | Leitura do CSV recém-gravado e escrita Parquet ZSTD |
| `sink_load` (`DESCRIBE`) | 0,004 | 0,2% | 15,00 MB (Parquet) | — | Apenas validação de rodapé e coleta de esquema |
| `finalization` (DuckDB + catálogo) | 1,354 | **57,4%** | 13,12 MB (`.duckdb` + `catalog.json`) | 738.367 | `1,290s` na ordenação `ORDER BY cnpj_basico` + `COMMIT` e `0,064s` no `SHA-256` do catálogo |
| **Total (`pipeline_summary`)** | **2,360** | **100%** | **15,00 MB Parquet / 12,86 MB DuckDB** | **423.812** | Zero arquivos temporários residuais |

**Gargalos observados na esteira local:**
1. **Materialização ordenada na `finalization` (57,4% do tempo local):** unir as partições Parquet e ordenar por `cnpj_basico` no DuckDB domina o tempo local quando não há rede real, embora custe menos que `CREATE TABLE` seguido de `INSERT INTO` por partição em volumes maiores e derrube a latência de busca pontual.
2. **Dupla passagem em disco do CSV descomprimido (`extraction` + `conversion` = 38,1%):** `StandardZipArchiveExtractor` grava todo o CSV Latin-1 em disco em thread única (Python `zipfile`) para que o motor Rust o leia em seguida e a política de limpeza o apague. Em tabelas grandes da RFB, cada partição CSV descomprimida chega a vários gigabytes de escrita e releitura temporária.
3. **Execução estritamente sequencial entre partições:** `RfbPipelineOrchestrator.run_pipeline` conclui download, extração e conversão da partição `N` antes de iniciar o download da partição `N+1`. Em rede WAN real, o processador fica ocioso enquanto o próximo ZIP baixa, e a conexão fica ociosa durante a extração e conversão.

---

### 1.2 Conversão CSV -> Parquet por esquema (`benchmarks/run_low_storage_bench.py`)

Medição com **500.000 linhas por tabela** (`--warmup 1 --runs 3 --work-dir target`, motor Rust em `--release`, pico de RSS `326,46 MiB`, pico temporário em disco `110,55 MiB`):

| Tabela | Colunas | CSV (MiB) | Parquet (MiB) | Compressão | Mediana (s) | Linhas/s (`--release`) | Linhas/s (`dev` padrão `uv sync`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `estabelecimentos` | 30 | 105,75 | 4,79 | 22,06x | 0,3313 | **1.509.019** | 95.148 |
| `socios` | 11 | 52,82 | 4,75 | 11,11x | 0,1426 | **3.507.217** | 202.008 |
| `empresas` | 7 | 40,90 | 4,75 | 8,61x | 0,1149 | **4.352.845** | 302.923 |
| `cnaes` | 2 | 28,98 | 4,90 | 5,91x | 0,0686 | **7.286.016** | 580.120 |
| `simples` | 7 | 18,60 | 2,29 | 8,13x | 0,0598 | **8.356.554** | 479.100 |
| `municipios` | 2 | 17,01 | 3,33 | 5,11x | 0,0382 | **13.091.455** | 778.935 |

**Gargalos observados no motor de conversão:**
- **Custo por largura de linha em `estabelecimentos`:** com 30 colunas (datas, códigos, strings Latin-1 -> UTF-8), `estabelecimentos` converte em thread única a `1,51M linhas/s` (2,9x mais devagar por linha que `empresas`), sendo justamente a tabela mais volumosa da Receita Federal (~60M+ linhas distribuídas em 10 partições).
- **Armadilha do perfil `dev` no `uv sync`:** sem `--config-setting editable-profile=release` (ou `maturin develop --release`), a extensão `_core.so` é compilada sem otimizações (`130,8 MiB` contra `9,1 MiB`), ficando **15,9x mais lenta** em `estabelecimentos` (`95k linhas/s`, abaixo da meta de `150k linhas/s`).

---

### 1.3 `DuckDbSink` (`Mode.PHYSICAL_TABLES`) e consultas de CRM (`benchmarks/run_duckdb_crm_bench.py`)

Medição com **4.000.000 de linhas** de `estabelecimentos` em **4 partições** com `cnpj_basico` embaralhado (`--runs 2 --work-dir target`, um subprocesso isolado por repetição para medir `VmHWM`):

| Métrica | Antes (sem ordem, `INSERT` por partição, sem limite) | Depois (`ORDER BY cnpj_basico` na `finalize()`, `memory_limit=800MB`) | Variação |
| :--- | ---: | ---: | ---: |
| Tempo de carga (`load_seconds`) | 11,76 s (351k reg/s) | **5,33 s** (751k reg/s) | **-54,7%** (2,2x mais rápido) |
| Pico de memória RSS (`peak_rss_mb`) | 625,29 MiB | **985,97 MiB** | Teto contido abaixo de 1 GiB |
| Tamanho do banco (`db_size_mb`) | 107,26 MiB | **95,14 MiB** | **-11,3%** |
| Busca pontual por `cnpj_basico` | 22,51 ms | **3,12 ms** | **7,2x mais rápida** |
| Contagem `uf + cnae + situacao` | 7,90 ms | **2,56 ms** | 3,1x mais rápida |
| Lista por `uf + municipio + situacao LIMIT 50` | 3,95 ms | **0,97 ms** | 4,1x mais rápida |
| Painel `GROUP BY uf` para um CNAE | 9,27 ms | **2,58 ms** | 3,6x mais rápida |

Em escala maior (**11M linhas**, referência anterior da mesma família de dados), a carga ordenada com `memory_limit=800MB` levou `37s`, RSS `1,05 GB`, banco `265 MB` e busca por `cnpj_basico` em `4 ms` (contra `10s`, `283 MB` e busca em `30 ms` sem ordenação; sem `memory_limit`, a ordenação ultrapassou `3,5 GB` de RAM).

**Limitação residual nas consultas analíticas de CRM:**
- A ordenação física por `cnpj_basico` permite ao DuckDB descartar quase todos os *row groups* via estatísticas `min/max` (*zone maps*) em buscas por CNPJ, mas filtros por `uf`, `cnae_fiscal_principal` e `municipio` continuam varrendo *row groups* espalhados pelo arquivo — aceitável em 4M–11M linhas (`1–3 ms`), porém com crescimento linear quando escalado para ~60M linhas e múltiplos filtros combinados.

---

## 2. O Que NÃO Foi Medido

1. **Rede real contra o WebDAV da Receita Federal (`dadosabertos.rfb.gov.br`):** latência WAN, oscilação de banda, `throttling`/quedas de conexão HTTP Range e tempo real de download das ~10 partições de `Estabelecimentos` e `Empresas`.
2. **Carga simultânea da base nacional completa (~60M+ estabelecimentos e todas as 10 tabelas reais):** o pico de spill em disco (`cnpj.duckdb.tmp`) e o tempo total de ordenação externa de 60M linhas sob `memory_limit=800MB` com dados reais (strings de endereços/razões sociais com entropia real, diferente da distribuição sintética).
3. **Cache frio do sistema operacional (`drop_caches`):** as medições rodaram sem limpar o *page cache* do kernel Linux (operação que exige privilégio `root`), portanto leituras logo após a geração dos Parquets se beneficiam de páginas quentes em RAM.
4. **Consultas com `JOIN` entre tabelas (`estabelecimentos JOIN empresas JOIN socios JOIN simples`) e concorrência:** não foram medidas junções multi-tabela nem leituras concorrentes de múltiplos clientes analíticos sobre o mesmo `.duckdb`.
5. **Outros sistemas de arquivos e plataformas:** não foram medidos discos magnéticos (HDD), volumes em rede (NFS/SMB), containers com I/O limitado ou Windows/macOS.

---

## 3. Otimizações Candidatas (Por Ordem de Ganho Estimado)

> As propostas abaixo são apenas candidatas priorizadas a partir dos gargalos medidos e **não estão implementadas** nesta versão.

1. **Sobreposição entre download e processamento local (*prefetch* limitado a 1 partição):**
   - *Onde:* `RfbPipelineOrchestrator.run_pipeline`.
   - *Ganho esperado:* em execuções reais via internet, esconde quase todo o menor tempo entre rede (`download` de `N+1`) e processamento local (`extraction + conversion` de `N`), mantendo no máximo 1 arquivo `.zip` adicional em `.tmp_work`.
2. **Descompressão ZIP em streaming direto no motor Rust (eliminação do CSV intermediário em disco):**
   - *Onde:* `engine/` (leitura DEFLATE em streaming para os parsers existentes) + `RfbPipelineOrchestrator`.
   - *Ganho esperado:* elimina a etapa `extraction` em Python (`8,9%` do tempo local, maior em ZIPs reais de vários GB) e corta pela raiz a escrita e releitura de centenas de MB/GB de `.csv` temporários em disco.
3. **Tabela/projeção auxiliar estreita ordenada por `(uf, cnae_fiscal_principal, municipio)` para CRM (opcional):**
   - *Onde:* modo ou opção dedicada no `DuckDbSink` ao materializar `estabelecimentos`.
   - *Ganho esperado:* permite poda por *zone maps* também nas consultas de segmentação geográfica/setorial de CRM em bases de 60M linhas, copiando apenas as 6–7 colunas de filtro em vez de duplicar as 30 colunas da tabela principal.
4. **Paralelismo por blocos de linhas no motor Rust para tabelas largas (`estabelecimentos`):**
   - *Onde:* `engine/src/converter.rs` e `engine/src/estabelecimento.rs`.
   - *Ganho esperado:* dividir fatias do buffer de entrada alinhadas em `\n` entre threads antes da escrita dos *row groups* Parquet reduz os `29,2%` gastos na conversão de tabelas de 30 colunas em CPUs multi-core.
5. **Hash `SHA-256` incremental durante a escrita ou persistido no checkpoint:**
   - *Onde:* geração/conversão de Parquet + `JsonCheckpointManifestStore` + `build_catalog_manifest`.
   - *Ganho esperado:* evita reler todos os arquivos `.parquet` do disco na etapa `finalization` apenas para montar o `catalog.json`, especialmente útil em retomadas parciais sobre dezenas de gigabytes já convertidos.
6. **Perfil `--release` explícito em scripts de desenvolvimento e benchmark com `uv`:**
   - *Onde:* documentação/comandos de setup e `pyproject.toml` (`editable-profile = "release"` ou instrução explícita).
   - *Ganho esperado:* evita regressão acidental de **15,9x** na conversão Rust quando o ambiente local é sincronizado via `uv sync` padrão.
