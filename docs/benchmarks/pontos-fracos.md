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

| Tabela | Colunas | CSV (MiB) | Parquet (MiB) | Compressão | Mediana (s) | Linhas/s (`--release`) | Linhas/s (`dev`, `maturin develop`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `estabelecimentos` | 30 | 105,75 | 4,79 | 22,06x | 0,3313 | **1.509.019** | 95.148 |
| `socios` | 11 | 52,82 | 4,75 | 11,11x | 0,1426 | **3.507.217** | 202.008 |
| `empresas` | 7 | 40,90 | 4,75 | 8,61x | 0,1149 | **4.352.845** | 302.923 |
| `cnaes` | 2 | 28,98 | 4,90 | 5,91x | 0,0686 | **7.286.016** | 580.120 |
| `simples` | 7 | 18,60 | 2,29 | 8,13x | 0,0598 | **8.356.554** | 479.100 |
| `municipios` | 2 | 17,01 | 3,33 | 5,11x | 0,0382 | **13.091.455** | 778.935 |

**Gargalos observados no motor de conversão:**
- **Custo por largura de linha em `estabelecimentos`:** com 30 colunas (datas, códigos, strings Latin-1 -> UTF-8), `estabelecimentos` converte em thread única a `1,51M linhas/s` (2,9x mais devagar por linha que `empresas`), sendo justamente a tabela mais volumosa da Receita Federal (~60M+ linhas distribuídas em 10 partições).
- **Perfil `dev` do `maturin develop`:** sem `--release`, a extensão `_core.so` é compilada sem otimizações (`130,8 MiB` contra `9,1 MiB`) e fica cerca de **15,9x mais lenta** em `estabelecimentos` (`95k linhas/s`, abaixo da meta de `150k linhas/s`). O `uv sync` padrão já compila em `release` (conferido pelo tamanho do binário).

---

### 1.3 `DuckDbSink` (`Mode.PHYSICAL_TABLES`) e consultas (`benchmarks/run_duckdb_query_bench.py`)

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

**Limitação residual nas consultas analíticas:**
- A ordenação física por `cnpj_basico` permite ao DuckDB descartar quase todos os *row groups* via estatísticas `min/max` (*zone maps*) em buscas por CNPJ, mas filtros por `uf`, `cnae_fiscal_principal` e `municipio` continuam varrendo *row groups* espalhados pelo arquivo — aceitável em 4M–11M linhas (`1–3 ms`), porém com crescimento linear quando escalado para ~60M linhas e múltiplos filtros combinados.

---

### 1.4 Partições reais da Receita (base 2026-12) e escolha do limite de memória

Máquina de 16 núcleos, partições `Empresas0` (31.022.734 linhas) e `Estabelecimentos0` (32.010.928 linhas). Com o limite anterior de `800MB` e 16 threads, a ordenação das duas **falhou por falta de memória** (sem deixar tabelas parciais). Ordenação de `Estabelecimentos0` isolada:

| Limite / threads | Ordenação | Busca por CNPJ | Pico de RSS | Disco temporário |
| :--- | ---: | ---: | ---: | ---: |
| `800MB` / 4 ou 16 | falta de memória | — | — | — |
| `800MB` / 2 | 111 s | 8,5 ms | — | 13,5 GB |
| `5GB` / 16 (**padrão adotado**) | 49,4 s | 9,6 ms | 5,35 GB | 13,4 GB |
| `5GB` / 8 | 50,7 s | — | 5,45 GB | — |

O limite de `5GB` vale só para o DuckDB: o processo chega a cerca de 5,4 GB.

### 1.5 Base nacional completa (2026-12, 37 arquivos)

Rodada inteira com `scripts/run_monthly.py`, download em uma conexão e limite de `5GB`: 33 min 35 s, sem erros.

| Etapa | Medida |
| :--- | ---: |
| Download (7,92 GB) | 24 min 27 s, 5,2 a 5,7 MB/s por conexão |
| Ordenação de `estabelecimentos` (74,8 milhões) | 261 s |
| Ordenação de `empresas` (71,5 milhões) | 37 s |
| Pico de memória do processo | 5,4 GB |
| Pico de disco / tamanho final | 36 GB / 19 GB (banco: 10,4 GB) |

O índice `indice_nomes`, medido depois em uma nova carga dos mesmos Parquets, acrescenta 148 s e 2,5 GB ao banco (13 GB no total), sem mudar o pico de memória. Eliminar palavras repetidas em toda a base estourava os `5GB`.

A origem limita cada conexão: 4 conexões somaram 18 MB/s. Pedidos demais em pouco tempo são bloqueados por minutos, com uma página HTML e código 200.

### 1.6 Montagem da base de consulta (`Mode.SERVING`)

Mesmos 37 Parquets de 2026-12, com 2 CPUs, teto de 3 GB no processo e `2GB` no DuckDB:

| Etapa | Medida |
| :--- | ---: |
| `fichas.bin` (71,5 milhões de empresas) | 456 s |
| Tabelas `busca` e `resumo` | 2 min |
| Índice de nomes | cerca de 2 min 30 s |
| Total | 12 min 13 s, 1.278 s de CPU |
| Pico de memória do processo | 2,6 GB |
| Pico de disco, além dos Parquets | 18 GB |
| Tamanho final | 7,1 GB de fichas e 1,7 GB de banco |

A primeira versão ordenava as tabelas no DuckDB antes de gravar as fichas: 27 GB de disco, 4,6 GB de memória e 11 GB de fichas. As 573 mil fichas sorteadas das duas versões são idênticas.

### 1.7 Mês completo em Podman sem root

`scripts/run_monthly.py` no contêiner, com 2 CPUs e 4 GB, sistema de arquivos somente leitura e download em até 4 conexões: 20 min 9 s, contados a partir do quinto arquivo, porque a rodada foi interrompida de propósito e retomada.

- Download e conversão levaram cerca de 11 min; a montagem da base, 9 min.
- A origem recusou o paralelo uma vez; o arquivo terminou em uma conexão e os seguintes voltaram ao normal.
- O pico foi de 27 GB na pasta de dados, com 17 GB no final. O uso de memória encostou nos 4 GB por causa do cache de disco, sem nenhum processo encerrado.
- Nenhum CPF completo restou em razão social ou nome fantasia (eram 18.641.344 e 14.791).

---

## 2. O Que NÃO Foi Medido

1. **Servidor alugado:** os limites de CPU e memória foram simulados nesta máquina; o disco e a rede de uma VPS não foram medidos.
2. **Cache frio do sistema operacional (`drop_caches`):** as medições rodaram sem limpar o *page cache* do kernel Linux (operação que exige privilégio `root`), portanto leituras logo após a geração dos Parquets se beneficiam de páginas quentes em RAM.
3. **Consultas com `JOIN` entre tabelas (`estabelecimentos JOIN empresas JOIN socios JOIN simples`) e concorrência:** não foram medidas junções multi-tabela nem leituras concorrentes de múltiplos clientes analíticos sobre o mesmo `.duckdb`.
4. **Outros sistemas de arquivos e plataformas:** não foram medidos discos magnéticos (HDD), volumes em rede (NFS/SMB), containers com I/O limitado ou Windows/macOS.

---

## 3. Otimizações Candidatas (Por Ordem de Ganho Estimado)

> As propostas abaixo são apenas candidatas priorizadas a partir dos gargalos medidos e **não estão implementadas** nesta versão.

1. **Sobreposição entre download e processamento local (*prefetch* limitado a 1 partição):**
   - *Onde:* `RfbPipelineOrchestrator.run_pipeline`.
   - *Ganho esperado:* em execuções reais via internet, esconde quase todo o menor tempo entre rede (`download` de `N+1`) e processamento local (`extraction + conversion` de `N`), mantendo no máximo 1 arquivo `.zip` adicional em `.tmp_work`.
2. **Paralelismo por blocos de linhas no motor Rust para tabelas largas (`estabelecimentos`):**
   - *Onde:* `engine/src/converter.rs` e `engine/src/estabelecimento.rs`.
   - *Ganho esperado:* dividir fatias do buffer de entrada alinhadas em `\n` entre threads antes da escrita dos *row groups* Parquet reduz os `29,2%` gastos na conversão de tabelas de 30 colunas em CPUs multi-core.
3. **Hash `SHA-256` incremental durante a escrita ou persistido no checkpoint:**
   - *Onde:* geração/conversão de Parquet + `JsonCheckpointManifestStore` + `build_catalog_manifest`.
   - *Ganho esperado:* evita reler todos os arquivos `.parquet` do disco na etapa `finalization` apenas para montar o `catalog.json`, especialmente útil em retomadas parciais sobre dezenas de gigabytes já convertidos.
4. **`--release` nos comandos de desenvolvimento que medem desempenho:**
   - *Onde:* documentação dos benchmarks (`maturin develop --release`).
   - *Ganho esperado:* evita medir por engano um motor **15,9x** mais lento. Não afeta quem instala com `uv sync`.
