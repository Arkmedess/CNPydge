# Roadmap de Engenharia do CNPydge

Documento orientador de capacidades técnicas, evolução arquitetural e governança de releases SemVer do **CNPydge**.

---

## 🎯 Visão Executiva & Régua de Maturidade SemVer

```text
v0.1.0 (Fundação)
  └──► v0.2.0 (Esteira Unitária & Rolling Eviction)
        └──► v0.3.0 (CLI, Catálogo & Resiliência Operacional)
              └──► v0.4.0 (Sinks Analíticos & Streaming COPY)
                    └──► v0.5.0 (Ingestão Diferencial, CDC & SCD-2)
                          └──► v0.6.0 (Lakehouse Transacional: Iceberg & Delta)
                                └──► v0.7.0 (Serving Layer, Arrow Flight & WASM)
                                      └──► v0.8.0 (Governança, Data Contracts & Drift)
                                            └──► v0.9.0 (Orquestração, OTel & Hardening)
                                                  └──► v1.0.0 (GA / Produção)
```

| Milestone | Foco Principal | Status | Marco |
| :--- | :--- | :--- | :--- |
| **[v0.1.0 - Setup & Fundação](#v010---setup--fundação)** | Motor Rust (`_core`), mmap zero-copy, suporte às 10 tabelas da RFB e crawler WebDAV. | ✅ Concluído | 2026-09-20 |
| **[v0.2.0 - Pipeline Integrado & Esteira Unitária](#v020---pipeline-integrado--esteira-unitária)** | Ingestão unitária sequencial, rolling eviction (~2-3 GB disco no pico) e checkpoints JSON. | ✅ Concluído | 2026-10-03 |
| **[v0.3.0 - Interface de Linha de Comando (CLI), Catálogo & Resiliência Operacional](#v030---interface-de-linha-de-comando-cli-catálogo--resiliência-operacional)** | CLI Typer com renderização dual, catálogo formal `catalog.json`, resiliência de rede contra a RFB e testes E2E. | 🚧 Em Andamento | 2026-Q4 |
| **[v0.4.0 - Sinks Analíticos, Streaming de Alta Vazão & Profiling em Larga Escala](#v040---sinks-analíticos-streaming-de-alta-vazão--profiling-em-larga-escala)** | Sinks DuckDB, PostgreSQL (streaming COPY binário), Object Storage (S3/R2) e profiling empírico de SLAs. | 📋 Planejado | 2026-Q4 |
| **[v0.5.0 - Ingestão Diferencial, CDC & Versionamento Temporal](#v050---ingestão-diferencial-cdc--versionamento-temporal)** | Comparador de snapshots em Rust/Polars, detecção de deltas CDC, auditoria temporal SCD-2 e Property-Based Testing. | 📋 Planejado | 2027-Q1 |
| **[v0.6.0 - Lakehouse Transacional, Apache Iceberg & Delta Lake](#v060---lakehouse-transacional-apache-iceberg--delta-lake)** | Tabelas ACID Iceberg v2 e Delta Lake nativo em Rust, Hidden Partitioning, compactação e Z-Ordering. | 📋 Planejado | 2027-Q1 |
| **[v0.7.0 - Camada de Consulta (Serving Layer), Arrow Flight & DuckDB-WASM](#v070---camada-de-consulta-serving-layer-arrow-flight--duckdb-wasm)** | Servidor de busca instantânea `cnpydge serve` (p95 < 20ms), streaming Arrow Flight e exportação DuckDB-WASM. | 📋 Planejado | 2027-Q2 |
| **[v0.8.0 - Governança de Dados, Data Contracts & Schema Drift](#v080---governança-de-dados-data-contracts--schema-drift)** | Validador declarativo de Data Contracts em YAML, detecção proativa de schema drift da RFB, quarentena e OpenLineage. | 📋 Planejado | 2027-Q2 |
| **[v0.9.0 - Alta Concorrência Distribuída, Orquestração e Hardening de Produção](#v090---alta-concorrência-distribuída-orquestração-e-hardening-de-produção)** | Operadores Airflow/Dagster, concorrência adaptativa com throttling de memória, Prometheus/OTel e segurança rootless. | 📋 Planejado | 2027-Q3 |
| **[v1.0.0 - Lançamento Oficial (Production-Ready GA)](#v100---lançamento-oficial-production-ready-ga)** | Disponibilidade geral (GA), wheels binárias multiplataforma no PyPI, contêiner GHCR multi-arch assinado e congelamento SemVer. | 🔒 Bloqueado | 2027-Q3 |

---

## Detalhamento das Milestones

### v0.1.0 - Setup & Fundação
**Objetivo:** Estabelecer a arquitetura híbrida Rust/Python com motor nativo leitor de CSV via memória mapeada (`mmap`) e conversão para Apache Parquet colunar.

- [x] **#1** - `feat(engine): implementar leitor de arquivos CSV via mmap zero-copy em Rust`
- [x] **#2** - `feat(engine): suporte a tipos de dados específicos do CNPJ e alfanumérico (ADR-0005)`
- [x] **#3** - `feat(crawler): descoberta e catalogação de arquivos no repositório WebDAV da RFB`
- [x] **#4** - `feat(downloader): download concorrente em streaming com suporte a retomada HTTP Range`
- [x] **#5** - `ci(actions): configurar matriz de CI para Rust e Python`

---

### v0.2.0 - Pipeline Integrado & Esteira Unitária
**Objetivo:** Eliminar o gargalo de armazenamento em disco reduzindo a exigência de ~70 GB para ~2 a 3 GB no pico através de esteira unitária com descarte imediato (*Rolling Eviction*).

- [x] **#6** - `feat(pipeline): implementar esteira unitária com ciclo download -> extração -> conversão -> expurgo`
- [x] **#7** - `feat(pipeline): sistema de persistência de checkpoints idempotente em JSON`
- [x] **#22** - `feat(logging): telemetria estruturada, formatação RFC 3339 e sanitização ativa de segredos`
- [x] **#23** - `refactor(solid): desacoplamento arquitetural e descritores colunares modulares (ADR-0007)`

---

### v0.3.0 - Interface de Linha de Comando (CLI), Catálogo & Resiliência Operacional
**Objetivo:** Estabelecer uma interface de terminal (CLI) unificada e profissional para operadores e esteiras automatizadas, garantindo manifesto formal de dados (`catalog.json`) autodescritivo, tolerância a falhas intermitentes da RFB e validação ponta a ponta hermética.

- [x] **#8** - `refactor(orchestrator): reorganizar modulos em api, network e catalog mantendo fachada publica`
- [ ] **#9** - `feat(catalog): implementar manifesto formal de dados (catalog.json) como contrato analítico de entrega`
- [ ] **#10** - `feat(cli): implementar interface de terminal unificada com subcomandos, renderização dual e suíte de testes tdd`
- [ ] **#27** - `feat(network): implementar resiliência com retries exponenciais, decorrelated jitter e validação de payloads da RFB`
- [ ] **#28** - `test(e2e): suite de integração ponta a ponta com golden dataset sintético das 10 tabelas da RFB`
- [x] **#11** - *(Consolidado na issue #10 conforme disciplina de fatia vertical atômica e TDD)*

**Critérios de Saída da Milestone (Exit Gates):**
1. 100% das 4 fatias verticais ativas (#9, #10, #27, #28) concluídas via Pull Requests com status checks verdes.
2. CLI validada com suporte pleno a modos interativo (Rich progress) e headless (`--format json`, pipes unix e `NO_COLOR`).
3. Interceptação graciosa de `SIGINT`/`SIGTERM` comprovada com limpeza de arquivos temporários e exit code `130`.
4. Resiliência de rede atestada contra falhas 503, quedas parciais de conexão e anomalias de payload da RFB.
5. Suíte de integração E2E com Golden Dataset sintético das 10 tabelas executando em $\le 10$ segundos no CI.
6. Suíte de testes com cobertura global $\ge 90\%$ e zero avisos nos linters (`ruff`, `mypy --strict`, `clippy`).

---

### v0.4.0 - Sinks Analíticos, Streaming de Alta Vazão & Profiling em Larga Escala
**Objetivo:** Expandir a capacidade de exportação para múltiplos destinos analíticos e atestar empiricamente a sustentabilidade de memória virtual e teto de disco temporário sob estresse real da base da Receita Federal (>50 milhões de registros).

- [ ] **#12** - `feat(sinks): implementar contrato abstrato DataSink (SPI) e conector analítico para DuckDB`
- [ ] **#13** - `feat(sinks): implementar conector relacional de alta vazão para PostgreSQL via streaming COPY binário`
- [ ] **#14** - `feat(sinks): implementar conector de nuvem para Object Storage (S3 / Cloudflare R2 / MinIO) com particionamento Hive`
- [ ] **#15** - `perf(profiling): ensaio de estresse com base real completa da RFB (>50M registros) e validação empírica de SLAs`

**Critérios de Saída da Milestone (Exit Gates):**
1. Contrato abstrato `DataSink` selado com ciclo de vida formal (`initialize`, `consume_partition`, `finalize`, `rollback`).
2. Conector DuckDB operando com views analíticas sobre Parquet (zero cópia de dados) e tabelas físicas indexadas.
3. Ingestão contínua em PostgreSQL via streaming nativo `COPY` binário com vazão $> 30.000\text{ reg/s}$ comprovada em Testcontainers.
4. Particionamento Hive em S3 compatível com upload multipart em streaming e abort limpo em falha.
5. Ensaio de estresse empírico atestando formalmente os SLAs: pico de disco $\le 3.0\text{ GB}$, pico de RAM $\le 1.5\text{ GB}$ e throughput sustentado $> 150.000\text{ reg/s}$.

---

### v0.5.0 - Ingestão Diferencial, CDC & Versionamento Temporal
**Objetivo:** Eliminar a necessidade de reprocessamento mensal de toda a base da RFB através de um motor de computação diferencial entre snapshots consecutivos, gerando eventos de Change Data Capture (CDC) e linhagem temporal SCD Tipo 2.

- [ ] **#29** - `feat(diff): motor de comparação diferencial de snapshots em Rust/Polars baseado em hash e chaves de negócio`
- [ ] **#30** - `feat(cdc): geração de partições de delta CDC e trilha de auditoria temporal (SCD Tipo 2)`
- [ ] **#31** - `feat(catalog): expansão do catalog.json para manifesto de linhagem e diffs temporais entre snapshots`
- [ ] **#32** - `test(diff): suíte de testes de regressão temporal e propriedades de conservação com Property-Based Testing`

**Critérios de Saída da Milestone (Exit Gates):**
1. Comparador diferencial em Rust processando 50 milhões de linhas em menos de 3 minutos via hashing colunar.
2. Partições de delta CDC emitidas com metadados SCD-2 completos (`_change_type`, `_valid_from`, `_valid_to`, `_is_current`).
3. Seção `temporal_diff` validada formalmente no JSON Schema v2 do `catalog.json`.
4. Invariantes de conservação de registros comprovadas por testes de propriedades (`hypothesis`) com 100% de passagem.

---

### v0.6.0 - Lakehouse Transacional, Apache Iceberg & Delta Lake
**Objetivo:** Elevar o CNPydge ao padrão de Data Lakehouse corporativo moderno, persistindo tabelas com garantias transacionais ACID, evolução segura de esquemas colunares, suporte a time-travel e co-locação multidimensional de dados (Z-Ordering).

- [ ] **#33** - `feat(lakehouse): implementar conector IcebergSink para tabelas Apache Iceberg v2 com PyIceberg`
- [ ] **#34** - `feat(lakehouse): implementar conector DeltaSink com suporte a transações ACID e time-travel nativo em Rust`
- [ ] **#35** - `feat(lakehouse): suporte a operações de manutenção Z-Order e Compaction para co-locação de dados`
- [ ] **#36** - `test(lakehouse): testes de concorrência transacional, time-travel queries e rollback com Testcontainers MinIO`

**Critérios de Saída da Milestone (Exit Gates):**
1. Tabelas Apache Iceberg v2 geradas com commits atômicos de catálogo e *Hidden Partitioning*.
2. Tabelas Delta Lake persistidas nativamente via motor Rust `delta-rs` com log transacional `_delta_log/`.
3. Consultas históricas de time-travel (`VERSION AS OF` / `TIMESTAMP AS OF`) comprovadas em suíte de testes.
4. Rotina Z-Order reduzindo a varredura de arquivos Parquet em consultas por UF/CNAE em mais de 60%.
5. Isolamento e controle de concorrência otimista (OCC) validados contra MinIO em Testcontainers.

---

### v0.7.0 - Camada de Consulta (Serving Layer), Arrow Flight & DuckDB-WASM
**Objetivo:** Disponibilizar uma camada de acesso analítico de altíssima velocidade para aplicações e dashboards, fornecendo subcomando de serving embutido, protocolo de streaming binário gRPC Arrow Flight e exportação sob medida para execução direta no navegador com DuckDB-WASM.

- [ ] **#37** - `feat(server): implementar servidor local de consulta rápida via subcomando cnpydge serve com endpoints Keyset Pagination`
- [ ] **#38** - `feat(flight): implementar endpoint Apache Arrow Flight para streaming binário de alta performance zero-copy`
- [ ] **#39** - `feat(export): gerador de subconjuntos de dados analíticos otimizados para consumo web direto no navegador via DuckDB-WASM`
- [ ] **#40** - `test(server): benchmarks de carga com k6 atestando latência p99 < 50ms sob 500 requisições simultâneas`

**Critérios de Saída da Milestone (Exit Gates):**
1. Subcomando `cnpydge serve` respondendo consultas cadastrais por CNPJ com latência $p95 < 20\text{ms}$.
2. Paginação por cursor Keyset composition sem degradação linear em buscas textuais.
3. Streaming binário Arrow Flight transmitindo registros em zero-copy com throughput $> 1\text{ GB/s}$.
4. Partições otimizadas para DuckDB-WASM permitindo consultas parciais no navegador via HTTP Range Requests.
5. Benchmark de carga empírico com `k6` atestando $p99 < 50\text{ms}$ e zero erros 5xx sob 500 VUs simultâneos.

---

### v0.8.0 - Governança de Dados, Data Contracts & Schema Drift
**Objetivo:** Blindar o ecossistema analítico contra corrupções silenciosas de dados e mudanças arbitrárias de layout da RFB através de validação declarativa de Data Contracts, detecção antecipada de Schema Drift, quarentena de anomalias e emissão de linhagem OpenLineage.

- [ ] **#41** - `feat(governance): validador declarativo de Data Contracts (YAML) com regras de integridade e negócio`
- [ ] **#42** - `feat(governance): motor de detecção proativa de Schema Drift e anomalias de tipos da RFB`
- [ ] **#43** - `feat(governance): mecanismo de quarentena de registros inválidos (Dead Letter Parquet) com métricas de completude`
- [ ] **#44** - `feat(governance): exportação de metadados de linhagem de dados no padrão OpenLineage (Marquez / Collibra)`

**Critérios de Saída da Milestone (Exit Gates):**
1. Motor declarativo de Data Contracts em YAML validando regras semânticas de CNPJ e capital social.
2. Detecção antecipada de Schema Drift inspecionando cabeçalhos CSV antes de processar gigabytes de dados.
3. Isolamento transparente de linhas corrompidas em partição de quarentena (*Dead Letter Parquet*) sem abortar a esteira.
4. Emissão padronizada de eventos de linhagem OpenLineage mapeando inputs WebDAV, transforms e outputs.

---

### v0.9.0 - Alta Concorrência Distribuída, Orquestração e Hardening de Produção
**Objetivo:** Preparar o CNPydge como Release Candidate para operação corporativa de missão crítica, fornecendo operadores nativos para orquestradores (Airflow, Dagster), controle adaptativo de memória sob concorrência multi-tabela, telemetria Prometheus/OTel e endurecimento de segurança rootless.

- [ ] **#45** - `feat(integrations): operadores e hooks nativos para Apache Airflow, Prefect e Dagster`
- [ ] **#46** - `feat(engine): pipeline concorrente multi-tabela com controle dinâmico de backpressure e throttling de memória`
- [ ] **#47** - `feat(observability): exportador nativo de métricas Prometheus (/metrics) e tracing OpenTelemetry (OTLP)`
- [ ] **#48** - `sec(hardening): auditoria de segurança OWASP, execução em contêineres rootless não privilegiados e limites de CPU/RAM`

**Critérios de Saída da Milestone (Exit Gates):**
1. Integrações nativas para Apache Airflow, Prefect e Dagster com repasse de catálogo via metadados.
2. Concorrência adaptativa com throttling de memória comprovando teto configurado (`--max-memory`) sem acionar OOM.
3. Métricas operacionais raspáveis via `/metrics` no formato Prometheus e spans de rastreabilidade OTLP.
4. Auditoria de segurança aprovada: imagem Docker rootless multi-stage, proteção contra Zip-Slip e zero CVEs no SCA.

---

### v1.0.0 - Lançamento Oficial (Production-Ready GA)
**Objetivo:** Disponibilidade geral (General Availability) com congelamento SemVer, distribuição de wheels binárias multiplataforma no PyPI via cibuildwheel, publicação de contêineres oficiais assinados criptograficamente no GHCR e documentação completa Diátaxis.

- [ ] **#16** - `ci(release): configurar matriz cibuildwheel e publicacao automatizada de wheels no PyPI`
- [ ] **#17** - `docs(guides): elaborar especificacoes de integracao para sites analiticos e tutorial de consumo da API`
- [ ] **#18** - `chore(semver): auditoria de contratos de API publica e congelamento SemVer v1.0.0`
- [ ] **#24** - `ci(docker): automatizar build multi-arch e publicacao de imagem oficial no GHCR a cada release`

**Critérios de Saída da Milestone (Exit Gates):**
1. Matriz `cibuildwheel` gerando wheels nativas pré-compiladas para Linux (x86_64, aarch64), macOS (Intel, Apple Silicon) e Windows.
2. Contêiner oficial publicado no GitHub Container Registry (`ghcr.io/arkmedess/cnpydge`) assinado via Sigstore (Cosign) com SBOM CycloneDX.
3. Congelamento formal de contratos de API pública e CLI com políticas de quebra de compatibilidade SemVer 2.0.0.
4. Documentação técnica completa estruturada conforme o framework Diátaxis (Tutoriais, Guias How-To, Referência e Explicação).

---

## Governança e Ciclo de Vida

Para detalhes sobre regras SemVer, critérios de fechamento de milestones e procedimentos de publicação de tags anotadas, consulte a [Política de Versionamento e Governança de Releases](docs/governance/release-and-versioning-policy.md).
