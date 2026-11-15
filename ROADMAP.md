# Roadmap de Engenharia do CNPydge

Documento orientador de capacidades técnicas, evolução arquitetural e governança de releases SemVer do **CNPydge**.

> **Nota de Governança (Horizontes Densos na Fase `0.y.z`):**
> Durante a fase pré-v1.0, o projeto opera por **Horizontes Densos de Maturidade** — e não por sprints curtas de 4 issues ou escada decimal rígida até `0.9`. Cada versão `0.y.0` representa um salto funcional completo e coeso de produto, enquanto melhorias contínuas, correções e refatorações intermediárias fluem na linha ativa ou via `PATCH` (`0.y.z`) sem burocracia de milestone.

---

## 🎯 Visão Executiva & Régua de Maturidade SemVer

```text
v0.1.0 (Fundação & Motor Rust Zero-Copy)
  └──► v0.2.0 (Esteira Unitária & Rolling Eviction)
        └──► v0.3.0 (Consolidação Operacional, CLI, Resiliência & Sinks Analíticos)
              └──► v0.4.0 (Inteligência Temporal CDC/SCD-2 & Governança / Data Contracts)
                    └──► v0.5.0 (Lakehouse ACID, Serving Layer & Orquestração Distribuída)
                          └──► v1.0.0 (GA / Produção)
```

| Milestone | Foco Principal | Status | Marco |
| :--- | :--- | :--- | :--- |
| **[v0.1.0 - Setup & Fundação](#v010---setup--fundação)** | Motor Rust (`_core`), `mmap` zero-copy, suporte às 10 tabelas da RFB e crawler WebDAV. | ✅ Concluído | 2026-09-20 |
| **[v0.2.0 - Pipeline Integrado & Esteira Unitária](#v020---pipeline-integrado--esteira-unitária)** | Ingestão unitária sequencial, *rolling eviction* (~2-3 GB disco no pico) e checkpoints JSON. | ✅ Concluído | 2026-10-03 |
| **[v0.3.0 - Consolidação Operacional, CLI, Resiliência & Sinks Analíticos](#v030---consolidação-operacional-cli-resiliência--sinks-analíticos)** | Desacoplamento SOLID, catálogo `catalog.json`, CLI Typer, resiliência HTTP/RFB, E2E, Sinks analíticos (DuckDB, PostgreSQL COPY, S3) e profiling em larga escala (>50M registros). | 🚧 Em Andamento | 2026-Q4 |
| **[v0.4.0 - Inteligência Temporal (CDC / SCD-2) & Governança de Dados (Data Contracts)](#v040---inteligência-temporal-cdc--scd-2--governança-de-dados-data-contracts)** | Comparador diferencial em Rust/Polars, deltas CDC, auditoria temporal SCD-2, Data Contracts YAML, Schema Drift, quarentena e OpenLineage. | 📋 Planejado | 2027-Q1 |
| **[v0.5.0 - Ecossistema Lakehouse, Camada de Serving & Orquestração Distribuída](#v050---ecossistema-lakehouse-camada-de-serving--orquestração-distribuída)** | Iceberg v2 e Delta Lake ACID, Z-Ordering, `cnpydge serve` + Arrow Flight + DuckDB-WASM, operadores Airflow/Dagster/Prefect, backpressure, Prometheus/OTel e hardening rootless. | 📋 Planejado | 2027-Q2 |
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

---

### v0.3.0 - Consolidação Operacional, CLI, Resiliência & Sinks Analíticos
**Objetivo:** Entregar o CNPydge como ferramenta operacional completa de linha de comando e biblioteca extensível — unificando desacoplamento arquitetural SOLID, observabilidade segura, manifesto `catalog.json`, CLI Typer, tolerância a falhas da RFB, validação E2E hermética e conectores analíticos de alta vazão validados em escala real (>50 milhões de registros).

#### Bloco 1 — Desacoplamento SOLID, Observabilidade e Contêineres (Concluído)
- [x] **#22** - `feat(logging): telemetria estruturada, formatação RFC 3339 e sanitização ativa de segredos`
- [x] **#23** - `refactor(solid): desacoplamento arquitetural e descritores colunares modulares (ADR-0007)`
- [x] **#8** - `refactor(orchestrator): reorganizar modulos em api, network e catalog mantendo fachada publica`
- [x] **Infra** - `feat(infra): padronizar instalacao via docker multi-stage rootless e entrypoint canonico`

#### Bloco 2 — Catálogo Analítico, CLI Unificada e Resiliência Operacional (Em Andamento)
- [x] **#9** - `feat(catalog): implementar manifesto formal de dados (catalog.json) como contrato analítico de entrega`
- [x] **#10** - `feat(cli): implementar interface de terminal unificada com subcomandos, renderização dual e suíte de testes tdd` *(consolidando #11)*
- [ ] **#27** - `feat(network): implementar resiliência com retries exponenciais, decorrelated jitter e validação de payloads da RFB`
- [ ] **#28** - `test(e2e): suite de integração ponta a ponta com golden dataset sintético das 10 tabelas da RFB`

#### Bloco 3 — Sinks Analíticos de Alta Vazão e Profiling Empírico em Larga Escala
- [ ] **#12** - `feat(sinks): implementar contrato abstrato DataSink (SPI) e conector analítico para DuckDB`
- [ ] **#13** - `feat(sinks): implementar conector relacional de alta vazão para PostgreSQL via streaming COPY binário`
- [ ] **#14** - `feat(sinks): implementar conector de nuvem para Object Storage (S3 / Cloudflare R2 / MinIO) com particionamento Hive`
- [ ] **#15** - `perf(profiling): ensaio de estresse com base real completa da RFB (>50M registros) e validação empírica de SLAs`

**Critérios de Saída da Milestone (Exit Gates):**
1. 100% das fatias ativas dos Blocos 1, 2 e 3 concluídas com status checks verdes (`pytest --cov=cnpydge` $\ge 90\%$, `ruff`, `zuban`/`mypy`, `cargo test`, `clippy`, `rustfmt`).
2. CLI validada em modos interativo (Rich) e headless (`--format json`, pipes unix, `NO_COLOR`) com interceptação graciosa de `SIGINT`/`SIGTERM` (exit code `130`).
3. Resiliência de rede atestada contra falhas `503`/`429`, truncamentos parciais (retomada HTTP `Range`) e anomalias HTML/ZIP de payloads da RFB, além de suíte E2E com Golden Dataset das 10 tabelas em $\le 10\text{s}$ no CI.
4. Contrato abstrato `DataSink` (SPI) selado com conectores DuckDB (zero-copy views), PostgreSQL (streaming `COPY` binário $> 30.000\text{ reg/s}$ em Testcontainers) e Object Storage S3/R2/MinIO (Hive multipart streaming).
5. Ensaio de estresse empírico com base real da RFB (>50M registros) atestando os SLAs: pico de disco $\le 3.0\text{ GB}$, pico de RAM $\le 1.5\text{ GB}$ e throughput sustentado $> 150.000\text{ reg/s}$.

---

### v0.4.0 - Inteligência Temporal (CDC / SCD-2) & Governança de Dados (Data Contracts)
**Objetivo:** Eliminar o reprocessamento mensal integral da RFB via comparação diferencial entre snapshots (CDC e SCD Tipo 2) e blindar o ecossistema analítico contra corrupção silenciosa ou mudanças arbitrárias de layout com Data Contracts declarativos, detecção proativa de Schema Drift, quarentena e linhagem OpenLineage.

#### Bloco 1 — Ingestão Diferencial, CDC & Versionamento Temporal
- [ ] **#29** - `feat(diff): motor de comparação diferencial de snapshots em Rust/Polars baseado em hash e chaves de negócio`
- [ ] **#30** - `feat(cdc): geração de partições de delta CDC e trilha de auditoria temporal (SCD Tipo 2)`
- [ ] **#31** - `feat(catalog): expansão do catalog.json para manifesto de linhagem e diffs temporais entre snapshots`
- [ ] **#32** - `test(diff): suíte de testes de regressão temporal e propriedades de conservação com Property-Based Testing`

#### Bloco 2 — Governança de Dados, Data Contracts & Schema Drift
- [ ] **#41** - `feat(governance): validador declarativo de Data Contracts (YAML) com regras de integridade e negócio`
- [ ] **#42** - `feat(governance): motor de detecção proativa de Schema Drift e anomalias de tipos da RFB`
- [ ] **#43** - `feat(governance): mecanismo de quarentena de registros inválidos (Dead Letter Parquet) com métricas de completude`
- [ ] **#44** - `feat(governance): exportação de metadados de linhagem de dados no padrão OpenLineage (Marquez / Collibra)`

**Critérios de Saída da Milestone (Exit Gates):**
1. Comparador diferencial em Rust processando 50 milhões de linhas em menos de 3 minutos via hashing colunar, com invariantes de conservação provadas via `hypothesis`.
2. Partições de delta CDC emitidas com metadados SCD-2 completos (`_change_type`, `_valid_from`, `_valid_to`, `_is_current`) e seção `temporal_diff` no schema v2 do `catalog.json`.
3. Validador de Data Contracts em YAML, detecção antecipada de Schema Drift em cabeçalhos CSV e quarentena em *Dead Letter Parquet* sem abortar a esteira.
4. Emissão padronizada de eventos de linhagem OpenLineage mapeando inputs WebDAV, transforms e outputs.

---

### v0.5.0 - Ecossistema Lakehouse, Camada de Serving & Orquestração Distribuída
**Objetivo:** Elevar o CNPydge ao padrão corporativo completo de Data Lakehouse transacional (Apache Iceberg v2 e Delta Lake), camada de consulta instantânea (`cnpydge serve`, Arrow Flight, DuckDB-WASM) e operação em produção crítica com orquestradores modernos, controle adaptativo de memória, telemetria Prometheus/OTel e hardening de segurança.

#### Bloco 1 — Lakehouse Transacional (Apache Iceberg & Delta Lake)
- [ ] **#33** - `feat(lakehouse): implementar conector IcebergSink para tabelas Apache Iceberg v2 com PyIceberg`
- [ ] **#34** - `feat(lakehouse): implementar conector DeltaSink com suporte a transações ACID e time-travel nativo em Rust`
- [ ] **#35** - `feat(lakehouse): suporte a operações de manutenção Z-Order e Compaction para co-locação de dados`
- [ ] **#36** - `test(lakehouse): testes de concorrência transacional, time-travel queries e rollback com Testcontainers MinIO`

#### Bloco 2 — Camada de Consulta (Serving Layer), Arrow Flight & DuckDB-WASM
- [ ] **#37** - `feat(server): implementar servidor local de consulta rápida via subcomando cnpydge serve com endpoints Keyset Pagination`
- [ ] **#38** - `feat(flight): implementar endpoint Apache Arrow Flight para streaming binário de alta performance zero-copy`
- [ ] **#39** - `feat(export): gerador de subconjuntos de dados analíticos otimizados para consumo web direto no navegador via DuckDB-WASM`
- [ ] **#40** - `test(server): benchmarks de carga com k6 atestando latência p99 < 50ms sob 500 requisições simultâneas`

#### Bloco 3 — Concorrência Adaptativa, Orquestração & Hardening de Produção
- [ ] **#45** - `feat(integrations): operadores e hooks nativos para Apache Airflow, Prefect e Dagster`
- [ ] **#46** - `feat(engine): pipeline concorrente multi-tabela com controle dinâmico de backpressure e throttling de memória`
- [ ] **#47** - `feat(observability): exportador nativo de métricas Prometheus (/metrics) e tracing OpenTelemetry (OTLP)`
- [ ] **#48** - `sec(hardening): auditoria de segurança OWASP, execução em contêineres rootless não privilegiados e limites de CPU/RAM`

**Critérios de Saída da Milestone (Exit Gates):**
1. Tabelas Iceberg v2 e Delta Lake (`delta-rs`) com commits ACID, time-travel (`VERSION AS OF`), controle OCC em MinIO e compactação Z-Order reduzindo varredura em > 60%.
2. `cnpydge serve` com Keyset Pagination ($p95 < 20\text{ms}$, $p99 < 50\text{ms}$ sob 500 VUs no `k6`), streaming Arrow Flight $> 1\text{ GB/s}$ e partições otimizadas para DuckDB-WASM via HTTP Range.
3. Operadores nativos para Airflow, Prefect e Dagster, throttling dinâmico sob `--max-memory`, métricas `/metrics` + OTLP e auditoria de segurança rootless com zero CVEs no SCA.

---

### v1.0.0 - Lançamento Oficial (Production-Ready GA)
**Objetivo:** Disponibilidade geral (General Availability) com congelamento SemVer, distribuição de wheels binárias multiplataforma no PyPI via `cibuildwheel`, publicação de contêineres oficiais assinados criptograficamente no GHCR e documentação completa Diátaxis.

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

Para detalhes sobre regras SemVer, diretrizes de ciclos densos, critérios de fechamento de milestones e procedimentos de publicação de tags anotadas, consulte a [Política de Versionamento e Governança de Releases](docs/governance/release-and-versioning-policy.md).
