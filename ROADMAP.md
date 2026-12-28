# Roadmap de Engenharia do CNPydge

Documento orientador de capacidades técnicas, evolução arquitetural e governança de releases SemVer do **CNPydge**.

> **Nota de Governança (Horizontes Densos na Fase `0.y.z`):**
> Durante a fase pré-v1.0, o projeto opera por **Horizontes Densos de Maturidade** — e não por sprints curtas de 4 issues ou escada decimal rígida até `0.9`. Cada versão `0.y.0` representa um salto funcional completo e coeso de produto, enquanto melhorias contínuas, correções e refatorações intermediárias fluem na linha ativa ou via `PATCH` (`0.y.z`) sem burocracia de milestone.

---

## 🎯 Visão Executiva & Régua de Maturidade SemVer

```text
v0.1.0 (Fundação & Motor Rust Zero-Copy)
  └──► v0.2.0 (Esteira Unitária & Rolling Eviction)
        └──► v0.3.0 (Consolidação Operacional, CLI, Catálogo, Resiliência & E2E)
              └──► v0.4.0 (Sinks Analíticos, Profiling RFB >50M, CDC/SCD-2 & Governança)
                    └──► v0.5.0 (Lakehouse ACID, Serving Layer & Orquestração Distribuída)
                          └──► v1.0.0 (GA / Produção)
```

| Milestone | Foco Principal | Status | Marco |
| :--- | :--- | :--- | :--- |
| **[v0.1.0 - Setup & Fundação](#v010---setup--fundação)** | Motor Rust (`_core`), `mmap` zero-copy, suporte às 10 tabelas da RFB e crawler WebDAV. | ✅ Concluído | 2026-09-20 |
| **[v0.2.0 - Pipeline Integrado & Esteira Unitária](#v020---pipeline-integrado--esteira-unitária)** | Ingestão unitária sequencial, *rolling eviction* (~2-3 GB disco no pico) e checkpoints JSON. | ✅ Concluído | 2026-10-03 |
| **[v0.3.0 - Consolidação Operacional, CLI, Catálogo, Resiliência & E2E](#v030---consolidação-operacional-cli-catálogo-resiliência--e2e)** | Desacoplamento SOLID, observabilidade, Docker rootless, catálogo `catalog.json`, CLI Typer, resiliência HTTP/RFB e suíte E2E com Golden Dataset das 10 tabelas. | ✅ Concluído | 2026-12-12 |
| **[v0.4.0 - Sinks Analíticos, Profiling RFB, CDC/SCD-2 & Governança](#v040---sinks-analíticos-profiling-rfb-cdcscd-2--governança)** | Contrato `DataSink` (DuckDB, PostgreSQL COPY, S3/R2/MinIO), profiling >50M registros RFB, comparador CDC/SCD-2, Data Contracts YAML, Schema Drift e OpenLineage. | 📋 Planejado | 2027-Q1 |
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

### v0.3.0 - Consolidação Operacional, CLI, Catálogo, Resiliência & E2E
**Objetivo:** Entregar o CNPydge como ferramenta operacional completa de linha de comando e biblioteca extensível — unificando desacoplamento arquitetural SOLID, observabilidade segura, contêiner rootless, manifesto `catalog.json`, CLI Typer, tolerância a falhas da RFB e validação E2E hermética das 10 tabelas.

#### Bloco 1 — Desacoplamento SOLID, Observabilidade e Contêineres (Concluído)
- [x] **#22** - `feat(logging): telemetria estruturada, formatação RFC 3339 e sanitização ativa de segredos`
- [x] **#23** - `refactor(solid): desacoplamento arquitetural e descritores colunares modulares (ADR-0007)`
- [x] **#8** - `refactor(orchestrator): reorganizar modulos em api, network e catalog mantendo fachada publica`
- [x] **Infra** - `feat(infra): padronizar instalacao via docker multi-stage rootless e entrypoint canonico`

#### Bloco 2 — Catálogo Analítico, CLI Unificada, Resiliência & E2E (Concluído)
- [x] **#9** - `feat(catalog): implementar manifesto formal de dados (catalog.json) como contrato analítico de entrega`
- [x] **#10** - `feat(cli): implementar interface de terminal unificada com subcomandos, renderização dual e suíte de testes tdd` *(consolidando #11)*
- [x] **#27** - `feat(network): implementar resiliência com retries exponenciais, decorrelated jitter e validação de payloads da RFB`
- [x] **#28** - `test(e2e): suite de integração ponta a ponta com golden dataset sintético das 10 tabelas da RFB`

**Critérios de Saída da Milestone (Exit Gates):**
1. 100% das fatias ativas dos Blocos 1 e 2 concluídas com status checks verdes (`pytest --cov=cnpydge` $\ge 90\%$, `ruff`, `cargo test`, `clippy`, `rustfmt`).
2. CLI validada em modos interativo (Rich) e headless (`--format json`, pipes unix, `NO_COLOR`) com interceptação graciosa de `SIGINT`/`SIGTERM` (exit code `130`).
3. Resiliência de rede atestada contra falhas `503`/`429`, truncamentos parciais (retomada HTTP `Range`) e anomalias HTML/ZIP de payloads da RFB, além de suíte E2E hermética com Golden Dataset das 10 tabelas em $\le 10\text{s}$ no CI.

---

### v0.4.0 - Sinks Analíticos, Profiling RFB, CDC/SCD-2 & Governança
**Objetivo:** Expandir a entrega analítica com conectores de alta vazão (`DataSink` SPI para DuckDB, PostgreSQL e Object Storage), validar empiricamente a base real completa da RFB (>50M registros), eliminar o reprocessamento mensal integral via comparação diferencial (CDC e SCD Tipo 2) e blindar o ecossistema com Data Contracts, detecção de Schema Drift, quarentena e linhagem OpenLineage.

#### Bloco 1 — Sinks Analíticos de Alta Vazão & Profiling Empírico em Larga Escala
- [x] **#12** - `feat(sinks): implementar contrato abstrato DataSink (SPI) e conector analítico para DuckDB`
- [ ] **#13** - `feat(sinks): implementar conector relacional de alta vazão para PostgreSQL via streaming COPY binário`
- [ ] **#14** - `feat(sinks): implementar conector de nuvem para Object Storage (S3 / Cloudflare R2 / MinIO) com particionamento Hive`
- [ ] **#15** - `perf(profiling): ensaio de estresse com base real completa da RFB (>50M registros) e validação empírica de SLAs`
- [ ] **#52** - Avisar quando a rodada mensal falhar ou a base ficar velha
- [ ] **#53** - Medir a rodada mensal e as consultas em uma VPS alugada

#### Bloco 2 — Ingestão Diferencial, CDC & Versionamento Temporal
- [ ] **#29** - `feat(diff): motor de comparação diferencial de snapshots em Rust/Polars baseado em hash e chaves de negócio`
- [ ] **#30** - `feat(cdc): geração de partições de delta CDC e trilha de auditoria temporal (SCD Tipo 2)`
- [ ] **#31** - `feat(catalog): expansão do catalog.json para manifesto de linhagem e diffs temporais entre snapshots`
- [ ] **#32** - `test(diff): suíte de testes de regressão temporal e propriedades de conservação com Property-Based Testing`

#### Bloco 3 — Governança de Dados, Data Contracts & Schema Drift
- [ ] **#41** - `feat(governance): validador declarativo de Data Contracts (YAML) com regras de integridade e negócio`
- [ ] **#42** - `feat(governance): motor de detecção proativa de Schema Drift e anomalias de tipos da RFB`
- [ ] **#43** - `feat(governance): mecanismo de quarentena de registros inválidos (Dead Letter Parquet) com métricas de completude`
- [ ] **#44** - `feat(governance): exportação de metadados de linhagem de dados no padrão OpenLineage (Marquez / Collibra)`

**Critérios de Saída da Milestone (Exit Gates):**
1. Contrato abstrato `DataSink` (SPI) selado com conectores DuckDB (zero-copy views), PostgreSQL (streaming `COPY` binário $> 30.000\text{ reg/s}$ em Testcontainers) e Object Storage S3/R2/MinIO (Hive multipart streaming).
2. Ensaio de estresse empírico com base real da RFB (>50M registros) atestando os SLAs: pico de disco $\le 3.0\text{ GB}$, pico de RAM $\le 1.5\text{ GB}$ e throughput sustentado $> 150.000\text{ reg/s}$.
3. Comparador diferencial em Rust processando 50 milhões de linhas em menos de 3 minutos via hashing colunar, com invariantes de conservação provadas via `hypothesis`.
4. Partições de delta CDC emitidas com metadados SCD-2 completos (`_change_type`, `_valid_from`, `_valid_to`, `_is_current`) e seção `temporal_diff` no schema v2 do `catalog.json`.
5. Validador de Data Contracts em YAML, detecção antecipada de Schema Drift em cabeçalhos CSV, quarentena em *Dead Letter Parquet* sem abortar a esteira e emissão de eventos OpenLineage.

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
