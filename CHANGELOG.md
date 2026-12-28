# Changelog

Todas as alterações notáveis neste projeto serão documentadas neste arquivo.

O formato é baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/),
e este projeto adere ao [Semantic Versioning](https://semver.org/lang/pt-BR/).

## [Unreleased]

### Segurança
- **CPF mascarado em razão social e nome fantasia:** a Receita publica o número completo de milhões de MEIs e empresários individuais. Ele agora sai como `***456789**`. Bases antigas precisam ser refeitas.

### Adicionado
- **`scripts/atualizar_base.sh`:** atualização da base à mão, com teto de memória e CPU e sem agendamento.
- **API HTTP (`cnpydge serve`):** ficha por CNPJ, filtros com paginação, busca por nome e tabelas de códigos, somente leitura. Acompanha a troca de mês sem reiniciar e só aceita conexões de fora com `CNPYDGE_API_KEY`. Extra `cnpydge[server]`.
- **Mudanças entre meses (`cnpydge compare` e rodada mensal):** Parquet com cada campo alterado, valor anterior e novo, e resumo em JSON.
- **Cópia em S3, Cloudflare R2 ou MinIO (`cnpydge upload`, `CNPYDGE_S3_URL`):** envio em partes, retomável, com ponteiro trocado só no fim. Extra `cnpydge[s3]`.
- **Avisos da rodada mensal (`CNPYDGE_ALERT_URL`):** falha em qualquer etapa e base velha.
- **`--drop-parquet` na rodada mensal:** apaga as tabelas em Parquet depois de publicar.
- **Modo `serving` (`--sink-mode serving`):** base enxuta para sites e APIs em servidores pequenos. O banco guarda só a busca de empresas ativas; a ficha completa de qualquer empresa fica em `fichas.bin`, lida em 0,3 ms com `cnpydge.query.open_company_store`. É o padrão de `scripts/run_monthly.py`; `--base physical_tables` mantém o anterior.
- **Rodada mensal em Podman sem root:** arquivos do systemd em `deploy/podman` e guia em `docs/podman.md`.
- **Simulação de uso (`benchmarks/run_usage_simulation.py`):** mostra latência, CPU e disco de cada tipo de consulta.
- **Busca por nome (`cnpydge.query.search_by_name`):** encontra empresas por palavras da razão social ou do nome fantasia, usando a tabela `indice_nomes`, criada a cada carga em `PHYSICAL_TABLES`.
- **Download em 4 conexões na esteira:** a Receita limita a velocidade de cada conexão. Arquivos com menos de 64 MB continuam em uma. Se ela recusar um pedido, o arquivo termina em uma conexão, sem perder o que já veio, e o paralelo volta depois de uma pausa que cresce a cada recusa. Em `download_file`, use `budget` e `expected_size`.
- **Rodada mensal (`scripts/run_monthly.py`):** monta o mês mais recente completo, publica em `dados/atual` somente em caso de sucesso e mantém o mês anterior; exemplo de timer do systemd em `deploy/systemd`.
- **Tabela `estabelecimentos_ativos`** no modo `PHYSICAL_TABLES`, ordenada para filtros por UF e atividade.
- **`cnpydge.query.open_readonly`:** abre a base só para leitura, sem acesso externo, com 512MB e 1 thread.

### Modificado
- **ZIP convertido direto para Parquet:** o CSV não passa mais pelo disco, e o conteúdo é conferido pela soma de verificação do ZIP. O perfil `performance_batch_retain` e extratores próprios continuam extraindo.
- **Rodada mensal exige 35 GB livres**, em vez de 80 GB.

### Corrigido
- **Página de recusa da Receita apagava download parcial:** o firewall dela responde com HTML e código 200 quando há pedidos demais; agora isso é tratado como recusa, com novas tentativas espaçadas.
- **Nenhum download funcionava:** o endereço padrão da Receita saiu do ar e o atual exige autenticação. O padrão agora é o compartilhamento público oficial; `CNPYDGE_WEBDAV_TOKEN` substitui o identificador se ele mudar.
- **Base nova da Receita era ignorada:** o checkpoint reconhecia partições só pelo nome, que se repete todo mês. Agora considera endereço, tamanho e data de modificação; o DuckDB não mistura meses. Checkpoints de versões anteriores são reprocessados uma vez, e um armazenamento de checkpoint próprio precisa implementar `is_current`.
- **Listagens remotas vazias, hostis ou com erro HTTP passavam com 0 partições:** erros HTTP, XML malformado ou fora de `DAV:multistatus`, declarações DTD/entidades expansivas, `href` com `..`, separadores ou caracteres de controle, listagens sem partições de CNPJ e filtros `--tables` que não casam com nenhuma tabela disponível agora falham antes de abrir o sink ou gravar `catalog.json`.
- **Extração e download de ZIP sem barreiras prévias:** o download da esteira e `cnpydge download` passam a exigir assinatura binária `PK`, erros `BadZipFile` saem sem traceback na CLI e o extrator recusa, antes de gravar no disco, ZIPs acima de 5 GiB, vazios, com mais de um membro, membro com caminho/`..`/absoluto, criptografia, CSV declarado acima de 16 GiB, razão de compressão acima de 100:1 ou espaço livre insuficiente.
- **Links simbólicos, checkpoint adulterado e Parquet inválido em retomadas:** links simbólicos em destinos de escrita (`.part`, `.zip`, `.csv.tmp`, `.csv`, `.parquet`, `pipeline_checkpoint.json`/`.tmp`, `catalog.json`/`.tmp` e `cnpj.duckdb`/`.wal`/`.tmp`) são recusados sem seguir nem apagar o alvo, e um `<banco>.tmp` pré-existente não é removido pelo `DuckDbSink`; `pipeline_checkpoint.json` corrompido, com estágios/tipos inválidos ou `parquet_path` fora do diretório de saída é recusado com instrução de recuperação; partições marcadas como concluídas têm presença, integridade de rodapé/`row_groups` e esquema colunar da tabela validados antes do reuso.

## [0.4.0-alpha.2] - 2026-12-22

### Adicionado
- **Benchmark de `DuckDbSink` e consultas (`benchmarks/run_duckdb_query_bench.py`):** mede tempo de carga via `DuckDbSink`, pico de RSS em subprocesso isolado por repetição, tamanho do banco e latência mediana de quatro consultas sobre `estabelecimentos` sintéticos com `cnpj_basico` embaralhado, apagando temporários mesmo em erro ou `Ctrl+C`.
- **Métricas Estruturadas por Etapa e Diagnóstico de Gargalos (`cnpydge.logging`, `cnpydge.pipeline`, `cnpydge.sinks`):**
  - `JsonLogFormatter` e `SensitiveDataFilter` passam a propagar e higienizar recursivamente campos estruturados `extra` sem vazar credenciais ou CPFs.
  - Emissão de duração, bytes, linhas e linhas/s em cada etapa (`download`, `extraction`, `conversion`, `sink_load`, `finalization`) e resumo agregado ao fim da esteira (`pipeline_summary`).
  - Relatório técnico [docs/benchmarks/pontos-fracos.md](docs/benchmarks/pontos-fracos.md) com os números medidos, escopo não coberto e otimizações candidatas priorizadas.
- **Limpeza Segura de Artefatos (`scripts/clean_artifacts.py`):** lista por padrão caches (`pytest`, `ruff`, `mypy`, `__pycache__`), arquivos `.coverage*` e temporários `cnpydge_` com seus tamanhos, apagando apenas sob `--apply` sem seguir links simbólicos e preservando `.venv`, `.git`, `.serena`, dados do usuário e `target/` do Cargo (incluído apenas com `--cargo-target`).

### Modificado
- **`DuckDbSink` em `Mode.PHYSICAL_TABLES`:** junta todas as partições Parquet de cada tabela na `finalize()` e grava ordenado por `cnpj_basico` (ou `codigo` nas tabelas de domínio; sem ordenação quando nenhuma existir), sem índices secundários, aplicando `memory_limit` padrão de `5GB` (configurável no construtor) e diretório de derramamento (`temp_directory`) ao lado do banco removido ao encerrar.

## [0.4.0-alpha.1] - 2026-12-22

### Corrigido
- **DuckDB:** execução parcial (`--max-partitions`) não encolhe mais tabelas já carregadas, e erros do banco deixam de aparecer como traceback na CLI.

### Adicionado
- **Benchmarks do motor:** suíte Criterion (`engine/benches/parser_bench.rs`) e runner `benchmarks/run_low_storage_bench.py`, que mede vazão, compressão, pico de memória e de disco com dados sintéticos, mantendo uma tabela por vez em disco (`--work-dir` escolhe onde).
- **Contrato Abstrato `DataSink` e Conector Analítico `DuckDbSink` (`cnpydge.sinks`):**
  - Interface abstrata `DataSink` (`initialize`, `consume_partition`, `finalize`, `rollback`) para desacoplar destinos analíticos e relacionais da esteira principal.
  - Adaptador `DuckDbSink` com geração automática de `cnpj.duckdb` nos modos `Mode.EXTERNAL_VIEWS` (views SQL sobre as partições Parquet, sem duplicar dados em disco) e `Mode.PHYSICAL_TABLES` (cópia colunar em tabelas físicas, sem índices secundários, que custavam muito em disco e memória).
  - Transação SQL explícita com `rollback()` sem estado parcial em caso de erro, escape seguro para caminhos e identificadores com espaços ou aspas, reexecução idempotente e inclusão automática de partições retomadas por checkpoint sob *Rolling Eviction*.
  - Dependência opcional `cnpydge[duckdb]`, injeção opcional `sink` em `RfbPipelineOrchestrator` e `cnpydge.run_pipeline`, e flags `--sink duckdb` / `--sink-mode` no subcomando `cnpydge run`.

## [0.3.0] - 2026-12-12

### Adicionado
- **Suíte E2E Hermética e Golden Dataset das 10 Tabelas (`tests/e2e/`, `tests/fixtures/synthetic_rfb_dataset/`):**
  - Gerador determinístico e 10 arquivos `.zip` versionados cobrindo todas as entidades da RFB (`Empresas`, `Estabelecimentos`, `Socios`, `Simples`, `Cnaes`, `Motivos`, `Municipios`, `Naturezas`, `Paises` e `Qualificacoes`) com casos de borda (CNPJ alfanumérico, zeros à esquerda, vírgula decimal, acentuação UTF-8 e nulos).
  - Servidor WebDAV local hermético validando ponta a ponta `cnpydge run`, extração e conversão Rust, emissão e checksums de `catalog.json`, conformidade estrita de schema Apache Arrow via `pyarrow`, `cnpydge inspect --verify-checksums`, limpeza de temporários e reexecução idempotente em menos de 2s.
- **Resiliência de Rede e Validação de Payloads da RFB (`cnpydge.network.resilience`):**
  - Política imutável `RetryPolicy` com backoff exponencial por *Decorrelated Jitter*, teto configurável (`max_delay_seconds`) e respeito automático ao cabeçalho `Retry-After` para falhas HTTP transitórias (`408`, `429`, `500`, `502`, `503`, `504`) e erros de transporte.
  - Integração de retentativas automáticas no `WebDavCrawler` (`PROPFIND`) e em `download_file` / `download_files_concurrently`, com falha imediata para erros não recuperáveis (`401`, `403`, `404`).
  - Validador de integridade `validate_downloaded_payload` e exceção `NetworkPayloadError` protegendo contra payloads vazios, páginas HTML/XML de manutenção servidas com HTTP `200 OK`, verificação opcional de assinatura binária ZIP (`PK`) e retomada automática via HTTP `Range` quando há truncamento no meio do stream (ou reset limpo em `416 Range Not Satisfiable`).
- **Interface de Linha de Comando Unificada (`cnpydge.cli`):**
  - Aplicação baseada em Typer e Rich com entrypoint de console `cnpydge` (`[project.scripts]`) e compatibilidade com `python -m cnpydge`.
  - Subcomandos completos: `run`, `convert`, `download`, `catalog` e `inspect` (incluindo verificação de integridade `--verify-checksums`).
  - Renderização dual (`--format rich` ou `--format json` em `stdout`), suporte a `NO_COLOR`/`--no-color`, `--log-format json` isolado em `stderr` e interceptação graciosa de `SIGINT`/`SIGTERM` com limpeza de temporários e exit code `130`.
  - Suíte TDD dedicada em `tests/test_cli.py` consolidando a cobertura de CLI, exit codes e canais `stdout`/`stderr`.
- **Manifesto Formal de Catálogo (`cnpydge.catalog` / `catalog.json`):**
  - Modelos imutáveis `DataCatalogManifest`, `CatalogTableSummary` e `CatalogPartitionEntry` para autodescrição analítica das partições Parquet geradas (schema v1.0).
  - Funções `build_catalog_manifest` e `write_catalog_manifest` com cálculo de `SHA-256` em streaming (blocos de 1 MB) e persistência atômica via `.tmp`.
  - Geração automática de `catalog.json` ao final de `RfbPipelineOrchestrator.run_pipeline` e preservação de métricas (`rows_converted` e `parquet_path`) no `JsonCheckpointManifestStore` em retomadas idempotentes.
- **Padronização de Contêineres e Execução Isolada (`Dockerfile` e `docker-compose.yml`):**
  - Imagem multi-stage otimizada com BuildKit cache mounts para Cargo e Maturin, reduzindo drasticamente o tempo de compilações subsequentes.
  - Runtime de produção seguro com usuário não-root `appuser` (UID 10001), volume `/app/data` e `HEALTHCHECK` nativo.
  - Orquestração local simplificada via `docker-compose.yml` parametrizável via `.env.example` com limites de contenção de CPU e memória RAM.
  - Arquivo `.dockerignore` protegendo o contexto de build contra caches, dados locais e metadados `.git`.
- **Ponto de Entrada Canônico de Terminal (`cnpydge.__main__`):**
  - Módulo executável permitindo `python -m cnpydge --version` e `python -m cnpydge run --output-dir <dir>` com separação de canais `stdout`/`stderr`, exit codes padronizados e testes unitários em `tests/test_main.py`.
- **Governança de Versões e Ciclo de Releases:**
  - Formalização do documento [docs/governance/release-and-versioning-policy.md](docs/governance/release-and-versioning-policy.md) com critérios SemVer, histórico auditado de commits e esteira de release gates.
- **Smoke Test de Docker Condicionado a Diff no CI (`.github/workflows/ci.yml`):**
  - Teste de compilação da imagem Docker executado economicamente via `dorny/paths-filter@v3` apenas sob alterações no motor Rust ou manifests de contêiner.
- **Desacoplamento Arquitetural SOLID e Inversão de Dependência:**
  - `RfbTableRegistry`: Catálogo centralizado de metadados, layouts e padrões de arquivos da RFB (com suporte a `Qualificacoes.zip`).
  - `PartitionDiscoveryProvider`: Protocolo abstrato para descoberta e enumeração de partições de dados públicos.
  - `WebDavPartitionDiscoveryProvider`: Provedor desacoplado de descoberta WebDAV.
  - Inversão de dependência em `RfbPipelineOrchestrator`, aceitando provedores customizados via construtor (DIP/LSP).
- **Descentralização Colunar e Descritores Modulares no Motor Nativo:**
  - Trait polimórfica `TableDescriptor` (`name`, `schema`, `build_batch`), permitindo extensão sem modificar o conversor central (OCP).
  - Descritores modulares dedicados: `EmpresaDescriptor`, `SocioDescriptor`, `EstabelecimentoDescriptor`, `SimplesDescriptor` e `DominioDescriptor<T>`.
  - Resolução unificada via `TableKind::descriptor(&self)`, reduzindo `converter.rs` de >760 para 321 linhas focadas estritamente no pipeline streaming.
  - Registro formal do [ADR-0007: Desacoplamento Arquitetural SOLID e Descritores Colunares Modulares](docs/adr/0007-desacoplamento-solid-e-descritores-colunares.md).
- **Sanitização Ativa de Logs e Observabilidade (`cnpydge.logging`):**
  - Filtro `SensitiveDataFilter` para mascaramento automático de credenciais em URLs, tokens Bearer, senhas e CPFs.
  - Formatador `IsoUtcFormatter` com timestamps em UTC estrito no padrão RFC 3339 / ISO 8601.
  - Formatador `JsonLogFormatter` para exportação de eventos em JSON estruturado para observabilidade.
  - Inicialização idempotente e thread-safe de logging via `setup_logging()`.
- **Prevenção Rigorosa de Bugs na Suíte de Testes:**
  - Verificação de integridade colunar validando *magic bytes* `PAR1` nos arquivos Parquet gerados.
  - Testes de segurança contra ataques de extração (*Zip Slip*) e arquivos compactados truncados/corrompidos.
  - Cenários de falhas de rede WebDAV, tamanhos não-numéricos no XML e fallback para raiz.

### Modificado
- **Refatoração Pragmática & Redução de Complexidade:**
  - `WebDavCrawler`: Unificação de consulta WebDAV entre `list_files_by_period` e `catalog`, eliminando duplicação de requisições `PROPFIND` e adotando filtro em passada única.
  - `downloader`: Decomposição de `download_file` com funções auxiliares puras e *guard clauses*, reduzindo complexidade ciclomática de 12 para 3.
  - `disk_cleanup_policy`: Centralização de descarte atômico via `path.unlink(missing_ok=True)` eliminando checagens TOCTOU manuais.
- **Otimizações no Motor Nativo Rust (`cnpydge-core`):**
  - `parse_capital` em `empresa.rs`: Conversão monetária *in-place* com buffer de pilha (`[0u8; 32]`), garantindo **zero-allocation** no heap para as ~60 milhões de linhas de empresas da RFB.
  - `split_two_fields` em `dominio.rs`: Adoção dos métodos idiomáticos `strip_suffix` e `iter().position(...)`.
  - `converter.rs`: Unificação de tabelas de domínio (`u32` e `u16`) via macro declarativa `build_dominio_batch!`.
  - `split_csv_line` em `util.rs`: Divisão atômica e *zero-copy* de linhas CSV via *const generics*, eliminando laços manuais e duplicação em `empresa.rs`, `socio.rs`, `estabelecimento.rs` e `simples.rs`.
  - `main.py`: Parametrização declarativa dos casos de demonstração via `DEMO_CASES`, eliminando blocos repetidos de teste.
- **Documentação e Usabilidade (`README.md`):**
  - Reestruturação separando com clareza os modos de uso (CLI via `python -m cnpydge`, Docker & Docker Compose e uso programático em Python).
  - Unificação do bloco de testes e qualidade sem notas legadas de runtime e atualização da topologia do repositório.

### Corrigido
- **Compatibilidade com Dados Reais da RFB e Consumo de Memória (`engine`):**
  - Suporte automático a texto em `ISO-8859-1` e `Windows-1252` via `decode_str`, mantendo caminho rápido *zero-allocation* para ASCII/UTF-8 válido e preservando registros acentuados das tabelas da Receita Federal.
  - Preservação da última linha de CSVs sem `\n` final nos descritores de `Empresas`, `Sócios`, `Estabelecimentos` e `Simples`.
  - Gravação Parquet em janelas limitadas de memória (`to_parquet_windowed`, janelas de `num_threads × 8 MB`), evitando acúmulo de todos os `RecordBatch`es em RAM antes da escrita.

## [0.2.0] - 2026-09-30

### Adicionado
- **Esteira Unitária com Descarte Imediato (`Rolling Eviction`):** Módulo `cnpydge.pipeline` e orquestrador `RfbPipelineOrchestrator` implementando o ciclo de vida completo de descoberta remota, download, extração atômica, conversão nativa e expurgo pontual.
- **Redução Drástica de Armazenamento:** Redução da exigência de disco temporário de ~70 GB para ~2 a 3 GB no pico operacional (apenas 1 partição por vez).
- **Perfis de Retenção Configuráveis (`DiskRetentionProfile`):**
  - `BALANCED_ROLLING_EVICTION` (Padrão): Expurga o `.zip` logo após a extração e o `.csv` após a escrita do Parquet.
  - `PERFORMANCE_BATCH_RETAIN`: Preserva intermediários para execução de alto rendimento em instâncias com storage abundante.
  - `ARCHIVAL_PERMANENT_ZIP`: Preserva os arquivos `.zip` originais da Receita Federal para histórico e auditoria.
- **Manifesto de Checkpoints Idempotente (`JsonCheckpointManifestStore`):** Rastreabilidade atômica dos estágios operacionais (`PENDING_DOWNLOAD`, `DOWNLOAD_COMPLETED`, `EXTRACTION_COMPLETED`, `CONVERSION_COMPLETED`, `PROCESSING_FAILED`) viabilizando retentativas sem reprocessamento.
- **Extração Atômica e Segura (`StandardZipArchiveExtractor`):** Descompressão em streaming direto para arquivo `.csv` intermediário, prevenindo corrupção e artefatos parciais.
- **Descoberta WebDAV Automatizada (`WebDavCrawler.catalog`):** Método de consulta de alto nível com identificação cronológica automática do período mais recente da RFB e suporte a padrões glob.
- **Função Pública de Ingestão (`cnpydge.run_pipeline`):** Ponto de entrada amigável na API Python para execução da esteira completa com filtros de tabela e limites de partição.
- **Decisão Arquitetural Formalizada:** Registro formal do [ADR-0006: Ingestão por Esteira Unitária e Perfis de Armazenamento](docs/adr/0006-esteira-unitaria-rolling-eviction.md).

## [0.1.0] - 2026-09-20

### Adicionado
- **Motor Nativo em Rust (`engine`):** Extensão compilada via PyO3/maturin para parsing e conversão colunar em Apache Parquet com liberação explícita de GIL (`py.allow_threads`).
- **I/O de Alta Performance:** Leitor mapeado em memória virtual (`memmap2`) com particionamento zero-copy de fatias contíguas alinhadas a quebras de linha (`\n`).
- **Suporte às 10 Tabelas da RFB:** Conversor dedicado para `Empresas`, `Sócios`, `Estabelecimentos`, `Simples Nacional/MEI`, `CNAEs`, `Motivos`, `Municípios`, `Naturezas`, `Países` e `Qualificações`.
- **Suporte a CNPJ Alfanumérico:** Validação estrita preservando compatibilidade com o novo formato de identificação da Receita Federal.
- **Tipagem Analítica Compacta:** Coerção de datas para `UInt32` (`YYYYMMDD`), valores monetários para `Float64` e códigos de tabelas auxiliares para `UInt8`/`UInt16`/`UInt32` com compressão Snappy.
- **Descoberta WebDAV (`WebDavCrawler`):** Consulta recursiva via HTTP `PROPFIND` com tolerância a múltiplos namespaces XML e identificação cronológica de períodos.
- **Download Concorrente e Resumable (`downloader`):** Streaming HTTP em blocos de 1 MB, escrita atômica em arquivos parciais `.part` e suporte a retomada via cabeçalho `Range`.
- **Base Documental de Arquitetura:**
  - 5 Registros de Decisão Arquitetural (ADRs de 0001 a 0005 no formato Nygard).
  - Especificação de arquitetura, fluxo de dados e diagramas visuais em `docs/architecture/`.
  - Catálogo formal de esquemas colunares Arrow em `docs/architecture/schemas.md`.
  - Documentação local de módulos em `engine/README.md` e `orchestrator/README.md`.

