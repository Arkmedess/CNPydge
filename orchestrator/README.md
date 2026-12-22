# Pacote de Orquestração CNPydge (`orchestrator`)

Camada de automação e interface pública de alto nível em Python (>= 3.13) para ingestão, download concorrente e conversão da base pública de CNPJs da Receita Federal.

## 1. Propósito
O pacote `cnpydge` orquestra a esteira completa de ingestão de dados: cataloga recursivamente os arquivos disponibilizados pela Receita Federal via WebDAV, gerencia downloads concorrentes com retomada e invoca o motor nativo em Rust com métricas de desempenho e diagnóstico estruturado.

## 2. Contrato Público & Assinaturas

### A. Conversão de Dados (`cnpydge.to_parquet`)
```python
def to_parquet(
    src: str | Path,
    dst: str | Path,
    kind: TableKindStr | str | None = None,
) -> int: ...
```
- Valida a existência do arquivo fonte e se o identificador da tabela pertence às 10 entidades suportadas.
- Cria os diretórios de destino automaticamente (`mkdir(parents=True)`).
- Mede o tempo de processamento e emite logs estruturados com throughput em `linhas/s` e `MB/s`.

### B. Descoberta WebDAV (`cnpydge.network.WebDavCrawler`)
```python
class WebDavCrawler:
    def __init__(
        self,
        base_url: str | None = None,
        token: str | None = None,
        client: httpx.Client | None = None,
        retry_policy: RetryPolicy | None = None,
    ): ...
    def catalog(self, base_url: str, pattern: str = "*.zip") -> list[RemoteFileMetadata]: ...
```
- Disponível canonicamente em `cnpydge.network` (com alias retrocompatível em `cnpydge.crawler`).
- Realiza requisições `PROPFIND` com parsing tolerante a múltiplos namespaces XML e retentativas automáticas via `RetryPolicy`.
- Retorna instâncias imutáveis de `RemoteFileMetadata` contendo nome, URL direta, tamanho em bytes e data da última modificação.

### C. Download em Streaming Concorrente & Resiliência (`cnpydge.network.downloader` / `resilience`)
- Disponível canonicamente em `cnpydge.network` (com alias retrocompatível em `cnpydge.downloader`).
- `download_file(...) -> Path`: Executa o download atômico em blocos de 1 MB, suportando retomada via cabeçalho HTTP `Range` caso exista um arquivo temporário `.part`, retentativas automáticas em falhas transitórias (`408`, `429`, `500`, `502`, `503`, `504` e erros de transporte) e validação de integridade de payload.
- `download_files_concurrently(...) -> list[Path]`: Coordena o download em paralelo de múltiplos arquivos utilizando `ThreadPoolExecutor` com `RetryPolicy` e validação opcional de assinatura ZIP.
- `RetryPolicy`: Política imutável de backoff exponencial baseada em **Decorrelated Jitter** (padrão AWS) com respeito ao cabeçalho `Retry-After` limitado a `max_delay_seconds`.
- `NetworkPayloadError`: Exceção explícita lançada quando o payload recebido da RFB apresenta truncamento divergente do `Content-Length` (preservando `.part` para retomada via `Range`), tamanho nulo, página HTML/XML de manutenção servida com `200 OK` ou assinatura binária ZIP (`PK`) inválida quando `verify_zip_signature=True` ou `Content-Type: application/zip`.

### D. Logging Estruturado e Observabilidade (`cnpydge.logging`)
- `setup_logging(level=None, handler=None, json_format=None, log_to_file=False, log_dir=None)`:
  - Configura formatação consistente com timestamp RFC 3339 UTC (`Z`) e identificador de thread `[threadName]`.
  - Suporte opcional a eventos JSON estruturados via parâmetro `json_format=True` ou variável de ambiente `CNPYDGE_LOG_FORMAT=json`.
  - Sanitização ativa contra vazamento de credenciais em URLs (`user:pass@`), tokens Bearer e documentos sensíveis via `SensitiveDataFilter`.
  - Suporte a persistência em disco com rotação (`RotatingFileHandler` de 10 MB e 5 backups) quando `log_to_file=True`.

### E. Esteira Unitária Integrada (`cnpydge.run_pipeline` e `cnpydge.pipeline`)
```python
def run_pipeline(
    output_dir: str | Path,
    tables: list[str] | None = None,
    profile: DiskRetentionProfile = DiskRetentionProfile.BALANCED_ROLLING_EVICTION,
    base_url: str = "https://arquivos.receitafederal.gov.br/public.php/webdav",
    max_partitions: int | None = None,
    sink: DataSink | None = None,
) -> list[PartitionProcessingRecord]: ...
```
- Orquestra o ciclo de vida completo: descoberta remota via provedor desacoplado, download temporário, extração atômica de ZIPs, conversão colunar via motor nativo Rust, descarte imediato (*Rolling Eviction*) e emissão automática de `catalog.json` no diretório de saída.
- Garante retenção de disco mínima (~2-3 GB no pico com perfil `BALANCED_ROLLING_EVICTION`) e tolerância a falhas com retomada idempotente via manifesto de checkpoints (`JsonCheckpointManifestStore`).
- **Arquitetura Desacoplada (SOLID):**
  - `PartitionDiscoveryProvider`: Protocolo abstrato estrutural para descoberta de arquivos, permitindo injetar fontes WebDAV, S3, FTP ou locais sem modificar o orquestrador.
  - `WebDavPartitionDiscoveryProvider`: Implementação padrão que consulta o repositório WebDAV da RFB.
  - `RfbTableRegistry`: Catálogo declarativo das 10 tabelas canônicas e seus padrões de layout (incluindo `Qualificacoes.zip`).

### F. Manifesto Formal de Catálogo (`cnpydge.catalog`)
```python
def build_catalog_manifest(
    records: Sequence[PartitionProcessingRecord],
    output_directory: str | Path,
    source_url: str = "https://arquivos.receitafederal.gov.br/public.php/webdav",
    retention_profile: str = "balanced_rolling_eviction",
    generated_at: str | None = None,
    engine_version: str | None = None,
) -> DataCatalogManifest: ...

def write_catalog_manifest(
    manifest: DataCatalogManifest,
    catalog_path: str | Path,
) -> Path: ...
```
- **Modelos Imutáveis:** `DataCatalogManifest` (versão de schema `1.0`, versão do motor, timestamp UTC, totais globais e índice por tabela), `CatalogTableSummary` e `CatalogPartitionEntry`.
- **Integridade e Atomicidade:** Cálculo de checksum `SHA-256` em streaming (blocos de 1 MB) para cada arquivo Parquet gerado e persistência atômica via `.tmp` + `replace()`.
- **Preservação em Retomada:** Partições puladas pelo checkpoint preservam `rows_converted` e `parquet_output_path` para manter o `catalog.json` completo em reexecuções idempotentes.

### G. Interface de Linha de Comando (`cnpydge.cli`)
- **Entrypoints:** Script `cnpydge` (registrado via `[project.scripts]`) e módulo executável `python -m cnpydge`.
- **Subcomandos:** `run` (com suporte opcional a `--sink duckdb` e `--sink-mode`), `convert`, `download`, `catalog`, `inspect`.
- **Flags Globais:** `--version` (`-v`), `--format` (`rich` | `json`), `--log-format` (`text` | `json`), `--no-color` (ou variável `NO_COLOR`) e `--verbose` (`--debug`).
- **Contratos POSIX:** Separação estrita entre dados de negócio (`stdout`) e logs/erros (`stderr`); mapeamento de exit codes (`0` sucesso, `1` falha de execução, `2` sintaxe/parâmetro inválido e `130` para interrupção graciosa `SIGINT`/`SIGTERM` com limpeza de arquivos `.part`/`.tmp`).

### H. Conectores de Destino (`cnpydge.sinks`)
- `DataSink`: classe base abstrata (`initialize`, `consume_partition`, `finalize`, `rollback`) consumida por injeção em `RfbPipelineOrchestrator`.
- `DuckDbSink`: conector analítico suportando `Mode.EXTERNAL_VIEWS` (views sobre partições Parquet) e `Mode.PHYSICAL_TABLES` (união e ordenação física por `cnpj_basico`/`codigo` na `finalize()`, sem índices secundários, com `memory_limit` padrão de `800MB` e spill temporário ao lado do banco), carregando `duckdb` sob demanda via extra `cnpydge[duckdb]`.

## 3. Invariantes Operacionais
1. **Atomicidade de Downloads:** O arquivo só é promovido de `.part` para a extensão definitiva após validação do `Content-Length`.
2. **Isolamento de Memória:** O streaming HTTP e a descompressão não carregam arquivos completos na memória principal do Python.
3. **Consistência de Estado:** O pipeline registra o ciclo de vida de cada partição (`PENDING_DOWNLOAD` -> `DOWNLOAD_COMPLETED` -> `EXTRACTION_COMPLETED` -> `CONVERSION_COMPLETED`) antes e depois do expurgo em disco.

## 4. Dependências
- **`httpx >= 0.27.0`:** Cliente HTTP para streaming e requisições WebDAV com suporte a pooling de conexões e timeouts configuráveis.

## 5. Testes e Cobertura
- **Execução dos testes:** `uv run pytest --cov=cnpydge`
- **Linters:** `uv run ruff check .`