# Política de Versionamento, Governança de Issues e Ciclo de Releases

Este documento define os critérios formais para versionamento semântico (SemVer), rastreabilidade de issues e portões de publicação de releases do projeto **CNPydge**.

---

## 1. Régua de Versionamento Semântico (SemVer)

O CNPydge adota rigorosamente a especificação [SemVer 2.0.0](https://semver.org/lang/pt-BR/):

### A. Fase de Desenvolvimento Pré-v1.0 (`0.y.z`)
Nesta fase, a API e os esquemas estão sendo consolidados sob uma política de **Ciclos Densos de Maturidade** (evitando inflação artificial de versões ou escadas decimais rígidas):
- **`0.y.0` (MINOR / Horizontes Densos):** Incrementado exclusivamente ao concluir um salto completo e coeso de maturidade de produto de ponta a ponta (ex.: consolidação operacional + CLI + catálogo + resiliência + E2E na `v0.3.0`; sinks analíticos + profiling RFB + inteligência temporal CDC/SCD-2 na `v0.4.0`). Não há cota fixa ou teto arbitrário de issues por milestone.
- **`0.y.z` (PATCH) e Fluxo Contínuo:** Correções de bugs, refatorações estruturais, melhorias de documentação, ajustes de infraestrutura ou blindagem de testes fluem continuamente dentro da linha ativa (ou geram releases `PATCH` quando já há uma tag `0.y.0` publicada que exija correção imediata) sem burocracia de abertura/fechamento de novas milestones `MINOR`.

### B. Portão de Produção Estável (`v1.0.0+`)
O marco `v1.0.0` congela a superfície pública do sistema. A partir dele:
- **`v2.0.0` (MAJOR):** Qualquer quebra em APIs públicas (`cnpydge.*`), alteração incompatível de esquemas Parquet ou remoção de subcomandos de CLI.
- **`v1.x.0` (MINOR):** Novas funcionalidades, novos conectores ou parâmetros adicionados de forma retrocompatível.
- **`v1.0.x` (PATCH):** Correções de bugs que mantêm estrita retrocompatibilidade.

---

## 2. Histórico de Versões Mapeado por Commits

A rastreabilidade histórica do repositório foi formalmente auditada e vinculada aos seus respectivos commits e tags:

| Versão | Commit Canônico | Data | Milestone GitHub | Escopo Entregue |
| :--- | :--- | :--- | :--- | :--- |
| **`v0.1.0`** | `b00181c` | 2026-09-20 | `v0.1.0 - Setup & Fundação` (Closed) | Motor Rust (`_core`), leitor mmap zero-copy, suporte às 10 tabelas da RFB, crawler WebDAV, download em streaming e ADRs 0001 a 0005. |
| **`v0.2.0`** | `ed98769` | 2026-10-03 | `v0.2.0 - Pipeline Integrado & Esteira Unitária` (Closed) | Esteira com rolling eviction, descarte imediato (~2-3 GB disco no pico), manifesto de checkpoints JSON, perfis de retenção e ADR-0006. |
| **`v0.3.0`** | *Release v0.3.0* | 2026-12-12 | `v0.3.0 - Interface de Linha de Comando (CLI) & Observabilidade` (Closed) | **Bloco 1:** logging/observabilidade (#22), descritores SOLID (#23, ADR-0007), reorganização de módulos (#8) e Docker multi-stage rootless. **Bloco 2:** catálogo `catalog.json` (#9), CLI Typer (#10/#11), resiliência de rede (#27) e suíte E2E Golden Dataset das 10 tabelas (#28), além de compatibilidade Latin-1 e janelas Parquet. |

---

## 3. Critérios do Portão de Release (Release Gate)

Nenhuma release é tagueada ou distribuída sem aprovação em todos os critérios abaixo:

1. **Conclusão Integral da Milestone:** 100% das issues associadas ao horizonte da milestone no GitHub devem estar no estado `closed`.
2. **Qualidade e Testes Aprovados (TQA):**
   - Motor Rust: `cargo test --all-targets` (100% de sucesso).
   - Orquestrador Python: `uv run pytest --cov=cnpydge` (cobertura mantida $\ge 90\%$).
3. **Higienização de Código (Zero Warnings):**
   - Rust: `cargo clippy --all-targets -- -D warnings` e `cargo fmt --all --check`.
   - Python: `uv run ruff check .` e validação de tipagem estrita com `py.typed` (`zuban` / `mypy`).
4. **Sincronização Atômica de Manifests:**
   - A versão deve ser idêntica em `pyproject.toml`, `Cargo.toml` e `engine/Cargo.toml`.
5. **Congelamento do Changelog:**
   - Transferência dos itens de `[Unreleased]` para `[X.Y.Z] - YYYY-MM-DD` em `CHANGELOG.md`.
6. **Commit Canônico de Lançamento:**
   - Commit atômico no padrão: `chore(release): lançar versão vX.Y.Z`.
7. **Tag Anotada e GitHub Release:**
   - Criação de tag `git tag -a vX.Y.Z -m "Release vX.Y.Z"` e publicação no GitHub via `gh release create vX.Y.Z --title "vX.Y.Z" ...` (título resumido contendo apenas a versão).
8. **Fechamento Formal da Milestone:** Fechar a milestone no GitHub e inicializar o ciclo do horizonte subsequente.

---

## 4. Ordem e Dependência de Execução da Milestone Ativa (`v0.3.0`)

Para garantir evolução contínua sem retrabalho arquitetural, a execução da `v0.3.0` consolidada segue dois blocos encadeados (enquanto os conectores de sinks `#12`–`#14` e o profiling `#15` permanecem planejados para a `v0.4.0`):

```mermaid
flowchart LR
    B1["Bloco 1 (Concluído)<br/>#22 Logs, #23 SOLID, #8 Módulos & Docker"] --> B2A["#9 (Concluída)<br/>Manifesto catalog.json"]
    B2A --> B2B["#10 (Concluída)<br/>CLI Typer & TDD (consolida #11)"]
    B2B --> B2C["#27 (Concluída)<br/>Retries, jitter e validação RFB"]
    B2C --> B2D["#28 (Concluída)<br/>E2E Golden Dataset 10 tabelas"]
    B2D --> REL["Portão de Release v0.3.0<br/>Bump, Tag e GitHub Release"]
```

1. **Bloco 1 — Fundação SOLID, Observabilidade e Contêineres (Concluído):** `#22` (telemetria e sanitização), `#23` (descritores colunares e ADR-0007), `#8` (isolamento `cnpydge.network`, `api`, `catalog`) e padronização Docker rootless.
2. **Bloco 2 — Catálogo, CLI, Resiliência & E2E (Concluído):**
   - **#9 (`feat(catalog)`):** `manifest_builder.py` e emissão atômica de `catalog.json`.
   - **#10 (`feat(cli)`):** CLI unificada com Typer, renderização dual (`rich`/`json`), `SIGINT`/`SIGTERM` (exit `130`) e suíte TDD (consolidando `#11`).
   - **#27 (`feat(network)`):** Retries exponenciais, *decorrelated jitter*, respeito a `Retry-After` e validação de integridade de payloads contra falhas da RFB.
   - **#28 (`test(e2e)`):** Suíte de integração ponta a ponta com Golden Dataset sintético das 10 tabelas executando em $\le 10\text{s}$ no CI.
3. **Fechamento da `v0.3.0`:** Bump atômico para `0.3.0`, tag anotada `v0.3.0` e GitHub Release com título `v0.3.0`.
