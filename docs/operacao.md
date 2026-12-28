# Operação: avisos, nuvem, API e mudanças

Tudo aqui é opcional. Sem as variáveis e opções abaixo, a rodada mensal só publica a base na pasta local.

## Atualizar à mão

Sem nenhum agendamento, um comando faz a rodada inteira, com teto de 4 GB de memória e 2 CPUs:

```bash
uv sync && uv run --with maturin maturin develop --release   # só na primeira vez e após atualizar o código
scripts/atualizar_base.sh --check-only                       # só diz se há mês novo
scripts/atualizar_base.sh                                    # baixa e publica, se houver
```

Se o mês já estiver publicado, ele termina em segundos sem baixar nada. Os Parquets são apagados no fim.

## Avisos

Defina `CNPYDGE_ALERT_URL` com um endereço HTTP que aceite `POST` em JSON. O aviso sai quando a rodada falha (`failed`) e quando a base publicada passa de 45 dias (`stale`, ajustável com `--max-age-days`), uma vez por checagem enquanto o problema durar.

```json
{"text": "CNPydge 2026-12: falha na etapa 'montagem': ...", "event": "failed", "period": "2026-12", "message": "..."}
```

A mensagem sai sem caminhos do servidor nem credenciais; o log tem o texto completo. Se o servidor desligar ou o processo for morto, nenhum aviso sai: quem precisar cobrir isso deve monitorar a máquina.

## Cópia na nuvem (S3, Cloudflare R2, MinIO)

```bash
pip install "cnpydge[s3]"
export AWS_ACCESS_KEY_ID=... AWS_SECRET_ACCESS_KEY=...
export AWS_ENDPOINT_URL=https://<conta>.r2.cloudflarestorage.com AWS_DEFAULT_REGION=auto  # só no R2

cnpydge upload dados/atual s3://meu-bucket/cnpj            # um mês, à mão
export CNPYDGE_S3_URL=s3://meu-bucket/cnpj                 # todo mês, pela rodada mensal
```

| Chave no bucket | Conteúdo |
| :--- | :--- |
| `atual.json` | Mês publicado e a chave, o tamanho e o SHA-256 de cada arquivo |
| `base/AAAA-MM/` | `cnpj.duckdb` e `fichas.bin`; ficam o mês atual e o anterior |
| `mudancas/` | O que mudou em cada mês |
| `snapshot=AAAA-MM/table=nome/` | Tabelas em Parquet, só com `--parquet` (ou `--upload-parquet` na rodada) |

- `atual.json` é trocado por último, então nunca aponta para um envio pela metade. Repetir depois de uma falha pula o que já está igual.
- Parquets e mudanças não são apagados. Use uma regra de ciclo de vida do bucket para mover ou expirar os antigos.
- Uma queda do processo no meio de um arquivo pode deixar partes no bucket. Ative a regra que aborta envios incompletos (no R2 ela já vem ligada, com 7 dias).
- Mantenha o bucket privado e use uma chave restrita a ele, com permissão de ler, gravar e apagar.

## API de consulta

```bash
pip install "cnpydge[server]"
cnpydge serve dados/atual                                       # só nesta máquina, porta 8000
CNPYDGE_API_KEY=... cnpydge serve dados/atual --host 0.0.0.0    # de fora, com chave
```

| Rota | O que devolve |
| :--- | :--- |
| `GET /v1/companies/{cnpj}` | Ficha completa, pelo CNPJ básico (8) ou completo (14) |
| `GET /v1/companies?uf=SP&cnae=4711302&limit=50` | Estabelecimentos ativos que atendem aos filtros |
| `GET /v1/search?q=padaria+sol` | Empresas por palavras do nome |
| `GET /v1/codes/{tabela}` | Descrições dos códigos (`cnaes`, `municipios`...) |
| `GET /health` | Situação e mês em uso; não exige chave |

A descrição completa dos filtros está em `/docs`.

- **Páginas:** repita o pedido com `cursor` igual ao `next_cursor` recebido. Se a base for trocada no meio, a API responde 409 e a listagem deve recomeçar.
- **Troca de mês:** a API acompanha o link `atual` e passa a ler a base nova sem reiniciar.
- **Acesso:** com chave, envie `Authorization: Bearer <chave>`. É uma chave única: usuários, permissões, limite de taxa e TLS ficam no sistema ou proxy à frente.

Medido com a base nacional, 2 CPUs e 2 GB, incluindo o HTTP:

| Pedido | Mediana | 95% abaixo de |
| :--- | ---: | ---: |
| Ficha | 1 ms | 2 ms |
| Lista de 50 com UF e atividade | 22 ms | 38 ms |
| Lista de 50 só com UF | 6 ms | 22 ms |
| Busca por nome | 25 ms | 250 ms |

Com 8 clientes ao mesmo tempo (60% fichas): 233 pedidos por segundo e pico de 715 MB de memória, metade dela cache do sistema.

## Mudanças entre meses

A rodada mensal grava em `mudancas/AAAA-MM.parquet` o que mudou em relação à base anterior. Para comparar à mão duas pastas do modo `serving`:

```bash
cnpydge compare dados/2026-11 dados/2026-12 -o mudancas.parquet
```

```sql
-- Empresas que mudaram de situação cadastral
SELECT cnpj_basico, chave AS ordem, antes, depois
FROM 'dados/mudancas/2026-12.parquet'
WHERE tabela = 'estabelecimentos' AND campo = 'situacao_cadastral';
```

Formato e decisões: [ADR 9](adr/0009-mudancas-entre-meses.md).

## Espaço em disco

Com `--drop-parquet`, a rodada apaga as tabelas em Parquet depois de publicar (e de enviá-las, se for o caso). Sobram cerca de 9 GB por mês, e ficam o mês atual e o anterior. Consultas, API e comparação continuam funcionando; quem quiser as tabelas de volta refaz o mês.
