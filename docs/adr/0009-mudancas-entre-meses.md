# 9. Mudanças entre Meses a partir das Fichas

Data: 2026-12-28
Status: Aceito

## Contexto

A Receita publica a base inteira todo mês, sem dizer o que mudou. As issues #29, #30 e #31 previam comparar os Parquets dos dois meses por soma de verificação, gravar partições no estilo SCD Tipo 2 e estender o `catalog.json`. Isso exigiria guardar os Parquets do mês anterior (cerca de 8 GB) e juntar tabelas de até 71 milhões de linhas, com memória e disco temporário.

## Decisão

Comparar os dois `fichas.bin`. Eles já estão em ordem de CNPJ e têm todos os campos, então basta lê-los lado a lado, uma faixa de CNPJ por thread. Empresas iguais são descartadas comparando bytes.

O resultado é um Parquet por mês em `mudancas/`, com uma linha por campo alterado:

| Coluna | Conteúdo |
| :--- | :--- |
| `cnpj_basico` | Empresa |
| `tabela` | `empresas`, `estabelecimentos`, `socios` ou `simples` |
| `chave` | `cnpj_ordem` do estabelecimento ou `nome\|documento` do sócio; vazia nas outras |
| `tipo` | `incluido`, `alterado` ou `removido` |
| `campo` | Campo alterado; nulo quando a linha inteira entrou ou saiu |
| `antes`, `depois` | Valores em JSON; a linha inteira quando ela entrou ou saiu |

Ao lado fica um resumo em JSON com os meses comparados, as contagens por tabela, o tamanho e o SHA-256.

De novembro para dezembro de 2026 (71 milhões de empresas), com 2 CPUs e 3 GB: 53 segundos e um arquivo de 162 MB, com 408 mil empresas novas e 911 mil alteradas.

## Alternativas descartadas

- **Colunas `_valid_from`, `_valid_to` e `_is_current`:** exigem reescrever o histórico a cada mês. A sequência de arquivos de mudanças traz a mesma informação e só cresce.
- **Seção nova no `catalog.json`:** ele descreve os Parquets e é gravado antes da publicação. O resumo separado não muda o contrato existente.

## Consequências

- O mês anterior só precisa manter a base de consulta; os Parquets podem ser apagados (`--drop-parquet`).
- Só bases do modo `serving` podem ser comparadas.
- A Receita não numera os sócios. Uma correção no nome ou no documento aparece como uma saída e uma entrada.
- Campos que só um dos arquivos tem são ignorados: são mudança do motor, não da Receita.
- O histórico guarda dados pessoais de sócios que já saíram. Quem o mantém define por quanto tempo.
