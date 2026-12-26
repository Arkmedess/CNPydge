# Segurança e custo das consultas

## Quem pode ler a base

O DuckDB não tem usuários nem senhas: quem consegue ler o arquivo `.duckdb` lê tudo. Por isso:

- O arquivo nunca é exposto (nem por HTTP, nem por compartilhamento de rede). Só a aplicação que consome a base o abre.
- A autorização (quem vê o quê) fica na aplicação consumidora. O CNPydge não conhece quem o consome.
- A rodada mensal cria pastas `0700` e arquivos `0600`. O comando `cnpydge run` direto mantém as permissões padrão do sistema.
- A aplicação abre a base com `cnpydge.query.open_readonly`: sem escrita, sem leitura de outros arquivos, sem rede, sem extensões e sem mudar a configuração.

```python
from cnpydge.query import open_readonly

with open_readonly("dados/atual/cnpj.duckdb") as conn:
    conn.execute("SELECT * FROM estabelecimentos WHERE cnpj_basico = ?", [cnpj]).fetchall()
```

`open_readonly` não protege contra SQL montado por concatenação: um texto injetado ainda leria qualquer tabela da base. Valores vindos do usuário vão sempre em parâmetros (`?`).

## Dados pessoais (LGPD)

O motor mascara os CPFs que a Receita publica por inteiro na razão social e no nome fantasia (18,6 milhões de empresas em 2026-12, quase todas MEI ou empresário individual), com a mesma máscara que ela usa para os sócios: `***456789**`. Bases montadas antes da versão 0.4 ainda têm esses números e devem ser refeitas. E-mails não são alterados.

A base é pública, mas ainda contém dados pessoais: nomes de sócios e e-mail e telefone de MEI, entre outros. Quem consome precisa de finalidade e base legal para usá-los e deve atender pedidos de exclusão de contato.

## Recomendações para quem consome a base

- Autenticação em toda rota e permissão verificada no servidor.
- Consultas parametrizadas e colunas escolhidas uma a uma.
- Teto de linhas por página e de páginas por usuário, para impedir extração em massa.
- Limite de requisições e registro de quem consultou o quê (sem gravar os dados retornados).
- TLS, disco cifrado no servidor e backup protegido.
- Dados próprios da aplicação em outro banco: este arquivo é substituído a cada mês.

## Custo

A base é montada uma vez por mês; no dia a dia o servidor só lê arquivos. Não há servidor de banco: o DuckDB e o leitor de fichas rodam dentro do processo da API.

### Modo `serving` (padrão da rodada mensal)

Base nacional de 2026-12, com 2 CPUs, 2 GB de memória e disco sem cache (`benchmarks/run_usage_simulation.py`):

| Operação | Mediana | CPU por pedido | Lido do disco |
| :--- | ---: | ---: | ---: |
| Ficha completa de uma empresa | 0,3 ms | 0,1 ms | 0,01 MB |
| Lista com filtros (UF, atividade e outros) | 9 ms | 10 ms | 0,2 MB |
| Contagem pronta (`resumo`) | 5 ms | 5 ms | 0,4 MB |
| Busca por nome | 31 ms (95% abaixo de 260 ms) | 65 ms | 0,9 MB |
| Contagem nacional fora do `resumo` | 103 ms | 116 ms | 4,1 MB |

- Com 8 leitores ao mesmo tempo: cerca de 39 mil fichas ou 140 listas por segundo.
- A busca por nome é o que mais pesa: mais da metade da CPU na mistura simulada. Vale limitar a taxa dela e guardar respostas repetidas em cache.
- Espaço: 7,1 GB de fichas e 1,7 GB de banco.

### Modo `physical_tables`

Mesma base, máquina de 16 núcleos, `512MB` e 1 thread:

| Consulta | Tempo típico |
| :--- | ---: |
| Estabelecimentos de um `cnpj_basico` | 10 a 23 ms |
| Empresa, sócios ou Simples de um `cnpj_basico` | 4 a 5 ms |
| Contagem por UF e atividade (`estabelecimentos_ativos`) | 1 ms |
| Página por UF e atividade ou município (`estabelecimentos_ativos`) | 7 ms |
| Nome com `search_by_name` | 0,1 a 0,4 s; palavras muito comuns ("silva"), até 1,7 s |
| Parte do nome com `ILIKE`, sem índice | 0,7 a 2,9 s |

- Com 8 buscas por CNPJ simultâneas: cerca de 450 por segundo, 99% abaixo de 30 ms.
- Filtros por UF, atividade e município devem usar `estabelecimentos_ativos`.
- Para nomes, use `cnpydge.query.search_by_name`, que consulta o índice de palavras `indice_nomes`.
