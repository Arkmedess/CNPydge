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

A base é pública, mas contém dados pessoais: nomes de sócios e e-mail e telefone de MEI, entre outros. Quem consome precisa de finalidade e base legal para usá-los e deve atender pedidos de exclusão de contato.

## Recomendações para quem consome a base

- Autenticação em toda rota e permissão verificada no servidor.
- Consultas parametrizadas e colunas escolhidas uma a uma.
- Teto de linhas por página e de páginas por usuário, para impedir extração em massa.
- Limite de requisições e registro de quem consultou o quê (sem gravar os dados retornados).
- TLS, disco cifrado no servidor e backup protegido.
- Dados próprios da aplicação em outro banco: este arquivo é substituído a cada mês.

## Custo

A base é montada uma vez por mês em uma máquina própria; o servidor só precisa do arquivo final. Não há servidor de banco: o DuckDB roda dentro do processo da API.

Medidas na base nacional de 2026-12 (74,8 milhões de estabelecimentos, 71,5 milhões de empresas), máquina de 16 núcleos, `512MB` e 1 thread:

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

**Não medido:** um servidor pequeno.
