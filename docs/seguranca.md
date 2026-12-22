# Segurança e custo das consultas

## Quem pode ler a base

O DuckDB não tem usuários nem senhas: quem consegue ler o arquivo `.duckdb` lê tudo. Por isso:

- O arquivo nunca é exposto (nem por HTTP, nem por compartilhamento de rede). Só a API do CRM o abre.
- A autorização (quem vê o quê) fica na API.
- A rodada mensal cria pastas `0700` e arquivos `0600`. O comando `cnpydge run` direto mantém as permissões padrão do sistema.
- A API abre a base com `cnpydge.query.open_readonly`: sem escrita, sem leitura de outros arquivos, sem rede, sem extensões e sem mudar a configuração.

```python
from cnpydge.query import open_readonly

with open_readonly("dados/atual/cnpj.duckdb") as conn:
    conn.execute("SELECT * FROM estabelecimentos WHERE cnpj_basico = ?", [cnpj]).fetchall()
```

`open_readonly` não protege contra SQL montado por concatenação: um texto injetado ainda leria qualquer tabela da base. Valores vindos do usuário vão sempre em parâmetros (`?`).

## Dados pessoais (LGPD)

A base é pública, mas contém dados pessoais: nomes de sócios e e-mail e telefone de MEI, entre outros. O CRM precisa de finalidade e base legal para usá-los e deve atender pedidos de exclusão de contato.

## Regras para a API do CRM (ainda não existe)

- Autenticação em toda rota e permissão verificada no servidor.
- Consultas parametrizadas e colunas escolhidas uma a uma.
- Teto de linhas por página e de páginas por usuário, para impedir extração em massa.
- Limite de requisições e registro de quem consultou o quê (sem gravar os dados retornados).
- TLS, disco cifrado no servidor e backup protegido.
- Dados próprios do CRM (clientes, anotações) no PostgreSQL, separados desta base.

## Custo

A base é montada uma vez por mês em uma máquina própria; o servidor só precisa do arquivo final. Não há servidor de banco: o DuckDB roda dentro do processo da API.

Medidas em uma partição real (32 milhões de estabelecimentos e 31 milhões de empresas), máquina de 16 núcleos, `512MB` e 1 thread, pico de cerca de 400 MB de RAM:

| Consulta | Tabela completa | `estabelecimentos_ativos` |
| :--- | ---: | ---: |
| Busca por `cnpj_basico` | 6 ms | — |
| Contagem por UF e atividade | 66 ms | 0,8 ms |
| Página por UF e atividade, ordenada | 32 ms | 5 ms |

- Filtros do CRM devem usar `estabelecimentos_ativos`; a tabela completa fica para a ficha do CNPJ.
- Com 16 threads a busca por CNPJ não ficou mais rápida e algumas consultas gastaram até 16 vezes mais CPU.

**Não medido:** a base nacional completa, um servidor pequeno e acessos simultâneos.
