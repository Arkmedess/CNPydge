# 8. Base de Consulta Enxuta e Arquivo de Fichas

Data: 2026-12-25
Status: Aceito

## Contexto

Com todas as tabelas em um único `.duckdb` (13 GB), mostrar uma empresa exigia ler quatro tabelas: 33 ms e 10 MB de disco por página em uma máquina com 2 CPUs e 2 GB. Quase todo o uso previsto é de dois tipos bem diferentes: filtrar muitas empresas por poucas colunas, e abrir uma empresa com todas as colunas. O DuckDB, que guarda os dados por coluna, é ótimo no primeiro e caro no segundo.

## Decisão

Novo modo `serving` do `DuckDbSink`, padrão da rodada mensal, com dois arquivos:

- **`cnpj.duckdb`**: só empresas ativas e só o que serve para pesquisar (`busca`, `resumo`, `indice_nomes`) e as tabelas de códigos.
- **`fichas.bin`**: a ficha completa de todas as empresas, ativas ou não, gravada e lida pelo motor Rust. Um índice em memória virtual leva ao bloco de 16 KB onde a empresa está; só ele é lido.

O arquivo é montado em duas passadas, sem ordenar tabelas inteiras: as linhas são separadas em até mil baldes pelo início do CNPJ e cada balde é ordenado e comprimido sozinho, em memória.

## Alternativas descartadas

- **Banco chave-valor (LMDB, RocksDB, SQLite):** a base é substituída inteira a cada mês e nunca é alterada; transações e escrita aleatória só acrescentariam espaço e dependências.
- **Ordenar as tabelas no DuckDB antes de gravar:** 27 GB de disco temporário.
- **Dividir por faixas com `PARTITION_BY`:** o DuckDB acumula tudo em disco antes de separar.

## Consequências

- Quem quer SQL sobre todas as colunas continua com `physical_tables`, `external_views` ou os Parquets.
- O formato de `fichas.bin` é próprio e só o CNPydge o lê. Ele é recriado a cada mês, então uma mudança de formato não exige migração.
- Assinatura, tamanho e somas de verificação são conferidos ao abrir e a cada bloco lido; arquivo truncado ou alterado é recusado.
