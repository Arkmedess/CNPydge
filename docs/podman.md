# Rodada mensal com Podman, sem root

O contêiner monta a base e sai; não fica nada no ar entre um mês e outro. Ele roda com o seu usuário, com o sistema de arquivos somente leitura, sem privilégios e com teto de memória e CPU. Só a pasta de dados pode ser escrita.

## Preparar

```bash
podman build -t cnpydge:latest .
mkdir -p ~/cnpydge-dados ~/.config/containers/systemd ~/.config/systemd/user
cp deploy/podman/cnpydge-mensal.container ~/.config/containers/systemd/
cp deploy/podman/cnpydge-mensal.timer ~/.config/systemd/user/
systemctl --user daemon-reload
```

## Rodar

```bash
systemctl --user start cnpydge-mensal.service      # agora, em primeiro plano
systemctl --user enable --now cnpydge-mensal.timer # checagem diária às 02:00
journalctl --user -u cnpydge-mensal -f             # acompanhar
```

A checagem diária só monta a base quando a Receita publica um mês novo e completo, confirmado em duas checagens seguidas. Para a primeira base sem esperar a segunda, rode à mão:

```bash
podman run --rm --init --userns=keep-id:uid=10001,gid=10001 \
  --read-only --cap-drop=all --security-opt=no-new-privileges \
  --memory=4g --memory-swap=4g --cpus=2 \
  -v ~/cnpydge-dados:/app/data:Z --entrypoint python \
  cnpydge:latest /app/scripts/run_monthly.py --data-dir /app/data --now
```

## API de consulta

```bash
(umask 077; echo "CNPYDGE_API_KEY=$(openssl rand -hex 32)" > ~/.config/cnpydge-api.env)
cp deploy/podman/cnpydge-api.container ~/.config/containers/systemd/
systemctl --user daemon-reload
systemctl --user start cnpydge-api
curl http://127.0.0.1:8000/health
```

Ela atende só a própria máquina. Para abrir ao público, coloque na frente um proxy com TLS e limite de taxa. Rotas, avisos e cópia na nuvem: [operacao.md](operacao.md).

## Servidor sem ninguém conectado

Em um servidor, para o timer continuar valendo sem ninguém conectado: `sudo loginctl enable-linger $USER`.

## Resultado

`~/cnpydge-dados/atual` aponta para o mês publicado:

| Arquivo | Para quê |
| :--- | :--- |
| `cnpj.duckdb` | Filtros, contagens e busca por nome das empresas ativas |
| `fichas.bin` | Cadastro completo de qualquer empresa, ativa ou não |
| `../mudancas/*.parquet` | O que mudou em cada mês, a partir do segundo |

O exemplo usa `--drop-parquet`: as tabelas originais em Parquet são apagadas depois de publicar. Tire a opção se quiser analisá-las.
