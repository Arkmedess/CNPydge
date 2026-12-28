#!/usr/bin/env bash
# Atualiza a base CNPJ à mão, com limite de memória e CPU. Não agenda nada.
#
#   scripts/atualizar_base.sh               baixa e publica o mês novo, se houver
#   scripts/atualizar_base.sh --check-only  só diz se há mês novo
#
# Outras opções vão direto para scripts/run_monthly.py. CNPYDGE_DATA_DIR muda a pasta de dados.
set -euo pipefail

cd "$(dirname "$(readlink -f "$0")")/.."
python=.venv/bin/python
data_dir=${CNPYDGE_DATA_DIR:-dados}

if ! "$python" -c 'from cnpydge._core import compare_company_stores' 2>/dev/null; then
    echo "Motor não instalado ou desatualizado. Rode uma vez:" >&2
    echo "  uv sync && uv run --with maturin maturin develop --release" >&2
    exit 1
fi

command=(nice -n 10 "$python" scripts/run_monthly.py
    --data-dir "$data_dir" --now --drop-parquet "$@")

# Sem systemd do usuário, roda sem o limite do sistema; o do DuckDB continua valendo.
if systemctl --user show-environment >/dev/null 2>&1; then
    command=(systemd-run --user --scope --quiet
        -p MemoryMax=4G -p MemorySwapMax=0 -p CPUQuota=200% "${command[@]}")
else
    echo "Aviso: systemd do usuário indisponível; rodando sem teto de memória." >&2
fi

exec "${command[@]}"
