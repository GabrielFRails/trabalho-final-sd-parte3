#!/usr/bin/env bash
# Experimento Depósito × Juros entre regiões (exemplo do Cap. 5).
#
# Dispara no mesmo instante de relógio um DEPOSIT na agência 0 (1ª réplica de
# us-east-1) e um INTEREST na 1ª réplica de us-west-2 (agência N, em que N é o
# número de réplicas de us-east-1). Cada comando
# roda na EC2 da própria agência (--address 127.0.0.1:<porta gRPC>), então as
# duas operações são aplicadas localmente quase ao mesmo tempo e se cruzam no
# caminho entre as regiões (~32 ms em cada sentido).
#
# Requer uma rodada interativa aberta:  make aws-interactive  ->  i
#
# Uso:  ./aws/deposito_juros.sh [conta] [valor R$] [juros %]   (padrão: 3 100 1)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
ENV_FILE="${ENV_FILE:-$ROOT/.env}"
[ -f "$ENV_FILE" ] || { echo "ERRO: '$ENV_FILE' não encontrado (cp .env.example .env)" >&2; exit 1; }
set -a
# shellcheck disable=SC1090
source "$ENV_FILE"
set +a

ACCOUNT="${1:-3}"
AMOUNT="${2:-100}"
RATE="${3:-1}"
PORT="${PEER_RPC_PORT:-5679}"
SSH_USER="${AWS_SSH_USER:-ubuntu}"

read -r EAST_IP _ <<< "${AWS_US_EAST_1_REPLICA_IPS:-}" || true
read -r WEST_IP _ <<< "${AWS_US_WEST_2_REPLICA_IPS:-}" || true
if [ -z "${EAST_IP:-}" ] || [ -z "${WEST_IP:-}" ]; then
    echo "ERRO: defina réplicas em AWS_US_EAST_1_REPLICA_IPS e AWS_US_WEST_2_REPLICA_IPS" >&2
    exit 1
fi
# IDs na ordem de registro do lab.sh: us-east-1 primeiro, depois us-west-2
read -r -a EAST_ALL <<< "${AWS_US_EAST_1_REPLICA_IPS:-}"
WEST_BRANCH="${#EAST_ALL[@]}"
EAST_KEY="${AWS_US_EAST_1_SSH_KEY/#\~/$HOME}"
WEST_KEY="${AWS_US_WEST_2_SSH_KEY/#\~/$HOME}"

# Diretório remoto relativo ao $HOME da EC2 (o `source` pode ter expandido `~`
# para o $HOME local).
REMOTE_DIR="${AWS_REMOTE_DIR:-trabalho-final-sd-parte3}"
REMOTE_DIR="${REMOTE_DIR#"$HOME/"}"
REMOTE_DIR="${REMOTE_DIR#\~/}"

ssh_to() {
    local key="$1" ip="$2"
    shift 2
    ssh -i "$key" -o BatchMode=yes -o StrictHostKeyChecking=accept-new \
        -o ConnectTimeout=10 "${SSH_USER}@${ip}" "$@"
}

# Instante comum de disparo, tirado do relógio de uma EC2 (as instâncias são
# sincronizadas pelo Amazon Time Sync), com folga para as conexões SSH.
T=$(( $(ssh_to "$EAST_KEY" "$EAST_IP" 'date +%s') + 5 ))

# O Python importa o cliente antes de dormir, para que o tempo de importação
# não atrase um dos lados.
PY_FIRE='import sys, time, bankClient
t = float(sys.argv[1])
time.sleep(max(0.0, t - time.time()))
print(f"enviado em {time.time():.3f}", flush=True)
bankClient.main(sys.argv[2:])'

fire() {
    local label="$1" key="$2" ip="$3"
    shift 3
    ssh_to "$key" "$ip" \
        "cd $(printf '%q' "$REMOTE_DIR") && .venv/bin/python -c $(printf '%q' "$PY_FIRE") $T --address 127.0.0.1:$PORT $*" \
        | sed "s/^/[$label] /"
}

echo "==> Disparo em $(date -d "@$T" '+%H:%M:%S' 2>/dev/null || echo "$T"):"
echo "    agência 0 (us-east-1, $EAST_IP): deposit $ACCOUNT $AMOUNT"
echo "    agência $WEST_BRANCH (us-west-2, $WEST_IP): interest $RATE"
fire "us-east-1" "$EAST_KEY" "$EAST_IP" deposit "$ACCOUNT" "$AMOUNT" &
pid_east=$!
fire "us-west-2" "$WEST_KEY" "$WEST_IP" interest "$RATE" &
pid_west=$!
rc=0
wait "$pid_east" || rc=1
wait "$pid_west" || rc=1
exit "$rc"
