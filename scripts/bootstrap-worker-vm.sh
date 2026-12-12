#!/usr/bin/env bash
set -euo pipefail

# MuseHub Worker VM Bootstrap Installer
# Security guarantees:
# - NEVER accepts API keys via CLI arguments (argv)
# - Reads API key via --key-file (0600/0400), piped stdin, or hidden prompt (read -rs)
# - Stores runtime environment in /etc/musehub/node.env (chmod 0600)
# - Installs /usr/local/bin/musehub_helper.py (chmod 0755)
# - Supports --no-claim-cron (for CTR-01 orchestrator)
# - Verification ONLY calls /v1/health and /v1/nodes/{id}/heartbeat (NEVER /claim)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
HELPER_SRC="$REPO_ROOT/clients/node-helper/musehub_helper.py"

NODE_ID=""
SERVER_URL="https://musehub-server.contentfactorywa.workers.dev"
KEY_FILE=""
NO_CLAIM_CRON=0
ENV_DIR="/etc/musehub"
ENV_FILE="/etc/musehub/node.env"
HELPER_DST="/usr/local/bin/musehub_helper.py"
UA="Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"

usage() {
  cat << 'USAGE'
Usage: bootstrap-worker-vm.sh --node-id <CTR-XX> [options]

Options:
  --node-id <ID>        Node identifier (e.g., CTR-01..CTR-05) [required]
  --server-url <URL>    Control plane URL (default: https://musehub-server.contentfactorywa.workers.dev)
  --key-file <PATH>     Read API key from a 0600/0400 file (never pass key in argv!)
  --no-claim-cron       Install helper & heartbeat only; do NOT install /claim cron (for CTR-01)
  -h, --help            Show this help message

Key Input (if --key-file is omitted):
  - Pipe key on stdin:  printf '%s\n' "$KEY" | sudo ./bootstrap-worker-vm.sh --node-id CTR-02
  - Interactive hidden: sudo ./bootstrap-worker-vm.sh --node-id CTR-02
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --node-id)
      NODE_ID="${2:-}"
      shift 2
      ;;
    --server-url)
      SERVER_URL="${2:-}"
      shift 2
      ;;
    --key-file)
      KEY_FILE="${2:-}"
      shift 2
      ;;
    --no-claim-cron)
      NO_CLAIM_CRON=1
      shift
      ;;
    --api-key|-k|mh_n_*|mh_op_*)
      echo "ERROR: Passing API keys via CLI arguments (argv) is forbidden! Use --key-file, stdin pipe, or hidden prompt." >&2
      exit 1
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: Unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ -z "$NODE_ID" ]]; then
  echo "ERROR: --node-id is required." >&2
  usage >&2
  exit 1
fi

if [[ ! -f "$HELPER_SRC" ]]; then
  echo "ERROR: Helper script not found at $HELPER_SRC" >&2
  exit 1
fi

# Read API key safely without exposing it in argv or terminal echo
MUSEHUB_API_KEY=""
if [[ -n "$KEY_FILE" ]]; then
  if [[ ! -f "$KEY_FILE" ]]; then
    echo "ERROR: Key file not found: $KEY_FILE" >&2
    exit 1
  fi
  PERM="$(stat -c '%a' "$KEY_FILE" 2>/dev/null || stat -f '%Lp' "$KEY_FILE")"
  if [[ "$PERM" != "600" && "$PERM" != "400" ]]; then
    echo "ERROR: Key file $KEY_FILE must have permissions 0600 or 0400 (got $PERM)." >&2
    exit 1
  fi
  IFS= read -r MUSEHUB_API_KEY < "$KEY_FILE"
elif [[ ! -t 0 ]]; then
  IFS= read -r MUSEHUB_API_KEY
else
  read -r -s -p "Enter API key for $NODE_ID: " MUSEHUB_API_KEY
  echo ""
fi

MUSEHUB_API_KEY="${MUSEHUB_API_KEY//$'\r'/}"
if [[ -z "$MUSEHUB_API_KEY" ]]; then
  echo "ERROR: Empty API key." >&2
  exit 1
fi

echo "[1/4] Installing helper to $HELPER_DST..."
install -d -m 0755 "$(dirname "$HELPER_DST")"
install -m 0755 "$HELPER_SRC" "$HELPER_DST"

echo "[2/4] Writing node environment to $ENV_FILE (chmod 0600)..."
install -d -m 0700 "$ENV_DIR"
umask 077
cat << ENV_EOF > "$ENV_FILE"
MUSEHUB_SERVER_URL=${SERVER_URL%/}
MUSEHUB_NODE_ID=${NODE_ID}
MUSEHUB_API_KEY=${MUSEHUB_API_KEY}
MUSEHUB_CHECKPOINT_FILE=/var/lib/musehub/${NODE_ID}-checkpoint.json
ENV_EOF
chmod 0600 "$ENV_FILE"
install -d -m 0700 /var/lib/musehub

echo "[3/4] Configuring cron..."
CRON_FILE="/etc/cron.d/musehub-node-${NODE_ID}"
if [[ "$NO_CLAIM_CRON" -eq 1 ]]; then
  cat << CRON_EOF > "$CRON_FILE"
SHELL=/bin/bash
PATH=/usr/local/bin:/usr/bin:/bin
# Heartbeat only (--no-claim-cron mode for orchestrator)
* * * * * root set -a && . $ENV_FILE && set +a && $HELPER_DST node-heartbeat >/dev/null 2>&1
CRON_EOF
else
  cat << CRON_EOF > "$CRON_FILE"
SHELL=/bin/bash
PATH=/usr/local/bin:/usr/bin:/bin
# Node liveness heartbeat + silent 204/409/429 claim loop
* * * * * root set -a && . $ENV_FILE && set +a && $HELPER_DST node-heartbeat >/dev/null 2>&1 && $HELPER_DST claim
CRON_EOF
fi
chmod 0644 "$CRON_FILE"

echo "[4/4] Verifying health & node heartbeat (WITHOUT calling /claim)..."
HEALTH_CODE="$(curl -sS -o /dev/null -w '%{http_code}' -H "User-Agent: $UA" "${SERVER_URL%/}/v1/health")"
if [[ "$HEALTH_CODE" != "200" ]]; then
  echo "ERROR: Health check returned HTTP $HEALTH_CODE" >&2
  exit 1
fi

HB_CODE="$(printf 'url = "%s/v1/nodes/%s/heartbeat"\nrequest = "POST"\nheader = "Authorization: Bearer %s"\nheader = "Content-Type: application/json"\nheader = "User-Agent: %s"\n' \
  "${SERVER_URL%/}" "$NODE_ID" "$MUSEHUB_API_KEY" "$UA" | curl -sS -o /dev/null -w '%{http_code}' -K - --data-binary '{}')"
if [[ "$HB_CODE" != "200" ]]; then
  echo "ERROR: Node heartbeat returned HTTP $HB_CODE" >&2
  exit 1
fi

echo "Bootstrap complete for $NODE_ID (cron mode: $([[ $NO_CLAIM_CRON -eq 1 ]] && echo 'heartbeat-only' || echo 'heartbeat+claim'), /claim untouched)."
