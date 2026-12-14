#!/usr/bin/env bash
set -euo pipefail

# MuseHub Worker VM Bootstrap Installer
# Security guarantees:
# - NEVER accepts API keys via CLI arguments (argv)
# - Reads API key via --key-file (0600/0400), piped stdin, or hidden prompt (read -rs)
# - Stores runtime environment in /etc/musehub/node.env (chmod 0600, owned by --run-as)
# - Installs /usr/local/bin/musehub_helper.py (chmod 0755)
# - Supports --run-as <user> (defaults to ${SUDO_USER:-root}) for non-root Muse agents
# - Supports --no-claim-cron (for CTR-01 orchestrator: keeps heartbeat cron, omits /claim cron)
# - Verification ONLY calls /v1/health and /v1/nodes/{id}/heartbeat (NEVER /claim)

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "$SCRIPT_DIR/.." && pwd)"
HELPER_SRC="$REPO_ROOT/clients/node-helper/musehub_helper.py"

NODE_ID=""
SERVER_URL="https://musehub-server.contentfactorywa.workers.dev"
KEY_FILE=""
NO_CLAIM_CRON=0
CLAIM_CMD=""
KEY_STDIN=0
RUN_AS="${SUDO_USER:-root}"
ENV_DIR="/etc/musehub"
ENV_FILE="/etc/musehub/node.env"
STATE_DIR="/var/lib/musehub"
HELPER_DST="/usr/local/bin/musehub_helper.py"
UA="Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"

usage() {
  cat << 'USAGE'
Usage: bootstrap-worker-vm.sh --node-id <CTR-XX> [options]

Options:
  --node-id <ID>        Node identifier (e.g., CTR-01..CTR-05) [required]
  --server-url <URL>    Control plane URL (default: https://musehub-server.contentfactorywa.workers.dev)
  --key-file <PATH>     Read API key from a 0600/0400 file (never pass key in argv!)
  --run-as <USER>       System user owning /etc/musehub/node.env, /var/lib/musehub, and cron jobs
                        (default: ${SUDO_USER:-root})
  --claim-cmd <CMD>     Optional runner command passed to "musehub_helper.py claim --on-task-cmd"
                        in cron (if omitted, cron runs node-heartbeat only to prevent orphaned leases)
  --key-stdin           Explicitly read API key from stdin (auto-detected when piped)
  --no-claim-cron       Install helper, env, and heartbeat cron only; omit /claim cron (for CTR-01)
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
    --run-as)
      RUN_AS="${2:-}"
      shift 2
      ;;
    --claim-cmd)
      CLAIM_CMD="${2:-}"
      shift 2
      ;;
    --key-stdin)
      KEY_STDIN=1
      shift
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

if [[ -z "$RUN_AS" ]] || ! id "$RUN_AS" >/dev/null 2>&1; then
  echo "ERROR: --run-as user '${RUN_AS}' does not exist on this system." >&2
  exit 1
fi
RUN_AS_GROUP="$(id -gn "$RUN_AS")"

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
elif [[ "$KEY_STDIN" -eq 1 || ! -t 0 ]]; then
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

echo "[2/4] Writing node environment to $ENV_FILE (chmod 0600, owner ${RUN_AS}:${RUN_AS_GROUP})..."
install -d -m 0700 -o "$RUN_AS" -g "$RUN_AS_GROUP" "$ENV_DIR"
umask 077
cat << ENV_EOF > "$ENV_FILE"
MUSEHUB_API_URL=${SERVER_URL%/}
MUSEHUB_NODE_ID=${NODE_ID}
MUSEHUB_NODE_KEY=${MUSEHUB_API_KEY}
MUSEHUB_STATE_DIR=${STATE_DIR}
ENV_EOF
chmod 0600 "$ENV_FILE"
chown "${RUN_AS}:${RUN_AS_GROUP}" "$ENV_FILE"
install -d -m 0700 -o "$RUN_AS" -g "$RUN_AS_GROUP" "$STATE_DIR"

echo "[3/4] Configuring cron..."
CRON_FILE="/etc/cron.d/musehub-worker-${NODE_ID}"
LEGACY_CRON_FILE="/etc/cron.d/musehub-node-${NODE_ID}"
rm -f "$LEGACY_CRON_FILE"

if [[ "$NO_CLAIM_CRON" -eq 1 || -z "$CLAIM_CMD" ]]; then
  cat << CRON_EOF > "$CRON_FILE"
SHELL=/bin/bash
PATH=/usr/local/bin:/usr/bin:/bin
# Node liveness heartbeat only (agent loop calls 'musehub_helper.py claim' directly, or pass --claim-cmd)
* * * * * ${RUN_AS} /bin/bash -c 'set -a && source ${ENV_FILE} && set +a && ${HELPER_DST} node-heartbeat >/dev/null 2>&1'
CRON_EOF
else
  ESCAPED_CLAIM_CMD="$(printf '%s' "$CLAIM_CMD" | sed "s/'/'\\\\''/g")"
  cat << CRON_EOF > "$CRON_FILE"
SHELL=/bin/bash
PATH=/usr/local/bin:/usr/bin:/bin
# 1. Node liveness heartbeat (every minute)
* * * * * ${RUN_AS} /bin/bash -c 'set -a && source ${ENV_FILE} && set +a && ${HELPER_DST} node-heartbeat >/dev/null 2>&1'
# 2. Task queue polling + runner invocation (silent exit 0 on HTTP 204 / 409 node_busy / 429)
* * * * * ${RUN_AS} /bin/bash -c 'set -a && source ${ENV_FILE} && set +a && flock -n /var/lock/musehub-claim.lock ${HELPER_DST} claim --on-task-cmd "'"${ESCAPED_CLAIM_CMD}"'"'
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

CRON_MODE="heartbeat-only"
if [[ "$NO_CLAIM_CRON" -eq 0 && -n "$CLAIM_CMD" ]]; then
  CRON_MODE="heartbeat+claim-cmd"
fi
echo "Bootstrap complete for $NODE_ID (run_as: ${RUN_AS}, cron mode: ${CRON_MODE}, /claim untouched)."
