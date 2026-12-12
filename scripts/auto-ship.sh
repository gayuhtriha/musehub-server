#!/usr/bin/env bash
set -euo pipefail

# MuseHub Control Plane — Fail-Fast Release & Secret Sync Pipeline
# Order:
#  1. Verify repo & working tree (no forbidden untracked secret files)
#  2. npm run typecheck
#  3. npm test
#  4. Comprehensive secret audit (staged/tracked files + .git/config)
#  5. git commit (if needed) + git push origin main via temp GIT_ASKPASS (0700 + trap)
#  6. npx wrangler deploy (from committed/pushed HEAD)
#  7. Verify GET /v1/health
#  8. Sync GitHub Secret MUSEHUB_CREDENTIALS_JSON via REST API (curl -K - stdin + NaCl sealed box)

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

export PATH="/tmp/node22/bin:$PATH"
export XDG_CONFIG_HOME="${XDG_CONFIG_HOME:-/tmp/.config}"
export npm_config_cache="${npm_config_cache:-/tmp/.npm-cache}"

VAULT_DIR="${MUSEHUB_VAULT_DIR:-/tmp/.musehub-vault}"
CREDS_FILE="${MUSEHUB_CREDENTIALS_FILE:-$VAULT_DIR/musehub-credentials.json}"
CF_ENV_FILE="${CLOUDFLARE_ENV_FILE:-$VAULT_DIR/cloudflare.env}"
GH_ENV_FILE="${GITHUB_ENV_FILE:-$VAULT_DIR/github.env}"
WORKER_URL="${MUSEHUB_WORKER_URL:-https://musehub-server.contentfactorywa.workers.dev}"
GH_OWNER="${GITHUB_USERNAME:-gayuhtriha}"
GH_REPO="${GITHUB_REPO_NAME:-musehub-server}"
UA="Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"

ASKPASS_SCRIPT=""
cleanup() {
  if [[ -n "$ASKPASS_SCRIPT" && -f "$ASKPASS_SCRIPT" ]]; then
    rm -f "$ASKPASS_SCRIPT"
  fi
}
trap cleanup EXIT INT TERM

echo "[1/8] Checking repository & working tree..."
if [[ ! -d .git ]]; then
  echo "ERROR: Not a git repository: $REPO_ROOT" >&2
  exit 1
fi

# Block forbidden secret files from ever being tracked or staged
if git ls-files | grep -E '(\.env$|credentials.*\.json$|\.secret$|\.dev\.vars$)' >/dev/null 2>&1; then
  echo "ERROR: Secret-like file is tracked in git!" >&2
  exit 1
fi
if git status --porcelain | grep -E '(\.env$|credentials.*\.json$|\.secret$|\.dev\.vars$)' >/dev/null 2>&1; then
  echo "ERROR: Secret-like file detected in working tree!" >&2
  exit 1
fi

echo "[2/8] Running npm run typecheck..."
npm run typecheck

echo "[3/8] Running npm test..."
npm test

echo "[4/8] Running comprehensive secret audit..."
SECRET_PATTERN='(mh_op_[A-Za-z0-9_]{8,}|mh_n_[A-Za-z0-9_]{8,}|ghp_[A-Za-z0-9]{10,}|github_pat_[A-Za-z0-9_]{10,}|cfut_[A-Za-z0-9_]{10,})'
if git grep -E "$SECRET_PATTERN" -- ':!test/*' ':!fixtures/*' >/dev/null 2>&1; then
  echo "ERROR: Potential secret token found in tracked files!" >&2
  exit 1
fi
if git diff --cached -U0 | grep -E "^\+.*${SECRET_PATTERN}" >/dev/null 2>&1; then
  echo "ERROR: Potential secret token found in staged diff!" >&2
  exit 1
fi
if grep -E '(ghp_|github_pat_|cfut_|x-access-token:)' .git/config >/dev/null 2>&1; then
  echo "ERROR: Token found in .git/config!" >&2
  exit 1
fi
echo "Secret audit passed (clean)."

echo "[5/8] Committing & pushing to origin main..."
if [[ -f "$GH_ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$GH_ENV_FILE"
  set +a
fi

if [[ -z "${GITHUB_TOKEN:-}" ]]; then
  echo "ERROR: GITHUB_TOKEN is required (env or $GH_ENV_FILE) for git push & secret sync." >&2
  exit 1
fi

if [[ -n "$(git status --porcelain)" ]]; then
  git add -A
  COMMIT_MSG="${1:-chore(wave1): release musehub-server updates}"
  git commit -m "$COMMIT_MSG"
fi

COMMIT_SHA="$(git rev-parse HEAD)"
echo "Prepared commit: $COMMIT_SHA"

ASKPASS_SCRIPT="$(mktemp /tmp/.git-askpass.XXXXXX)"
chmod 0700 "$ASKPASS_SCRIPT"
cat << 'ASKPASS_EOF' > "$ASKPASS_SCRIPT"
#!/usr/bin/env bash
case "$1" in
  *Username*) printf '%s\n' "${GITHUB_USERNAME:-gayuhtriha}" ;;
  *Password*) printf '%s\n' "${GITHUB_TOKEN}" ;;
  *) printf '\n' ;;
esac
ASKPASS_EOF

GIT_TERMINAL_PROMPT=0 GIT_ASKPASS="$ASKPASS_SCRIPT" GITHUB_USERNAME="$GH_OWNER" GITHUB_TOKEN="$GITHUB_TOKEN" \
  git push origin main

echo "[6/8] Deploying committed HEAD ($COMMIT_SHA) with wrangler..."
if [[ -f "$CF_ENV_FILE" ]]; then
  set -a
  # shellcheck disable=SC1090
  source "$CF_ENV_FILE"
  set +a
fi
npx wrangler deploy

echo "[7/8] Verifying live health endpoint..."
HEALTH_STATUS="$(curl -sS -o /tmp/.musehub-health.json -w '%{http_code}' -H "User-Agent: $UA" "$WORKER_URL/v1/health")"
if [[ "$HEALTH_STATUS" != "200" ]]; then
  echo "ERROR: Health check failed with HTTP $HEALTH_STATUS" >&2
  rm -f /tmp/.musehub-health.json
  exit 1
fi
cat /tmp/.musehub-health.json
echo ""
rm -f /tmp/.musehub-health.json

echo "[8/8] Syncing GitHub Secret MUSEHUB_CREDENTIALS_JSON..."
if [[ ! -f "$CREDS_FILE" ]]; then
  echo "ERROR: Credentials file missing: $CREDS_FILE" >&2
  exit 1
fi

# Verify all 5 nodes CTR-01..CTR-05 exist in credentials JSON before syncing
python3 - "$CREDS_FILE" << 'PY_CHECK'
import json, sys
creds = json.load(open(sys.argv[1]))
missing = [n for n in ["CTR-01", "CTR-02", "CTR-03", "CTR-04", "CTR-05"] if n not in creds.get("nodes", {})]
if missing:
    raise SystemExit(f"Missing nodes in credentials JSON: {missing}")
if not creds.get("operator", {}).get("api_key"):
    raise SystemExit("Missing operator.api_key in credentials JSON")
print("Verified credentials JSON contains operator + CTR-01..CTR-05.")
PY_CHECK

PUB_JSON="$(printf 'url = "https://api.github.com/repos/%s/%s/actions/secrets/public-key"\nheader = "Authorization: Bearer %s"\nheader = "Accept: application/vnd.github+json"\nheader = "X-GitHub-Api-Version: 2022-11-28"\nheader = "User-Agent: %s"\n' \
  "$GH_OWNER" "$GH_REPO" "$GITHUB_TOKEN" "$UA" | curl -sS -K -)"

ENCRYPTED_PAYLOAD="$(python3 - "$PUB_JSON" "$CREDS_FILE" << 'PY_ENC'
import base64, json, sys
from nacl import encoding, public

pub = json.loads(sys.argv[1])
if "key" not in pub or "key_id" not in pub:
    raise SystemExit(f"Failed fetching GitHub Actions public key: {pub}")
secret_raw = open(sys.argv[2], "rb").read()
pk = public.PublicKey(pub["key"].encode("utf-8"), encoding.Base64Encoder())
sealed = public.SealedBox(pk).encrypt(secret_raw)
print(json.dumps({
    "encrypted_value": base64.b64encode(sealed).decode("ascii"),
    "key_id": pub["key_id"],
}))
PY_ENC
)"

SECRET_PUT_CODE="$(printf 'url = "https://api.github.com/repos/%s/%s/actions/secrets/MUSEHUB_CREDENTIALS_JSON"\nrequest = "PUT"\nheader = "Authorization: Bearer %s"\nheader = "Accept: application/vnd.github+json"\nheader = "X-GitHub-Api-Version: 2022-11-28"\nheader = "Content-Type: application/json"\nheader = "User-Agent: %s"\n' \
  "$GH_OWNER" "$GH_REPO" "$GITHUB_TOKEN" "$UA" | curl -sS -o /dev/null -w '%{http_code}' -K - --data-binary "$ENCRYPTED_PAYLOAD")"

if [[ "$SECRET_PUT_CODE" != "201" && "$SECRET_PUT_CODE" != "204" ]]; then
  echo "ERROR: Failed syncing MUSEHUB_CREDENTIALS_JSON (HTTP $SECRET_PUT_CODE)" >&2
  exit 1
fi

echo "GitHub Secret MUSEHUB_CREDENTIALS_JSON synced cleanly (HTTP $SECRET_PUT_CODE)."
echo "AUTO-SHIP COMPLETE. Commit: $COMMIT_SHA"
