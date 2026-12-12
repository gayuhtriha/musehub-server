#!/usr/bin/env bash
set -euo pipefail
cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

export PATH="/tmp/node22/bin:$PATH"
export XDG_CONFIG_HOME="/tmp/.config"
export npm_config_cache="/tmp/.npm-cache"
mkdir -p /tmp/.config

VAULT_DIR="/tmp/.musehub-vault"
if [ ! -f "$VAULT_DIR/cloudflare.env" ]; then
  echo "Vault tidak ditemukan di $VAULT_DIR/cloudflare.env" >&2
  exit 1
fi

set -a
. "$VAULT_DIR/cloudflare.env"
set +a

echo "=== 1. Validasi Auth Cloudflare ==="
npx wrangler whoami

echo "=== 2. Provision R2 & Vectorize (Idempoten) ==="
npx wrangler r2 bucket create musehub-artifacts-prod 2>&1 || true
bash scripts/setup-vectorize.sh musehub-memory-v1 2>&1 || true

echo "=== 3. Verifikasi Typecheck ==="
npm run typecheck

echo "=== 4. Pasang Secrets Produksi ==="
SIGNING_SECRET="$(openssl rand -hex 32)"
BOOTSTRAP_TOKEN="$(openssl rand -hex 24)"

printf '%s' "$SIGNING_SECRET" | npx wrangler secret put MUSEHUB_ARTIFACT_SIGNING_SECRET
printf '%s' "$BOOTSTRAP_TOKEN" | npx wrangler secret put MUSEHUB_BOOTSTRAP_TOKEN

echo "=== 5. Deploy Worker & Tangkap URL ==="
DEPLOY_OUT="$(npx wrangler deploy 2>&1)"
echo "$DEPLOY_OUT"
WORKER_URL="$(echo "$DEPLOY_OUT" | grep -Eo 'https://[a-zA-Z0-9._-]+\.workers\.dev' | head -n 1)"
if [ -z "$WORKER_URL" ]; then
  echo "Gagal menangkap WORKER_URL dari output deploy" >&2
  exit 1
fi
echo "WORKER_URL=$WORKER_URL"

echo "=== 6. Bootstrap seed-mvp & Simpan ke Vault ==="
SEED_RESP_FILE="$(mktemp)"
SEED_STATUS="$(curl -sS -A "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)" -o "$SEED_RESP_FILE" -w '%{http_code}' -X POST "$WORKER_URL/v1/admin/seed-mvp" \
  -H "X-Bootstrap-Token: $BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{}')"

if [ "$SEED_STATUS" = "201" ] || [ "$SEED_STATUS" = "200" ]; then
  node -e '
    const fs = require("fs");
    const seed = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
    const out = {
      worker_url: process.argv[2],
      seeded_at: new Date().toISOString(),
      ...seed
    };
    fs.writeFileSync(process.argv[3], JSON.stringify(out, null, 2));
  ' "$SEED_RESP_FILE" "$WORKER_URL" "$VAULT_DIR/musehub-credentials.json"
  chmod 600 "$VAULT_DIR/musehub-credentials.json"
  echo "seed-mvp sukses (HTTP $SEED_STATUS), kredensial disimpan aman di $VAULT_DIR/musehub-credentials.json"
elif [ "$SEED_STATUS" = "409" ]; then
  echo "seed-mvp sudah pernah dijalankan sebelumnya (HTTP 409)"
else
  echo "seed-mvp gagal dengan HTTP $SEED_STATUS" >&2
  rm -f "$SEED_RESP_FILE"
  exit 1
fi
rm -f "$SEED_RESP_FILE"

echo "=== 7. Hapus Secret Bootstrap Sementara ==="
printf 'y\n' | npx wrangler secret delete MUSEHUB_BOOTSTRAP_TOKEN

echo "=== 8. Verifikasi Akhir /v1/health & /v1/dashboard/summary ==="
curl -sS -A "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)" "$WORKER_URL/v1/health"
echo ""

if [ -f "$VAULT_DIR/musehub-credentials.json" ]; then
  OP_KEY="$(node -e 'const d=require("fs").readFileSync(process.argv[1],"utf8"); console.log(JSON.parse(d).operator.api_key);' "$VAULT_DIR/musehub-credentials.json")"
  DASH_STATUS="$(curl -sS -A "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)" -o /dev/null -w '%{http_code}' "$WORKER_URL/v1/dashboard/summary" -H "Authorization: Bearer $OP_KEY")"
  echo "GET /v1/dashboard/summary -> HTTP $DASH_STATUS"
  if [ "$DASH_STATUS" != "200" ]; then
    exit 1
  fi
fi
