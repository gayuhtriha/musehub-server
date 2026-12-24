#!/usr/bin/env bash
# Deploy produksi rutin MuseHub — preflight aman sebelum wrangler deploy.
# Bootstrap awal / rotasi secret tetap memakai scripts/deploy-prod-auto.sh.
set -euo pipefail
cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

echo "=== 1. Preflight Git ==="
if [ -n "$(git status --porcelain)" ]; then
  echo "Working tree kotor. Commit/stash perubahan sebelum deploy produksi." >&2
  exit 1
fi
BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [ "$BRANCH" != "main" ]; then
  echo "Deploy produksi rutin hanya dari branch main (sekarang: $BRANCH)." >&2
  exit 1
fi

echo "=== 2. Typecheck ==="
npm run typecheck

echo "=== 3. Test ==="
npm test -- --testTimeout=30000

echo "=== 4. Deploy Produksi ==="
npx wrangler deploy

echo "=== 5. Smoke Health ==="
WORKER_URL="${MUSEHUB_URL:-https://musehub-server.contentfactorywa.workers.dev}"
curl -fsS -A "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)" \
  "${WORKER_URL%/}/v1/health"
echo ""
