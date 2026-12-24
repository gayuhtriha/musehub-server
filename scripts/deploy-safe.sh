#!/usr/bin/env bash
# Deploy produksi rutin MuseHub — preflight aman sebelum wrangler deploy.
# Bootstrap awal / rotasi secret tetap memakai scripts/deploy-prod-auto.sh.
#
# Usage:
#   bash scripts/deploy-safe.sh [--dry-run] [--allow-dirty]
#
# GIT_COMMIT dan BUILD_ID disuntikkan lewat --var; Wrangler menggabungkan --var
# dengan [vars] di wrangler.toml dan semua bindings tetap utuh.
set -euo pipefail
cd "$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

DRY_RUN=false
ALLOW_DIRTY=false
for arg in "$@"; do
  case "$arg" in
    --dry-run) DRY_RUN=true ;;
    --allow-dirty) ALLOW_DIRTY=true ;;
    *)
      echo "Argumen tidak dikenal: $arg (didukung: --dry-run --allow-dirty)" >&2
      exit 2
      ;;
  esac
done

echo "=== 1. Preflight Git ==="
if [ "$ALLOW_DIRTY" = false ] && [ -n "$(git status --porcelain)" ]; then
  echo "Working tree kotor. Commit/stash perubahan sebelum deploy produksi." >&2
  exit 1
fi
BRANCH="$(git rev-parse --abbrev-ref HEAD)"
if [ "$DRY_RUN" = false ] && [ "$BRANCH" != "main" ]; then
  echo "Deploy produksi rutin hanya dari branch main (sekarang: $BRANCH)." >&2
  exit 1
fi
if [ "$DRY_RUN" = true ]; then
  echo "Mode dry-run: branch=${BRANCH} (tidak ada deploy/upload)."
fi

echo "=== 2. Typecheck ==="
npm run typecheck

echo "=== 3. Test ==="
npm test -- --testTimeout=30000

GIT_COMMIT_VALUE="${GIT_COMMIT:-$(git rev-parse HEAD)}"
BUILD_ID_VALUE="${BUILD_ID:-$(date -u +%Y%m%dT%H%M%SZ)-$(git rev-parse --short=12 HEAD)}"

echo "=== 4. Deploy Produksi (${DRY_RUN}) ==="
echo "GIT_COMMIT=${GIT_COMMIT_VALUE} BUILD_ID=${BUILD_ID_VALUE}"
WRANGLER_ARGS=(
  deploy
  --env=""
  --keep-vars
  --var "GIT_COMMIT:${GIT_COMMIT_VALUE}"
  --var "BUILD_ID:${BUILD_ID_VALUE}"
)
if [ "$DRY_RUN" = true ]; then
  WRANGLER_ARGS+=(--dry-run)
fi
npx wrangler "${WRANGLER_ARGS[@]}"

if [ "$DRY_RUN" = true ]; then
  echo "=== 5. Smoke Health dilewati (dry-run) ==="
  exit 0
fi

echo "=== 5. Smoke Health ==="
WORKER_URL="${MUSEHUB_URL:-https://musehub-server.contentfactorywa.workers.dev}"
curl -fsS -A "Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)" \
  "${WORKER_URL%/}/v1/health"
echo ""
