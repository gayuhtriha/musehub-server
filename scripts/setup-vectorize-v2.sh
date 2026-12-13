#!/usr/bin/env bash
set -euo pipefail

INDEX_NAME="${1:-musehub-memory-v2}"

echo "Creating Cloudflare Vectorize v2 index: ${INDEX_NAME} (1024 dims, cosine)"
npx wrangler vectorize create "${INDEX_NAME}" \
  --dimensions=1024 \
  --metric=cosine

echo "Creating 7 metadata indexes BEFORE any vector upsert (mandatory for filtering)..."
for prop in project_id scope status mission_type tool_used; do
  npx wrangler vectorize create-metadata-index "${INDEX_NAME}" \
    --property-name="${prop}" \
    --type=string
done

npx wrangler vectorize create-metadata-index "${INDEX_NAME}" \
  --property-name=sop_locked \
  --type=boolean

npx wrangler vectorize create-metadata-index "${INDEX_NAME}" \
  --property-name=quality_score \
  --type=number

echo "Vectorize index ${INDEX_NAME} is ready."
echo "Next: ensure wrangler.toml points to ${INDEX_NAME}, deploy, and run POST /v1/admin/memory/backfill-v2."
