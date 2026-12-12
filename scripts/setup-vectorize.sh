#!/usr/bin/env bash
set -euo pipefail

INDEX_NAME="${1:-musehub-memory-v1}"

echo "Creating Cloudflare Vectorize index: ${INDEX_NAME} (1024 dims, cosine)"
npx wrangler vectorize create "${INDEX_NAME}" \
  --dimensions=1024 \
  --metric=cosine

echo "Creating metadata indexes BEFORE any vector upsert (mandatory for filtering)..."
npx wrangler vectorize create-metadata-index "${INDEX_NAME}" \
  --property-name=project_id \
  --type=string

npx wrangler vectorize create-metadata-index "${INDEX_NAME}" \
  --property-name=scope \
  --type=string

npx wrangler vectorize create-metadata-index "${INDEX_NAME}" \
  --property-name=status \
  --type=string

echo "Vectorize index ${INDEX_NAME} is ready. Set VECTORIZE_INDEX_READY=\"true\" and MEMORY_SEARCH_MODE=\"vectorize\" in wrangler.toml."
