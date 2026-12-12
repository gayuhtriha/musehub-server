# Panduan Setup & Deploy MuseHub Control Plane v5.5.5 (Cloudflare)

## 1. Prasyarat
- Akun Cloudflare dengan Workers (Paid atau Free; Durable Objects SQLite tersedia pada Free Plan).
- Node.js 20+ dan `wrangler` terautentikasi (`npx wrangler login`).

## 2. Mode Fase 0 (Tanpa R2 & Tanpa Vectorize)
Konfigurasi default di `wrangler.toml` sudah siap untuk Fase 0:
- `ARTIFACT_STORAGE_MODE = "phase0_do"` (SQLite BLOB maks 2 MB, MIME teks)
- `MEMORY_SEARCH_MODE = "fts5"` (SQLite FTS5 BM25)
- `VECTORIZE_INDEX_READY = "false"`

Pasang 2 secret wajib (dan 1 secret opsional untuk rotasi HMAC):
```bash
npx wrangler secret put MUSEHUB_BOOTSTRAP_TOKEN
npx wrangler secret put MUSEHUB_ARTIFACT_SIGNING_SECRET
# Opsional saat rotasi kunci HMAC:
npx wrangler secret put MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV
```

Deploy ke Cloudflare:
```bash
npx wrangler deploy
```

Bootstrap data MVP (operator, node `CTR-01`, `CTR-02`, `CTR-05`, dan project default):
```bash
curl -X POST https://<worker-url>/v1/admin/seed-mvp \
  -H "X-Bootstrap-Token: <MUSEHUB_BOOTSTRAP_TOKEN>"
```
Simpan kunci `mh_op_...` dan `mh_n_...` yang dikembalikan (hanya ditampilkan sekali).

## 3. Naik ke Mode Produksi (R2 + Vectorize + Workers AI)
1. Buat bucket R2:
   ```bash
   npx wrangler r2 bucket create musehub-artifacts
   ```
2. Buat indeks Vectorize beserta 3 metadata index **sebelum** ada upsert:
   ```bash
   bash scripts/setup-vectorize.sh musehub-memory-v1
   ```
3. Aktifkan binding `ARTIFACTS_R2`, `MEMORY_VECTORIZE`, dan `[ai]` di `wrangler.toml`, lalu ubah:
   - `ARTIFACT_STORAGE_MODE = "r2"`
   - `MEMORY_SEARCH_MODE = "vectorize"`
   - `VECTORIZE_INDEX_READY = "true"`
4. Deploy ulang: `npx wrangler deploy`.

## 4. Penting: Nonaktifkan Bot Fight Mode pada Zona API
Jika memakai custom domain di zona Cloudflare untuk API MuseHub, **nonaktifkan Bot Fight Mode / Super Bot Fight Mode** (atau buat WAF Skip Rule untuk `/v1/*`). Bot Fight Mode dapat memblokir request non-browser dari Custom Connector Muse dan klien Android MuseHub Studio dengan tantangan JS `403`.
