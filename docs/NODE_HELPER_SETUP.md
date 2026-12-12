# Panduan Setup Node Helper (`CTR-02` & `CTR-05`)

## 1. Pemasangan `/etc/musehub/node.env`
Pada masing-masing VM Worker (`CTR-02`, `CTR-05`, atau `CTR-01`), buat direktori dan file konfigurasi dengan izin ketat:

```bash
sudo mkdir -p /etc/musehub /var/lib/musehub
sudo chmod 700 /etc/musehub /var/lib/musehub

sudo tee /etc/musehub/node.env >/dev/null << 'EOF'
MUSEHUB_API_URL="https://musehub-server.contentfactorywa.workers.dev"
MUSEHUB_NODE_ID="CTR-02"
MUSEHUB_NODE_KEY="mh_n_<prefix>_<secret>"
MUSEHUB_STATE_DIR="/var/lib/musehub"
EOF

sudo chmod 600 /etc/musehub/node.env
```

Pasang `clients/node-helper/musehub_helper.py` sebagai eksekusi sistem:
```bash
sudo install -m 0755 clients/node-helper/musehub_helper.py /usr/local/bin/musehub-helper
```

## 2. Protokol Cron / Hook Senyap (Anti-Bakar Kuota)
`musehub_helper.py claim` keluar dengan `exit 0` dan **0 byte stdout** ketika server mengembalikan `204`, `409 node_busy`, atau `429`. Cron hanya memicu sesi agen/LLM apabila `claim` menghasilkan JSON tugas non-kosong:

```cron
# Cek tugas setiap menit tanpa membangunkan LLM saat antrean kosong
* * * * * . /etc/musehub/node.env && OUT=$(/usr/local/bin/musehub-helper claim) && [ -n "$OUT" ] && /usr/local/bin/run-muse-worker "$OUT"
```

## 3. Alur Eksekusi Tugas & Memori Worker
1. **Cari Memori Terkait (Opsional):**
   `musehub-helper memory-search --project-id prj_mvp_01 --query "<topik tugas>"`
2. **Perpanjang Lease (Untuk Tugas Panjang):**
   `musehub-helper heartbeat --extend-secs 900 --note "progress"`
3. **Unggah Artefak (Jika Ada):**
   `musehub-helper upload-artifact --project-id prj_mvp_01 --task-id <id> --file out.md --title out.md --mime-type text/markdown --summary "Ringkasan"`
4. **Ajukan Kandidat Memori (Jika Ada Temuan Baru):**
   `musehub-helper memory-propose --project-id prj_mvp_01 --workstream backend --scope project --memory-type lesson_learned --title "..." --summary "..." --content "..." --source-task-id <id>`
5. **Selesaikan atau Gagalkan Tugas:**
   `musehub-helper complete --result-json '{"summary":"..."}' --tokens 120`
   atau `musehub-helper fail --reason "..." --quota-cooldown`

> **Keamanan `lease_token`:** `lease_token` tidak pernah dicetak ke stdout (`[REDACTED_IN_CHECKPOINT]`). Jika koneksi terputus saat `complete`/`fail`, `pending_submission` tersimpan atomik di checkpoint dan otomatis direkonsiliasi pada pemanggilan `claim` berikutnya.
