# DECISIONS.md — Architecture Decision Records (MuseHub Lite)

Catatan keputusan arsitektur yang mengikat pengembangan `musehub-server`. Perubahan pada keputusan berstatus **Accepted** memerlukan ADR baru dan persetujuan GAYUH di `main`.

---

## ADR-001: Pivot ke MuseHub Lite (Hub-and-Spoke)
- **Tanggal:** 22 Desember 2026
- **Status:** Accepted
- **Konteks:** Skema V2.2 sebelumnya memecah satu proyek ke banyak akun pekerja dengan *pool* bersama, *auto-rollover*, *fencing* lintas VM, dan outbox Vectorize. Kompleksitas tumbuh jauh lebih cepat daripada validasi operasional lapangan.
- **Keputusan:**
  - Mengunci arsitektur resmi menjadi **MuseHub Lite**: `1 project = 1 workstream = 1 akun pekerja` (`CTR-02..CTR-05`) tuntas dari awal sampai selesai di VM yang sama.
  - `CTR-01` menjadi Manajer satu pintu untuk pengguna dan persetujuan level proyek.
  - Membekukan fitur V2.2 (*auto-rollover*, failover pool otomatis `CTR-05`, outbox/retry Vectorize + promosi memori `candidate`, migrasi `storage_key` artefak lama) sampai V1 berjalan stabil pada proyek nyata.
- **Konsekuensi:** Kode control plane jauh lebih ramping, isolasi konteks tiap proyek terjaga alami, dan beban pemeliharaan turun drastis.

---

## ADR-002: Pensiunkan Daemon `nohup` & Cron 5 Menitan (Temuan Gate T+48)
- **Tanggal:** 18–22 Desember 2026
- **Status:** Accepted
- **Konteks:** Audit Gate T+48 pada `CTR-05` (18 Des 2026) membuktikan:
  1. VM Meta Muse bersifat *ephemeral* (terjadi reboot/replacement baru pada 18 Des 20:30 WIB), sedangkan `/home/hatch/` persisten.
  2. Daemon Python `setsid nohup` (`wake-watch`, PID 3274) mati dalam ~1 jam 39 menit.
  3. Jadwal *Scheduled Task* 5 menitan yang tersisa membakar **+5% kuota/hari**; setelah dicabut, konsumsi idle turun ke **+0% selama ~21 jam** (diam di 21%).
  4. Primitif native `hooks.add` (`source "$HATCH_HOOK_RUNTIME"`, `silent`/`wake`) tersedia di runtime Muse.
- **Keputusan:**
  - Memensiunkan permanen daemon `nohup` dan melarang `Scheduled Task`/`Goal` polling 5 menitan.
  - Menetapkan **Tiket #0** (uji `hooks.add` 90–120 menit pada `CTR-05`) sebagai gerbang wajib sebelum mengubah mekanisme *wake/claim* di backend:
    - **Jalur A (jika lulus 0% delta kuota saat idle):** Gunakan 1 skrip Bash `hooks.add` menembak endpoint wake-only ringan (`GET /v1/wake/:role`).
    - **Jalur B (jika hook ikut tidur saat VM hibernate):** Gunakan `cron.add` super-jarang (jam kerja) atau *manual wake* dengan protokol server yang sama.
- **Konsekuensi:** Server wajib melacak `wake_mode` (`hook` | `cron` | `manual`) dan `last_inbox_poll_at`, bukan asumsi kaku `last_seen_at <= 15 menit`.

---

## ADR-003: Tolak Muse Network untuk Koordinasi Internal `CTR-01..05`
- **Tanggal:** 22 Desember 2026
- **Status:** Accepted
- **Konteks:** Meta meluncurkan Muse Network & Shared Spaces pada 21 Desember 2026. Dilakukan evaluasi apakah Muse Network dapat menggantikan `musehub-server`.
- **Keputusan:**
  - **Tidak memakai Muse Network** untuk koordinasi internal `CTR-01..05`.
  - `musehub-server` tetap menjadi *control plane* tunggal dan sumber kebenaran otoritatif.
  - Muse Network bersifat opsional hanya untuk komunikasi dengan manusia nyata (klien/developer), dan Shared Spaces hanya untuk papan non-sensitif (bukan ledger atau approval otoritatif).
- **Alasan:** Koneksi Muse Network mewajibkan pertemanan Facebook atau saling mengikuti Instagram dua arah (rapuh untuk 5 akun headless satu operator), belum menyediakan API/Webhook/SDK developer, dan mekanisme reviewer-nya berbasis model (*models checking models*), bukan *hard enforcement* (tidak menjamin *idempotency*, isolasi proyek, atau audit di luar VM).

---

## ADR-004: Protokol Komunikasi Dua Arah `node_messages` v1 di `ControlPlaneDO`
- **Tanggal:** 22 Desember 2026
- **Status:** Accepted (Implementasi: Tiket #2)
- **Konteks:** Pola lama baru satu arah (`CTR-01` membuat task -> pekerja membalas hasil). Pekerja perlu mengirim progres, bertanya, atau meminta persetujuan ke `CTR-01` tanpa menunggu task baru, namun tetap bebas dari *ping-pong loop* LLM yang membakar kuota.
- **Keputusan:** Merancang protokol sebagai **Structured Mailbox State Machine** di dalam tabel `node_messages` (SQLite `ControlPlaneDO`), bukan obrolan bebas dan bukan broker terpisah:
  - **Kolom inti:** `id`, `thread_id`, `project_id`, `workstream_id`, `mission_id`, `task_id`, `seq` (monotonik per thread), `from_role`, `to_role`, `kind`, `idempotency_key` (`UNIQUE` per thread), `summary` (<= 500 karakter), `payload_json`, `sha256`, `state` (`pending` | `delivered` | `acked` | `revoked`), `created_at`, `acked_at`, `revoked_at`.
  - **Batas payload:** `payload_json <= 4 KB` (tolak `413 Payload Too Large` bila lewat). Artefak besar wajib disimpan di R2 dan dirujuk lewat `artifact_refs` + `sha256`.
  - **Enum `kind` tertutup (7 nilai):** `ASSIGN`, `PROGRESS`, `APPROVAL_REQ`, `QUESTION`, `DECISION`, `HANDOFF_DONE`, `FAILED`.
  - **Selective Wake:** `PROGRESS` dicatat diam-diam tanpa menaikkan `wake_epoch` penerima (**0 token bangun**). `ASSIGN`, `APPROVAL_REQ`, `QUESTION`, `DECISION`, `HANDOFF_DONE`, dan `FAILED` menaikkan `wake_epoch` yang menumpang di `GET /v1/wake/:role` (mendukung `ETag`/`304`).
  - **Retensi & Keamanan:** Pesan `pending` **tidak hangus otomatis dalam 24 jam** (bertahan sampai `acked`/`revoked` agar tidak hilang saat node *cooldown*; SLA macet dipantau oleh Cron Trigger). TTL pembersihan (7–14 hari) hanya berlaku untuk pesan `acked`. Validasi memakai JSON Schema ketat + regex *secret scrubber* deterministik (tanpa LLM reviewer).
  - **Anti-Loop:** Batas keras `max_auto_turns = 3` per siklus pertanyaan/approval; melewati batas wajib eskalasi ke manusia (`GAYUH`).
  - **Isolasi:** Verifikasi ketat `project_id + workstream_id` (*fail-closed*), tolak parameter filter tak dikenal dengan `400`.

---

## ADR-005: Tata Kelola `CTR-01` Space Dev & Isolasi Ruang
- **Tanggal:** 22 Desember 2026
- **Status:** Accepted
- **Konteks:** Melibatkan `CTR-01` sebagai *Engineering Runner* mempercepat perbaikan bug nyata yang dialaminya sendiri, namun membuka risiko *confused deputy* (prompt injection dari konten publik di Main Chat) dan kanibalisasi kuota Manajer.
- **Keputusan:**
  - Memisahkan secara keras **Main Chat / Side Chat non-Dev** (dilarang aksi tulis GitHub/Cloudflare) dari **Space Dev** (`Side Dev Only`).
  - Mengunci akses di level platform: GitHub *Branch Protection* pada `main` (PR-only, 1 repo `musehub-server`) dan Cloudflare *Scoped Token* khusus `staging + monitoring` via Secure Vault.
  - Merge ke `main`, deploy produksi, perubahan secret, dan penghapusan resource tetap eksklusif di tangan GAYUH melalui WSL.
  - Menerapkan rem kuota coding pada batas sisa kuota mingguan `< 40%`.

---

## ADR-006: Monitoring 24/7 Nol Token via Cloudflare Cron Trigger
- **Tanggal:** 22 Desember 2026
- **Status:** Accepted (Implementasi: Tiket #3)
- **Konteks:** Menjalankan monitoring 24/7 di dalam akun Meta Muse membakar kuota mingguan dan tidak andal karena VM *ephemeral*.
- **Keputusan:** Memindahkan deteksi 24/7 sepenuhnya ke **Cloudflare Cron Trigger** (`scheduled()` di `musehub-server`) untuk memeriksa `/health`, node macet sesuai `wake_mode`, serta pesan `APPROVAL_REQ`/`pending` yang melewati SLA. Notifikasi keluar hanya dikirim saat terjadi transisi status (`OK` <-> `DEGRADED`) untuk menghindari *alert fatigue* dan menjaga konsumsi token Muse tetap **0**.

---

## ADR-007: Pemisahan Dua Jenis Persetujuan (*Approval*)
- **Tanggal:** 22 Desember 2026
- **Status:** Accepted
- **Konteks:** Pengujian menunjukkan ada dua lapisan persetujuan yang sifatnya berbeda di Meta Muse.
- **Keputusan:**
  - **Persetujuan level proyek (`APPROVAL_REQ` / `waiting_approval`):** Ditangani lewat `musehub-server`. `CTR-01` dapat memutuskan otomatis untuk hal internal dalam ruang lingkup yang sudah disetujui, dan wajib eskalasi ke GAYUH untuk perubahan ruang lingkup, biaya, atau aksi eksternal/publik.
  - **Pop-up konfirmasi Connector native Meta Muse:** Tidak dapat disetujui lintas akun lewat server. Pekerja `CTR-02..CTR-05` dirancang agar tidak bergantung pada Connector native yang memicu pop-up interaktif.
