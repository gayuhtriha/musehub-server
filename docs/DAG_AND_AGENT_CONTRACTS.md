# MuseHub Control Plane — DAG, State Machine & Inter-Agent Contracts (Pre-Audit v5.6)

Dokumen ini merangkum arsitektur orkestrasi DAG, aturan *state machine* hard-gate, isolasi `run_id`, dan kontrak antar-agen (`CTR-01` sampai `CTR-04`) pada `musehub-server` pasca-patch P0–P3. Seluruh contoh hanya menggunakan ID placeholder dan tidak memuat kredensial maupun token API.

---

## 1. Skema DAG & Isolasi `run_id`

### Atribut Tugas (`tasks`)
- `mission_id` (opsional): pengelompokan misi lintas eksekusi.
- `run_id` (opsional, direkomendasikan wajib untuk misi paralel): pengenal isolasi satu kali eksekusi (*run*).
- `depends_on` (`string[]`): daftar `task_id` prasyarat di *project* yang sama.
- `required_skills` (`string[]`): seluruh skill wajib yang harus dimiliki node pada saat `/claim`.
- `execution_method`: `NATIVE` | `EXTERNAL_API` | `BROWSER_AUTOMATION` | `LOCAL_RENDER`.

### Aturan Evaluasi Dependensi (`task_dependencies`)
Server memisahkan syarat dependensi berdasarkan `target_role` tugas hilir (`downstream`):
1. **Tugas QA (`target_role == "qa"`)**:
   - `required_status = "completed"`.
   - Terbuka (`queued`) segera setelah tugas produser (`CTR-02` / `CTR-03`) berstatus `completed` atau `approved`.
2. **Tugas Non-QA (`target_role != "qa"`)**:
   - `required_status = "approved"`.
   - Tetap tertahan (`blocked`) hingga seluruh prasyaratnya berstatus `approved` **dengan** `qa_status = "approved"` dan `quality_score IS NOT NULL` (minimal `min_quality_threshold`, default `80.0`).

### Isolasi Antar-Run (`run_id`)
- **Tasks & Missions**: `GET /v1/tasks?run_id=...` dan `POST /v1/tasks/batch-status` memfilter tugas secara ketat berdasarkan `run_id`.
- **Artifacts (R2)**: Jika `run_id` tersedia (baik dari payload maupun tugas induk), kunci R2 otomatis di-namespace ke:
  `projects/{project_id}/runs/{run_id}/artifacts/{artifact_id}`
- **Memory & Vectorize**: `memory_entries` menyimpan `run_id`, dan `POST /v1/memory/search` mendukung `filters.run_id` sehingga konteks antar-run paralel tidak saling bocor.

---

## 2. State Machine & Server Hard Gate

```text
  [createTask]
       │
       ├──(depends_on belum terpenuhi)──▶ blocked
       │                                      │
       │                        (upstream completed/approved)
       ▼                                      ▼
    queued ◀──────────────────────────────────┘
       │
       ├──(POST /v1/tasks/claim: hard-gate cek deps & required_skills)
       ▼
    running ──(POST /v1/tasks/:id/heartbeat: phase, progress_pct)──▶ running
       │
       ├──(POST /v1/tasks/:id/complete)──▶ completed
       │                                      │
       │                         (jika target_role == "qa" & result memiliki decision)
       │                                      ▼
       │                        [Atomic QA Write-Back ke Upstream]
       │                         ├── APPROVED (score >= min) ─▶ upstream: approved
       │                         └── REVISION / REJECTED     ─▶ upstream: qa_status updated
       │
       └──(POST /v1/tasks/:id/cancel oleh planner/operator)──▶ cancelled | superseded
```

### Aturan Hard Gate Server
1. **Claim Hard Gate**: `POST /v1/tasks/claim` menolak klaim tugas yang masih berstatus `blocked` atau memiliki baris `task_dependencies` dengan `satisfied = 0` atau tugas upstream berstatus `blocked` / `cancelled` / `superseded`.
2. **Atomic QA Write-Back (`P0.1`)**: Saat `CTR-04` (`target_role == "qa"`) menyelesaikan tugas QA melalui `POST /v1/tasks/:id/complete` dengan `result.decision` (`APPROVED`, `REVISION_REQUESTED`, atau `REJECTED`) serta `result.quality_score` (`0–100`), server secara atomik di dalam satu transaksi Durable Object memperbarui `qa_status`, `quality_score`, dan `status = 'approved'` pada tugas produser yang dirujuk (`depends_on` / `parent_task_id` / `context.target_task_id`), lalu otomatis membuka (`unblock`) tugas hilir berikutnya. Endpoint eksplisit `POST /v1/tasks/:id/qa-review` tetap didukung penuh.
3. **Planner Cancel & Supersede (`P0.3`)**: Node dengan role `planner` (`CTR-01`) atau `operator` dapat memanggil `POST /v1/tasks/:id/cancel` dengan `{ "status": "superseded", "superseded_by_task_id": "tsk_...", "reason": "..." }`. Tugas `cancelled` dan `superseded` disembunyikan secara default pada `GET /v1/tasks` kecuali `include_terminal=true`.

---

## 3. Kontrak Antar-Agen (`CTR-01` – `CTR-04`)

| Node | Role | Tanggung Jawab Utama | Kontrak Output & Status |
| :--- | :--- | :--- | :--- |
| **`CTR-01`** | `planner` | Membuat misi (`run_id`), menyusun DAG `depends_on`, memantau progres via `POST /v1/tasks/batch-status`, dan membersihkan tiket usang via `cancel`/`superseded`. | Wajib menyertakan `run_id`, `required_skills`, dan `depends_on` yang valid; tidak perlu workaround soft-gate manual. |
| **`CTR-02`** | `research` | Riset & penyusunan blueprint/draf berdasarkan input & memori terfilter (`run_id` / `mission_type`). | Mengunggah artifact ke R2 (`runs/{run_id}`) dan memanggil `complete` (`status: completed`). Menunggu `CTR-04` melakukan QA sebelum `CTR-03` jalan. |
| **`CTR-03`** | `architecture` / `social_media` | Produksi aset visual/HTML-to-Image/caption sesuai blueprint yang sudah `approved`. | Melaporkan progres render via `heartbeat` (`phase`, `progress_pct`), memvalidasi panjang caption (`validate-caption --max-words 120`), dan menjaga Chromium flag aman (`--no-sandbox --disable-dev-shm-usage`). |
| **`CTR-04`** | `qa` | Audit blueprint (`CTR-02`) dan output final (`CTR-03`) terhadap ambang batas `quality_score >= 80.0`. | Menyelesaikan task QA dengan `decision` (`APPROVED` / `REVISION_REQUESTED` / `REJECTED`) dan `quality_score` numerik (`0–100`). Server otomatis menyinkronkan status ke tugas produser dan membuka tugas hilir. |
