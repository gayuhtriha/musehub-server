export const CONTROL_PLANE_SCHEMA_SQL = `
PRAGMA foreign_keys = ON;

CREATE TABLE IF NOT EXISTS projects (
  id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active', 'paused', 'completed', 'archived')),
  token_budget INTEGER NOT NULL DEFAULT 0,
  token_reserved INTEGER NOT NULL DEFAULT 0,
  token_used INTEGER NOT NULL DEFAULT 0,
  artifact_bytes_used INTEGER NOT NULL DEFAULT 0,
  policy_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_projects_list ON projects(status, created_at DESC, id DESC);

CREATE TABLE IF NOT EXISTS cluster_state (
  id TEXT PRIMARY KEY DEFAULT 'global',
  workload_mode TEXT NOT NULL DEFAULT 'LIGHT_ROUTINE'
    CHECK (workload_mode IN ('HEAVY_DISCOVERY', 'LIGHT_ROUTINE')),
  heartbeat_ttl_secs INTEGER NOT NULL DEFAULT 420,
  stale_ttl_secs INTEGER NOT NULL DEFAULT 900,
  elastic_node_id TEXT NOT NULL DEFAULT 'CTR-05',
  elastic_scale_down INTEGER NOT NULL DEFAULT 1,
  heavy_queue_threshold INTEGER NOT NULL DEFAULT 3,
  reason TEXT NOT NULL DEFAULT '',
  updated_by TEXT NOT NULL DEFAULT 'system',
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS nodes (
  id TEXT PRIMARY KEY,
  role TEXT NOT NULL,
  label TEXT,
  status TEXT NOT NULL CHECK (status IN ('active', 'online', 'idle', 'busy', 'cooldown', 'offline', 'disabled')),
  protocol_version INTEGER NOT NULL DEFAULT 1,
  skill_version TEXT NOT NULL DEFAULT 'v1',
  quota_state TEXT NOT NULL DEFAULT 'ok',
  skills_json TEXT NOT NULL DEFAULT '[]',
  capabilities_json TEXT NOT NULL DEFAULT '{}',
  elastic_only INTEGER NOT NULL DEFAULT 0,
  scale_state TEXT NOT NULL DEFAULT 'active' CHECK (scale_state IN ('active', 'scaled_down', 'cooldown')),
  api_key_hash TEXT NOT NULL,
  api_key_prefix TEXT NOT NULL,
  key_rotated_at TEXT,
  last_heartbeat_at TEXT,
  last_claim_at TEXT,
  last_seen_at TEXT,
  helper_version TEXT,
  helper_sha256 TEXT,
  cooldown_until TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS operators (
  id TEXT PRIMARY KEY,
  label TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('active', 'disabled')),
  api_key_hash TEXT NOT NULL,
  api_key_prefix TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS project_nodes (
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  node_id TEXT NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
  created_at TEXT NOT NULL,
  PRIMARY KEY (project_id, node_id)
);
CREATE INDEX IF NOT EXISTS idx_project_nodes_node ON project_nodes(node_id, project_id);

CREATE TABLE IF NOT EXISTS missions (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  run_id TEXT,
  title TEXT NOT NULL,
  objective TEXT NOT NULL,
  mission_type TEXT NOT NULL DEFAULT 'general',
  status TEXT NOT NULL DEFAULT 'draft'
    CHECK (status IN ('draft', 'pilot_running', 'pilot_pending_approval', 'active_routine', 'paused', 'completed', 'archived')),
  pilot_task_id TEXT,
  sop_locked INTEGER NOT NULL DEFAULT 0,
  token_budget_total INTEGER NOT NULL DEFAULT 0,
  token_used_total INTEGER NOT NULL DEFAULT 0,
  created_by TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_missions_project ON missions(project_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS tasks (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  mission_id TEXT REFERENCES missions(id) ON DELETE SET NULL,
  run_id TEXT,
  parent_task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
  idempotency_key TEXT,
  protocol_version INTEGER NOT NULL DEFAULT 1,
  context_hash TEXT NOT NULL,
  allow_cache INTEGER NOT NULL DEFAULT 0,
  cache_expires_at TEXT,
  target_role TEXT NOT NULL,
  failover_eligible INTEGER NOT NULL DEFAULT 0,
  assigned_node_id TEXT REFERENCES nodes(id),
  status TEXT NOT NULL CHECK (status IN ('blocked', 'queued', 'accepted', 'running', 'waiting_approval', 'completed', 'approved', 'failed', 'timeout', 'quota_cooldown', 'dead_letter', 'cancelled', 'superseded')),
  side_effect_risk TEXT NOT NULL CHECK (side_effect_risk IN ('none', 'external_read', 'external_write', 'irreversible')),
  priority INTEGER NOT NULL DEFAULT 50,
  objective TEXT NOT NULL,
  context_json TEXT NOT NULL DEFAULT '{}',
  acceptance_json TEXT NOT NULL DEFAULT '[]',
  constraints_json TEXT NOT NULL DEFAULT '[]',
  required_skills_json TEXT NOT NULL DEFAULT '[]',
  execution_method TEXT NOT NULL DEFAULT 'NATIVE' CHECK (execution_method IN ('NATIVE', 'EXTERNAL_API', 'BROWSER_AUTOMATION', 'LOCAL_RENDER')),
  fallback_method TEXT CHECK (fallback_method IN ('NATIVE', 'EXTERNAL_API', 'BROWSER_AUTOMATION', 'LOCAL_RENDER')),
  fallback_config_json TEXT NOT NULL DEFAULT '{}',
  output_limit_words INTEGER NOT NULL DEFAULT 800,
  token_budget INTEGER NOT NULL DEFAULT 0,
  max_token_budget INTEGER NOT NULL DEFAULT 0,
  reserved_tokens INTEGER NOT NULL DEFAULT 0,
  token_used INTEGER NOT NULL DEFAULT 0,
  is_pilot INTEGER NOT NULL DEFAULT 0,
  qa_status TEXT NOT NULL DEFAULT 'pending' CHECK (qa_status IN ('pending', 'approved', 'revision_requested', 'rejected')),
  quality_score REAL,
  lease_duration_secs INTEGER NOT NULL DEFAULT 900,
  max_runtime_secs INTEGER NOT NULL DEFAULT 3600,
  timeout_secs INTEGER,
  revision_count INTEGER NOT NULL DEFAULT 0,
  max_revisions INTEGER NOT NULL DEFAULT 3,
  started_at TEXT,
  attempt_count INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL DEFAULT 3,
  fencing_token INTEGER NOT NULL DEFAULT 0,
  lease_token_hash TEXT,
  lease_expires_at TEXT,
  result_hash TEXT,
  result_json TEXT,
  available_at TEXT NOT NULL,
  deadline_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_tasks_claim ON tasks(status, target_role, failover_eligible, available_at, priority DESC, created_at);
CREATE INDEX IF NOT EXISTS idx_tasks_project_list ON tasks(project_id, status, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_cursor_list ON tasks(status, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_tasks_active_node ON tasks(assigned_node_id, status, lease_expires_at);
CREATE INDEX IF NOT EXISTS idx_tasks_cache_lookup ON tasks(project_id, context_hash, status, cache_expires_at);
CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem ON tasks(project_id, COALESCE(run_id, ''), idempotency_key) WHERE idempotency_key IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tasks_run_id ON tasks(run_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS task_dependencies (
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  depends_on_task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  required_status TEXT NOT NULL DEFAULT 'approved' CHECK (required_status IN ('completed', 'approved')),
  satisfied INTEGER NOT NULL DEFAULT 0,
  satisfied_at TEXT,
  created_at TEXT NOT NULL,
  PRIMARY KEY (task_id, depends_on_task_id),
  CHECK (task_id != depends_on_task_id)
);
CREATE INDEX IF NOT EXISTS idx_task_deps_upstream ON task_dependencies(depends_on_task_id, satisfied);

CREATE TABLE IF NOT EXISTS task_events (
  id TEXT PRIMARY KEY,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  node_id TEXT,
  operator_id TEXT,
  event_type TEXT NOT NULL CHECK (event_type IN ('created','claim_hit','approval_decided','completed','failed','timeout','quota_cooldown','lease_expired','failover','dead_letter','waiting_approval','approval_expired','policy_blocked','budget_exceeded','qa_reviewed','dag_unblocked','needs_review','cancelled','superseded')),
  detail_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id, created_at);
CREATE INDEX IF NOT EXISTS idx_task_events_actionable ON task_events(event_type, created_at DESC);

CREATE TABLE IF NOT EXISTS node_routine_metrics (
  node_id TEXT NOT NULL REFERENCES nodes(id) ON DELETE CASCADE,
  bucket_hour TEXT NOT NULL,
  claim_empty INTEGER NOT NULL DEFAULT 0,
  claim_busy INTEGER NOT NULL DEFAULT 0,
  claim_hit INTEGER NOT NULL DEFAULT 0,
  heartbeat INTEGER NOT NULL DEFAULT 0,
  updated_at TEXT NOT NULL,
  PRIMARY KEY (node_id, bucket_hour)
);

CREATE TABLE IF NOT EXISTS artifacts (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  run_id TEXT,
  node_id TEXT NOT NULL REFERENCES nodes(id),
  kind TEXT NOT NULL,
  title TEXT NOT NULL,
  version INTEGER NOT NULL DEFAULT 1,
  mime_type TEXT NOT NULL,
  storage_backend TEXT NOT NULL CHECK (storage_backend IN ('do_blob', 'r2')),
  storage_key TEXT NOT NULL,
  sha256 TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  summary TEXT NOT NULL DEFAULT '',
  upload_status TEXT NOT NULL DEFAULT 'ready' CHECK (upload_status IN ('pending_upload', 'ready')),
  expires_at TEXT,
  created_at TEXT NOT NULL,
  UNIQUE(task_id, kind, version)
);
CREATE INDEX IF NOT EXISTS idx_artifacts_list ON artifacts(project_id, task_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS idx_artifacts_run_id ON artifacts(project_id, run_id, created_at DESC);

CREATE TABLE IF NOT EXISTS artifact_blobs (
  artifact_id TEXT PRIMARY KEY REFERENCES artifacts(id) ON DELETE CASCADE,
  content_blob BLOB NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS input_artifacts (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  mission_id TEXT REFERENCES missions(id) ON DELETE CASCADE,
  task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
  source_type TEXT NOT NULL CHECK (source_type IN ('DIRECT_UPLOAD', 'GOOGLE_DRIVE')),
  kind TEXT NOT NULL CHECK (kind IN ('pdf', 'image', 'video', 'document', 'gdrive_file', 'gdrive_folder')),
  title TEXT NOT NULL,
  mime_type TEXT NOT NULL,
  storage_backend TEXT NOT NULL CHECK (storage_backend IN ('r2', 'external_gdrive')),
  storage_key TEXT,
  sha256 TEXT,
  size_bytes INTEGER NOT NULL DEFAULT 0,
  upload_status TEXT NOT NULL DEFAULT 'ready' CHECK (upload_status IN ('pending_upload', 'ready')),
  drive_url TEXT,
  drive_file_id TEXT,
  extraction_metadata_json TEXT NOT NULL DEFAULT '{}',
  extraction_status TEXT NOT NULL DEFAULT 'pending' CHECK (extraction_status IN ('pending', 'ready', 'failed')),
  uploaded_by TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_input_artifacts_mission ON input_artifacts(mission_id, source_type, created_at DESC);

CREATE TABLE IF NOT EXISTS task_qa_reviews (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  mission_id TEXT REFERENCES missions(id) ON DELETE SET NULL,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  reviewer_node_id TEXT REFERENCES nodes(id),
  decision TEXT NOT NULL CHECK (decision IN ('APPROVED', 'REJECTED', 'REVISION_REQUESTED')),
  quality_score REAL NOT NULL CHECK (quality_score >= 0 AND quality_score <= 100),
  rubric_json TEXT NOT NULL DEFAULT '{}',
  notes TEXT NOT NULL DEFAULT '',
  sample_artifact_id TEXT REFERENCES artifacts(id) ON DELETE SET NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_qa_reviews_mission ON task_qa_reviews(mission_id, created_at ASC);
CREATE INDEX IF NOT EXISTS idx_qa_reviews_task ON task_qa_reviews(task_id, created_at DESC);

CREATE TABLE IF NOT EXISTS optimization_proposals (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  mission_id TEXT REFERENCES missions(id) ON DELETE SET NULL,
  proposer_node_id TEXT NOT NULL REFERENCES nodes(id),
  proposal_type TEXT NOT NULL CHECK (proposal_type IN ('EFFICIENCY_GAIN', 'QUALITY_UPGRADE', 'HYBRID_OPTIMIZATION')),
  title TEXT NOT NULL,
  sop_target_key TEXT NOT NULL,
  summary TEXT NOT NULL,
  efficiency_delta_json TEXT NOT NULL DEFAULT '{}',
  quality_delta REAL NOT NULL DEFAULT 0.0,
  quality_notes TEXT NOT NULL DEFAULT '',
  before_artifact_id TEXT NOT NULL REFERENCES artifacts(id),
  after_artifact_id TEXT NOT NULL REFERENCES artifacts(id),
  qa_verification_status TEXT NOT NULL DEFAULT 'PENDING_QA' CHECK (qa_verification_status IN ('PENDING_QA', 'VERIFIED_NO_REGRESSION', 'QA_REJECTED')),
  qa_reviewer_node_id TEXT REFERENCES nodes(id),
  qa_before_score REAL,
  qa_after_score REAL,
  qa_notes TEXT NOT NULL DEFAULT '',
  qa_verified_at TEXT,
  operator_status TEXT NOT NULL DEFAULT 'hidden' CHECK (operator_status IN ('hidden', 'pending', 'approved', 'rejected', 'revision_requested')),
  decided_by TEXT REFERENCES operators(id),
  decision_note TEXT NOT NULL DEFAULT '',
  decided_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_opt_proposals_inbox ON optimization_proposals(qa_verification_status, operator_status, created_at DESC);

CREATE TABLE IF NOT EXISTS approvals (
  id TEXT PRIMARY KEY,
  project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  action TEXT NOT NULL,
  scope TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('pending', 'approved', 'rejected', 'expired', 'used')),
  requested_by TEXT NOT NULL,
  decided_by TEXT REFERENCES operators(id),
  expires_at TEXT NOT NULL,
  decided_at TEXT,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_approvals_list ON approvals(status, expires_at ASC, id ASC);

CREATE TABLE IF NOT EXISTS wake_epochs (
  role TEXT PRIMARY KEY,
  epoch INTEGER NOT NULL DEFAULT 1,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS memory_entries (
  id TEXT PRIMARY KEY,
  project_id TEXT REFERENCES projects(id) ON DELETE CASCADE,
  run_id TEXT,
  workstream TEXT NOT NULL,
  scope TEXT NOT NULL CHECK (scope IN ('project', 'shared_skill')),
  memory_type TEXT NOT NULL CHECK (memory_type IN ('decision', 'fact', 'lesson_learned', 'skill', 'preference', 'constraint', 'failure', 'open_question')),
  title TEXT NOT NULL,
  summary_compact TEXT NOT NULL,
  content TEXT NOT NULL,
  content_hash TEXT NOT NULL,
  source_task_id TEXT REFERENCES tasks(id) ON DELETE SET NULL,
  source_artifact_id TEXT REFERENCES artifacts(id) ON DELETE SET NULL,
  author_node_id TEXT REFERENCES nodes(id) ON DELETE SET NULL,
  promoted_by TEXT,
  confidence REAL NOT NULL DEFAULT 0.7,
  usefulness_score REAL NOT NULL DEFAULT 0.0,
  usage_count INTEGER NOT NULL DEFAULT 0,
  mission_type TEXT NOT NULL DEFAULT 'general',
  tool_used TEXT NOT NULL DEFAULT 'native',
  sop_locked INTEGER NOT NULL DEFAULT 0,
  quality_score REAL NOT NULL DEFAULT 85.0,
  status TEXT NOT NULL CHECK (status IN ('candidate', 'active', 'superseded', 'expired', 'revoked')),
  superseded_by_id TEXT REFERENCES memory_entries(id) ON DELETE SET NULL,
  valid_from TEXT NOT NULL,
  valid_until TEXT,
  revalidate_at TEXT,
  candidate_expires_at TEXT,
  embedding_model TEXT NOT NULL DEFAULT '@cf/baai/bge-m3',
  embedding_version TEXT NOT NULL DEFAULT 'v1',
  embedding_dims INTEGER NOT NULL DEFAULT 1024,
  index_status TEXT NOT NULL DEFAULT 'pending' CHECK (index_status IN ('pending', 'indexed', 'stale', 'delete_pending', 'deleted', 'failed')),
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  CHECK ((scope = 'shared_skill' AND project_id IS NULL) OR (scope = 'project' AND project_id IS NOT NULL))
);
CREATE INDEX IF NOT EXISTS idx_memory_lookup ON memory_entries(project_id, scope, status, workstream, updated_at DESC);
CREATE INDEX IF NOT EXISTS idx_memory_dedup ON memory_entries(project_id, scope, content_hash, status);
CREATE INDEX IF NOT EXISTS idx_memory_expiry ON memory_entries(status, candidate_expires_at, valid_until);

CREATE VIRTUAL TABLE IF NOT EXISTS memory_fts USING fts5(
  memory_id UNINDEXED,
  memory_type UNINDEXED,
  title,
  workstream,
  summary_compact,
  content
);

CREATE TABLE IF NOT EXISTS memory_relations (
  id TEXT PRIMARY KEY,
  from_memory_id TEXT NOT NULL REFERENCES memory_entries(id) ON DELETE CASCADE,
  to_memory_id TEXT NOT NULL REFERENCES memory_entries(id) ON DELETE CASCADE,
  relation_type TEXT NOT NULL CHECK (relation_type IN ('supports', 'contradicts', 'supersedes', 'derived_from', 'applies_to')),
  created_by TEXT NOT NULL,
  created_at TEXT NOT NULL,
  UNIQUE(from_memory_id, to_memory_id, relation_type)
);

CREATE TABLE IF NOT EXISTS memory_feedback (
  id TEXT PRIMARY KEY,
  memory_id TEXT NOT NULL REFERENCES memory_entries(id) ON DELETE CASCADE,
  task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
  actor_id TEXT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('helped_task', 'unused', 'rejected_qa', 'caused_error')),
  note TEXT NOT NULL DEFAULT '',
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS vector_sync_outbox (
  id TEXT PRIMARY KEY,
  memory_id TEXT NOT NULL REFERENCES memory_entries(id) ON DELETE CASCADE,
  operation TEXT NOT NULL CHECK (operation IN ('upsert', 'delete')),
  status TEXT NOT NULL CHECK (status IN ('pending', 'processing', 'completed', 'failed')),
  attempt_count INTEGER NOT NULL DEFAULT 0,
  next_retry_at TEXT NOT NULL,
  last_error TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_vector_outbox_due ON vector_sync_outbox(status, next_retry_at);

CREATE TABLE IF NOT EXISTS memory_audit_log (
  id TEXT PRIMARY KEY,
  memory_id TEXT NOT NULL REFERENCES memory_entries(id) ON DELETE CASCADE,
  actor_type TEXT NOT NULL CHECK (actor_type IN ('node', 'operator', 'alarm')),
  actor_id TEXT NOT NULL,
  action TEXT NOT NULL CHECK (action IN ('proposed', 'promoted', 'superseded', 'revalidated', 'revoked', 'expired', 'feedback_recorded')),
  detail_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS admin_audit_log (
  id TEXT PRIMARY KEY,
  actor_id TEXT NOT NULL,
  action TEXT NOT NULL,
  target_id TEXT NOT NULL,
  detail_json TEXT NOT NULL DEFAULT '{}',
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_admin_audit_target ON admin_audit_log(target_id, created_at DESC);
`;
