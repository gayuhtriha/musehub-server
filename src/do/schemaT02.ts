export const T02_SCHEMA_SQL = `
CREATE TABLE IF NOT EXISTS node_messages (
  id TEXT PRIMARY KEY,
  thread_id TEXT NOT NULL,
  seq INTEGER NOT NULL CHECK (seq >= 1),
  project_id TEXT NOT NULL,
  workstream_id TEXT NOT NULL,
  mission_id TEXT,
  task_id TEXT,
  approval_id TEXT,
  reply_to_id TEXT,
  from_node TEXT NOT NULL,
  from_role TEXT NOT NULL,
  to_node TEXT NOT NULL,
  kind TEXT NOT NULL CHECK (kind IN ('PROGRESS','ASSIGN','APPROVAL_REQ','QUESTION','DECISION','HANDOFF_DONE','FAILED')),
  idempotency_key TEXT NOT NULL,
  summary TEXT NOT NULL CHECK (length(summary) <= 500),
  payload_json TEXT NOT NULL DEFAULT '{}' CHECK (length(CAST(payload_json AS BLOB)) <= 4096),
  artifact_refs_json TEXT NOT NULL DEFAULT '[]',
  sha256 TEXT NOT NULL,
  state TEXT NOT NULL DEFAULT 'pending' CHECK (state IN ('pending','acked','revoked')),
  created_at TEXT NOT NULL,
  acked_at TEXT,
  acked_by TEXT,
  revoked_at TEXT,
  revoked_by TEXT,
  revoke_reason TEXT,
  UNIQUE (thread_id, seq),
  UNIQUE (from_node, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_node_messages_inbox ON node_messages(to_node, state, created_at, id);
CREATE INDEX IF NOT EXISTS idx_node_messages_project ON node_messages(project_id, state, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_node_messages_from ON node_messages(from_node, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_node_messages_idem_lookup ON node_messages(from_node, idempotency_key);
CREATE INDEX IF NOT EXISTS idx_node_messages_task ON node_messages(task_id, created_at) WHERE task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_node_messages_approval ON node_messages(approval_id, kind, state) WHERE approval_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_node_messages_one_decision ON node_messages(reply_to_id) WHERE kind = 'DECISION' AND reply_to_id IS NOT NULL;
CREATE UNIQUE INDEX IF NOT EXISTS uq_node_messages_one_approval_req ON node_messages(approval_id) WHERE kind = 'APPROVAL_REQ' AND approval_id IS NOT NULL AND state != 'revoked';
CREATE INDEX IF NOT EXISTS idx_node_messages_acked_cleanup ON node_messages(acked_at) WHERE state = 'acked';
CREATE INDEX IF NOT EXISTS idx_node_messages_pending_sla ON node_messages(kind, created_at) WHERE state = 'pending';

CREATE TABLE IF NOT EXISTS node_wake_epochs (
  node_id TEXT PRIMARY KEY,
  epoch INTEGER NOT NULL DEFAULT 0,
  last_message_id TEXT,
  last_kind TEXT,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS wake_attempts (
  id TEXT PRIMARY KEY,
  node_id TEXT NOT NULL,
  wake_mode TEXT NOT NULL CHECK (wake_mode IN ('hook','cron','manual')),
  origin_surface TEXT NOT NULL,
  outcome TEXT NOT NULL CHECK (outcome IN ('changed','not_modified')),
  epoch INTEGER NOT NULL,
  created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wake_attempts_node ON wake_attempts(node_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_wake_attempts_cleanup ON wake_attempts(created_at);
`;
