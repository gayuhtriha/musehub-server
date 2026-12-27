import { DurableObject } from "cloudflare:workers";
import {
  QaResultSchema,
  addSecondsRfc3339,
  canonicalJsonStringify,
  isActionableTaskEvent,
  nowRfc3339,
  parseRfc3339Ms,
  redactSecrets,
  sha256Hex,
  toRfc3339Utc,
  validateSharedSkillSanitization,
  OPERATOR_MAILBOX,
  NODE_MESSAGE_MAX_AUTO_TURNS,
  NODE_MESSAGE_MAX_PAYLOAD_BYTES,
  NODE_MESSAGE_ACKED_TTL_SECS,
  type NodeRole,
  type SendNodeMessageInput,
} from "@musehub/protocol";
import { generateApiKey, generateOpaqueToken, uint8ArrayToBase64 } from "../crypto.js";
import type { AuthPrincipal, Env, RoutineMetricDelta } from "../types.js";
import {
  bumpNodeWakeEpochSync,
  bumpWakeEpochSync,
  computeRuntimeCapIso,
  currentBucketHour,
  decodeCursor,
  encodeApprovalCursor,
  encodeCursor,
  ftsEscapeQuery,
  insertTaskEventSync,
  minIso,
  sha256HexSync,
  uid,
} from "./dbHelpers.js";
import { CONTROL_PLANE_SCHEMA_SQL } from "./schema.js";
import { T02_SCHEMA_SQL } from "./schemaT02.js";
import { SERVER_VERSION } from "../version.js";

export interface DoHttpResult {
  status: number;
  body: any;
  headers?: Record<string, string>;
}

type ClaimReasonCode =
  | "NO_QUEUED_TASKS"
  | "TASK_NOT_QUEUED"
  | "PROJECT_NOT_ACTIVE"
  | "NODE_NOT_IN_PROJECT"
  | "NOT_AVAILABLE_YET"
  | "ROLE_MISMATCH"
  | "PROJECT_TOKEN_BUDGET_EXCEEDED"
  | "DEPENDENCY_UNSATISFIED"
  | "UPSTREAM_BLOCKED_OR_CANCELLED"
  | "SKILL_MISMATCH";

type ClaimCandidateRow = {
  id: string;
  project_id: string;
  mission_id: string | null;
  run_id: string | null;
  target_role: NodeRole;
  objective: string;
  context_hash: string;
  context_json: string;
  acceptance_json: string;
  constraints_json: string;
  required_skills_json: string;
  execution_method: string;
  fallback_method: string | null;
  fallback_config_json: string;
  output_limit_words: number;
  token_budget: number;
  max_token_budget: number;
  is_pilot: number;
  lease_duration_secs: number;
  max_runtime_secs: number;
  started_at: string | null;
  deadline_at: string | null;
  fencing_token: number;
  status: string;
  available_at: string;
  failover_eligible: number;
};

type TaskClaimCheckResult =
  | { eligible: true; task: ClaimCandidateRow }
  | { eligible: false; reason_code: ClaimReasonCode; detail: string; task_id: string | null };

type ClaimEvaluation =
  | { kind: "eligible"; task: ClaimCandidateRow; queued_checked: number }
  | { kind: "task_ineligible"; reason_code: ClaimReasonCode; detail: string; task_id: string | null; queued_checked: number }
  | {
      kind: "node_gate";
      gate: "NOT_FOUND" | "DISABLED" | "SCALED_DOWN" | "COOLDOWN" | "BUSY";
      status: number;
      body: any;
      headers?: Record<string, string>;
      detail: string;
    };

const LEASE_GRACE_SECS = 60;
const DEFAULT_HEARTBEAT_ONLINE_TTL_SECS = 420;
const DEFAULT_HEARTBEAT_STALE_TTL_SECS = 900;

function safeJsonParse<T>(raw: string | null | undefined, fallback: T): T {
  if (!raw) return fallback;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}

function normalizeAdminStatus(
  rawStatus: string,
  cooldownUntil: string | null | undefined,
  nowIso: string
): "active" | "disabled" | "cooldown" {
  if (rawStatus === "disabled") return "disabled";
  if (rawStatus === "cooldown") {
    if (!cooldownUntil || cooldownUntil > nowIso) return "cooldown";
  } else if (cooldownUntil && cooldownUntil > nowIso) {
    return "cooldown";
  }
  return "active";
}

function computeNodeLiveness(
  lastHeartbeatAt: string | null | undefined,
  nowMs: number,
  onlineTtlSecs = DEFAULT_HEARTBEAT_ONLINE_TTL_SECS,
  staleTtlSecs = DEFAULT_HEARTBEAT_STALE_TTL_SECS
): "online" | "stale" | "offline" {
  if (!lastHeartbeatAt) return "offline";
  const hbMs = parseRfc3339Ms(lastHeartbeatAt);
  if (!Number.isFinite(hbMs)) return "offline";
  const ageSecs = (nowMs - hbMs) / 1000;
  if (ageSecs <= onlineTtlSecs) return "online";
  if (ageSecs <= staleTtlSecs) return "stale";
  return "offline";
}

function defaultLabelForRole(role: string): string {
  const map: Record<string, string> = {
    planner: "Planner",
    research: "Research",
    architecture: "Architecture",
    qa: "Validator QA",
    failover: "Failover",
  };
  if (map[role]) return map[role]!;
  return role
    .split(/[_-]+/)
    .filter(Boolean)
    .map((w) => w.charAt(0).toUpperCase() + w.slice(1))
    .join(" ");
}

const ALARM_BATCH_LIMIT = 25;
const METRICS_FLUSH_EVENT_THRESHOLD = 100;
const METRICS_FLUSH_INTERVAL_MS = 60_000;

type NodeMessageRow = {
  id: string;
  thread_id: string;
  seq: number;
  project_id: string;
  workstream_id: string;
  mission_id: string | null;
  task_id: string | null;
  approval_id: string | null;
  reply_to_id: string | null;
  from_node: string;
  from_role: string;
  to_node: string;
  kind: string;
  idempotency_key: string;
  summary: string;
  payload_json: string;
  artifact_refs_json: string;
  sha256: string;
  state: string;
  created_at: string;
  acked_at: string | null;
  acked_by: string | null;
  revoked_at: string | null;
  revoked_by: string | null;
  revoke_reason: string | null;
};

function matchesIfNoneMatch(ifNoneMatch: string | null | undefined, etag: string): boolean {
  if (!ifNoneMatch) return false;
  for (const part of ifNoneMatch.split(",")) {
    let token = part.trim();
    if (!token) continue;
    if (token === "*") return true;
    if (token.startsWith("W/")) token = token.slice(2).trim();
    if (token === etag) return true;
  }
  return false;
}

export class ControlPlaneDO extends DurableObject<Env> {
  private sql: SqlStorage;
  private metricsBuffer = new Map<string, RoutineMetricDelta>();
  private metricsEventCount = 0;
  private metricsLastFlushMs = Date.now();

  constructor(ctx: DurableObjectState, env: Env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    ctx.blockConcurrencyWhile(async () => {
      this.sql.exec(CONTROL_PLANE_SCHEMA_SQL);
      this.migrateSchemaSync();
      this.migrateT02Sync();
      this.ensureDefaultWakeEpochsSync();
      this.ctx.storage.transactionSync(() => {
        this.reconcileOverdueItemsSync();
        this.recomputeNextAlarmSync();
      });
    });
  }


  // Otorisasi terpusat Tiket #1: scope selalu diturunkan dari principal +
  // project_nodes, bukan dipercaya dari parameter pemanggil.
  private assertProjectMemberSync(principal: AuthPrincipal, projectId: string | null): boolean {
    if (principal.kind === "operator") return true;
    if (!projectId) return false;
    const mem = this.sql
      .exec<{ node_id: string }>(
        `SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`,
        projectId, principal.nodeId
      )
      .toArray()[0];
    return Boolean(mem);
  }

  private assertSameProjectSync(expectedProjectId: string | null, actualProjectId: string | null): boolean {
    return expectedProjectId !== null && actualProjectId !== null && expectedProjectId === actualProjectId;
  }

  private getClusterStateSync(): {
    workload_mode: "HEAVY_DISCOVERY" | "LIGHT_ROUTINE";
    heartbeat_ttl_secs: number;
    stale_ttl_secs: number;
    elastic_node_id: string;
    elastic_scale_down: number;
    heavy_queue_threshold: number;
    reason: string;
    updated_by: string;
    updated_at: string;
  } {
    const row = this.sql
      .exec<{
        workload_mode: "HEAVY_DISCOVERY" | "LIGHT_ROUTINE";
        heartbeat_ttl_secs: number;
        stale_ttl_secs: number;
        elastic_node_id: string;
        elastic_scale_down: number;
        heavy_queue_threshold: number;
        reason: string;
        updated_by: string;
        updated_at: string;
      }>(
        `SELECT workload_mode, heartbeat_ttl_secs, stale_ttl_secs, elastic_node_id,
                elastic_scale_down, heavy_queue_threshold, reason, updated_by, updated_at
         FROM cluster_state WHERE id = 'global' LIMIT 1`
      )
      .toArray()[0];
    if (row) return row;
    const nowIso = nowRfc3339();
    this.sql.exec(
      `INSERT OR IGNORE INTO cluster_state (id, workload_mode, heartbeat_ttl_secs, stale_ttl_secs, elastic_node_id, elastic_scale_down, heavy_queue_threshold, reason, updated_by, updated_at)
       VALUES ('global', 'LIGHT_ROUTINE', ?, ?, 'CTR-05', 1, 3, 'initial_default', 'system', ?)`,
      DEFAULT_HEARTBEAT_ONLINE_TTL_SECS,
      DEFAULT_HEARTBEAT_STALE_TTL_SECS,
      nowIso
    );
    return {
      workload_mode: "LIGHT_ROUTINE",
      heartbeat_ttl_secs: DEFAULT_HEARTBEAT_ONLINE_TTL_SECS,
      stale_ttl_secs: DEFAULT_HEARTBEAT_STALE_TTL_SECS,
      elastic_node_id: "CTR-05",
      elastic_scale_down: 1,
      heavy_queue_threshold: 3,
      reason: "initial_default",
      updated_by: "system",
      updated_at: nowIso,
    };
  }

  private migrateSchemaSync(): void {
    const nowIso = nowRfc3339();
    this.sql.exec(
      `INSERT OR IGNORE INTO cluster_state (id, workload_mode, heartbeat_ttl_secs, stale_ttl_secs, elastic_node_id, elastic_scale_down, heavy_queue_threshold, reason, updated_by, updated_at)
       VALUES ('global', 'LIGHT_ROUTINE', ?, ?, 'CTR-05', 1, 3, 'initial_default', 'system', ?)`,
      DEFAULT_HEARTBEAT_ONLINE_TTL_SECS,
      DEFAULT_HEARTBEAT_STALE_TTL_SECS,
      nowIso
    );

    const nodesMeta = this.sql.exec<{ sql: string }>(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'nodes' LIMIT 1`).toArray()[0];
    const nodesCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(nodes)`).toArray().map((c) => c.name);
    const tasksMeta = this.sql.exec<{ sql: string }>(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'tasks' LIMIT 1`).toArray()[0];
    const eventsMeta = this.sql.exec<{ sql: string }>(`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'task_events' LIMIT 1`).toArray()[0];
    const artifactsCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(artifacts)`).toArray().map((c) => c.name);
    const memCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(memory_entries)`).toArray().map((c) => c.name);

    const needsNodesRebuild =
      (nodesMeta?.sql?.includes("CHECK (role IN") ?? false) ||
      !nodesCols.includes("label") ||
      !nodesCols.includes("last_heartbeat_at") ||
      !(nodesMeta?.sql?.includes("'active'") ?? false);

    const needsTasksRebuild =
      (tasksMeta?.sql?.includes("CHECK (target_role IN") ?? false) ||
      (tasksMeta?.sql?.includes("idempotency_key TEXT UNIQUE") ?? false) ||
      !(tasksMeta?.sql?.includes("'blocked'") ?? false) ||
      !(tasksMeta?.sql?.includes("'approved'") ?? false) ||
      !(tasksMeta?.sql?.includes("'superseded'") ?? false);

    const needsEventsRebuild =
      !(eventsMeta?.sql?.includes("'qa_reviewed'") ?? false) ||
      !(eventsMeta?.sql?.includes("'needs_review'") ?? false) ||
      !(eventsMeta?.sql?.includes("'superseded'") ?? false);

    if (needsNodesRebuild || needsTasksRebuild || needsEventsRebuild) {
      this.ctx.storage.transactionSync(() => {
        this.sql.exec(`
          CREATE TABLE _mig_memory_audit_log AS SELECT * FROM memory_audit_log;
          CREATE TABLE _mig_vector_sync_outbox AS SELECT * FROM vector_sync_outbox;
          CREATE TABLE _mig_memory_feedback AS SELECT * FROM memory_feedback;
          CREATE TABLE _mig_memory_relations AS SELECT * FROM memory_relations;
          CREATE TABLE _mig_memory_links AS SELECT id, superseded_by_id FROM memory_entries WHERE superseded_by_id IS NOT NULL;
          CREATE TABLE _mig_memory_entries AS SELECT * FROM memory_entries;
          UPDATE _mig_memory_entries SET superseded_by_id = NULL;
          CREATE TABLE _mig_approvals AS SELECT * FROM approvals;
          CREATE TABLE _mig_artifact_blobs AS SELECT * FROM artifact_blobs;
          CREATE TABLE _mig_artifacts AS SELECT * FROM artifacts;
          CREATE TABLE _mig_task_events AS SELECT * FROM task_events;
          CREATE TABLE _mig_node_routine_metrics AS SELECT * FROM node_routine_metrics;
          CREATE TABLE _mig_project_nodes AS SELECT * FROM project_nodes;
          CREATE TABLE _mig_tasks_links AS SELECT id, parent_task_id FROM tasks WHERE parent_task_id IS NOT NULL;
          CREATE TABLE _mig_tasks AS SELECT * FROM tasks;
          UPDATE _mig_tasks SET parent_task_id = NULL;
        `);

        this.sql.exec(`
          DELETE FROM memory_audit_log;
          DELETE FROM vector_sync_outbox;
          DELETE FROM memory_feedback;
          DELETE FROM memory_relations;
          UPDATE memory_entries SET superseded_by_id = NULL;
          DELETE FROM memory_entries;
          DELETE FROM approvals;
          DELETE FROM artifact_blobs;
          DELETE FROM artifacts;
          DELETE FROM task_events;
          DELETE FROM node_routine_metrics;
          DELETE FROM project_nodes;
          UPDATE tasks SET parent_task_id = NULL;
          DELETE FROM tasks;
        `);

        if (needsNodesRebuild) {
          const hasLabel = nodesCols.includes("label");
          const hasLastHb = nodesCols.includes("last_heartbeat_at");
          const hasSkills = nodesCols.includes("skills_json");
          const hasCaps = nodesCols.includes("capabilities_json");
          const hasElastic = nodesCols.includes("elastic_only");
          const hasScale = nodesCols.includes("scale_state");
          this.sql.exec(`
            CREATE TABLE nodes_new (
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
          `);
          const labelExpr = hasLabel
            ? "label"
            : `CASE role
                WHEN 'planner' THEN 'Planner'
                WHEN 'research' THEN 'Research'
                WHEN 'architecture' THEN 'Architecture'
                WHEN 'qa' THEN 'Validator QA'
                WHEN 'failover' THEN 'Failover'
                ELSE role
              END`;
          const hbExpr = hasLastHb ? "last_heartbeat_at" : "last_seen_at";
          this.sql.exec(`
            INSERT INTO nodes_new (id, role, label, status, protocol_version, skill_version, quota_state, skills_json, capabilities_json, elastic_only, scale_state, api_key_hash, api_key_prefix, key_rotated_at, last_heartbeat_at, last_seen_at, cooldown_until, created_at, updated_at)
            SELECT id, role, ${labelExpr}, status, protocol_version, skill_version, quota_state, ${hasSkills ? "skills_json" : "'[]'"}, ${hasCaps ? "capabilities_json" : "'{}'"}, ${hasElastic ? "elastic_only" : "CASE WHEN id = 'CTR-05' THEN 1 ELSE 0 END"}, ${hasScale ? "scale_state" : "'active'"}, api_key_hash, api_key_prefix, key_rotated_at, ${hbExpr}, last_seen_at, cooldown_until, created_at, updated_at
            FROM nodes;
          `);
          this.sql.exec(`DROP TABLE nodes;`);
          this.sql.exec(`ALTER TABLE nodes_new RENAME TO nodes;`);
        }

        if (needsTasksRebuild) {
          this.sql.exec(`
            CREATE TABLE tasks_new (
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
          `);
          this.sql.exec(`DROP TABLE tasks;`);
          this.sql.exec(`ALTER TABLE tasks_new RENAME TO tasks;`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_claim ON tasks(status, target_role, failover_eligible, available_at, priority DESC, created_at);`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_project_list ON tasks(project_id, status, created_at DESC, id DESC);`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_cursor_list ON tasks(status, created_at DESC, id DESC);`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_active_node ON tasks(assigned_node_id, status, lease_expires_at);`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_cache_lookup ON tasks(project_id, context_hash, status, cache_expires_at);`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_mission ON tasks(mission_id, status, created_at DESC);`);
          this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_qa_status ON tasks(qa_status, status, updated_at DESC);`);
        }

        if (needsEventsRebuild) {
          this.sql.exec(`
            CREATE TABLE task_events_new (
              id TEXT PRIMARY KEY,
              task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
              node_id TEXT,
              operator_id TEXT,
              event_type TEXT NOT NULL CHECK (event_type IN ('created','claim_hit','approval_decided','completed','failed','timeout','quota_cooldown','lease_expired','failover','dead_letter','waiting_approval','approval_expired','policy_blocked','budget_exceeded','qa_reviewed','dag_unblocked','needs_review','cancelled','superseded')),
              detail_json TEXT NOT NULL DEFAULT '{}',
              created_at TEXT NOT NULL
            );
            DROP TABLE task_events;
            ALTER TABLE task_events_new RENAME TO task_events;
            CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id, created_at);
            CREATE INDEX IF NOT EXISTS idx_task_events_actionable ON task_events(event_type, created_at DESC);
          `);
        }

        const migTasksCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(_mig_tasks)`).toArray().map((c) => c.name);
        const sel = (col: string, fallback: string) => (migTasksCols.includes(col) ? col : fallback);
        this.sql.exec(`
          INSERT INTO project_nodes SELECT * FROM _mig_project_nodes;
          INSERT INTO node_routine_metrics SELECT * FROM _mig_node_routine_metrics;
          INSERT INTO tasks (
            id, project_id, mission_id, run_id, parent_task_id, idempotency_key, protocol_version,
            context_hash, allow_cache, cache_expires_at, target_role, failover_eligible,
            assigned_node_id, status, side_effect_risk, priority, objective,
            context_json, acceptance_json, constraints_json, required_skills_json,
            execution_method, fallback_method, fallback_config_json, output_limit_words,
            token_budget, max_token_budget, reserved_tokens, token_used, is_pilot,
            qa_status, quality_score, lease_duration_secs, max_runtime_secs, timeout_secs, revision_count, max_revisions, started_at,
            attempt_count, max_attempts, fencing_token, lease_token_hash, lease_expires_at,
            result_hash, result_json, available_at, deadline_at, created_at, updated_at
          )
          SELECT
            id, project_id, ${sel("mission_id", "NULL")}, ${sel("run_id", "NULL")}, parent_task_id, idempotency_key, protocol_version,
            context_hash, allow_cache, cache_expires_at, target_role, failover_eligible,
            assigned_node_id, status, side_effect_risk, priority, objective,
            context_json, acceptance_json, constraints_json, ${sel("required_skills_json", "'[]'")},
            ${sel("execution_method", "'NATIVE'")}, ${sel("fallback_method", "NULL")}, ${sel("fallback_config_json", "'{}'")}, output_limit_words,
            token_budget, ${sel("max_token_budget", "token_budget")}, reserved_tokens, token_used, ${sel("is_pilot", "0")},
            ${sel("qa_status", "'pending'")}, ${sel("quality_score", "NULL")}, lease_duration_secs, max_runtime_secs, ${sel("timeout_secs", "NULL")}, ${sel("revision_count", "0")}, ${sel("max_revisions", "3")}, started_at,
            attempt_count, max_attempts, fencing_token, lease_token_hash, lease_expires_at,
            result_hash, result_json, available_at, deadline_at, created_at, updated_at
          FROM _mig_tasks;
          UPDATE tasks SET parent_task_id = (SELECT parent_task_id FROM _mig_tasks_links WHERE _mig_tasks_links.id = tasks.id) WHERE id IN (SELECT id FROM _mig_tasks_links);
          INSERT INTO task_events SELECT * FROM _mig_task_events;
          INSERT INTO artifacts SELECT * FROM _mig_artifacts;
          INSERT INTO artifact_blobs SELECT * FROM _mig_artifact_blobs;
          INSERT INTO approvals SELECT * FROM _mig_approvals;
          INSERT INTO memory_entries SELECT * FROM _mig_memory_entries;
          UPDATE memory_entries SET superseded_by_id = (SELECT superseded_by_id FROM _mig_memory_links WHERE _mig_memory_links.id = memory_entries.id) WHERE id IN (SELECT id FROM _mig_memory_links);
          INSERT INTO memory_relations SELECT * FROM _mig_memory_relations;
          INSERT INTO memory_feedback SELECT * FROM _mig_memory_feedback;
          INSERT INTO vector_sync_outbox SELECT * FROM _mig_vector_sync_outbox;
          INSERT INTO memory_audit_log SELECT * FROM _mig_memory_audit_log;
        `);

        this.sql.exec(`
          DROP TABLE _mig_memory_audit_log;
          DROP TABLE _mig_vector_sync_outbox;
          DROP TABLE _mig_memory_feedback;
          DROP TABLE _mig_memory_relations;
          DROP TABLE _mig_memory_links;
          DROP TABLE _mig_memory_entries;
          DROP TABLE _mig_approvals;
          DROP TABLE _mig_artifact_blobs;
          DROP TABLE _mig_artifacts;
          DROP TABLE _mig_task_events;
          DROP TABLE _mig_node_routine_metrics;
          DROP TABLE _mig_project_nodes;
          DROP TABLE _mig_tasks_links;
          DROP TABLE _mig_tasks;
        `);
      });
    }

    const postNodesCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(nodes)`).toArray().map((c) => c.name);
    if (!postNodesCols.includes("skills_json")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN skills_json TEXT NOT NULL DEFAULT '[]';`);
    if (!postNodesCols.includes("capabilities_json")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN capabilities_json TEXT NOT NULL DEFAULT '{}';`);
    if (!postNodesCols.includes("elastic_only")) {
      this.sql.exec(`ALTER TABLE nodes ADD COLUMN elastic_only INTEGER NOT NULL DEFAULT 0;`);
      this.sql.exec(`UPDATE nodes SET elastic_only = 1 WHERE id = 'CTR-05';`);
    }
    if (!postNodesCols.includes("scale_state")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN scale_state TEXT NOT NULL DEFAULT 'active';`);
    if (!postNodesCols.includes("last_claim_at")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN last_claim_at TEXT;`);
    if (!postNodesCols.includes("helper_version")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN helper_version TEXT;`);
    if (!postNodesCols.includes("helper_sha256")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN helper_sha256 TEXT;`);

    const postMissionsCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(missions)`).toArray().map((c) => c.name);
    if (!postMissionsCols.includes("run_id")) this.sql.exec(`ALTER TABLE missions ADD COLUMN run_id TEXT;`);

    const postTasksCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(tasks)`).toArray().map((c) => c.name);
    if (!postTasksCols.includes("mission_id")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN mission_id TEXT REFERENCES missions(id) ON DELETE SET NULL;`);
    if (!postTasksCols.includes("run_id")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN run_id TEXT;`);
    if (!artifactsCols.includes("run_id")) this.sql.exec(`ALTER TABLE artifacts ADD COLUMN run_id TEXT;`);
    if (!memCols.includes("run_id")) this.sql.exec(`ALTER TABLE memory_entries ADD COLUMN run_id TEXT;`);
    this.sql.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_tasks_idem ON tasks(project_id, COALESCE(run_id, ''), idempotency_key) WHERE idempotency_key IS NOT NULL;`);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_run_id ON tasks(run_id, status, created_at DESC);`);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_artifacts_run_id ON artifacts(project_id, run_id, created_at DESC);`);
    if (!postTasksCols.includes("required_skills_json")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN required_skills_json TEXT NOT NULL DEFAULT '[]';`);
    if (!postTasksCols.includes("execution_method")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN execution_method TEXT NOT NULL DEFAULT 'NATIVE';`);
    if (!postTasksCols.includes("fallback_method")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN fallback_method TEXT;`);
    if (!postTasksCols.includes("fallback_config_json")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN fallback_config_json TEXT NOT NULL DEFAULT '{}';`);
    if (!postTasksCols.includes("max_token_budget")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN max_token_budget INTEGER NOT NULL DEFAULT 0;`);
    if (!postTasksCols.includes("is_pilot")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN is_pilot INTEGER NOT NULL DEFAULT 0;`);
    if (!postTasksCols.includes("qa_status")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN qa_status TEXT NOT NULL DEFAULT 'pending';`);
    if (!postTasksCols.includes("quality_score")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN quality_score REAL;`);
    if (!postTasksCols.includes("timeout_secs")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN timeout_secs INTEGER;`);
    if (!postTasksCols.includes("revision_count")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN revision_count INTEGER NOT NULL DEFAULT 0;`);
    if (!postTasksCols.includes("max_revisions")) this.sql.exec(`ALTER TABLE tasks ADD COLUMN max_revisions INTEGER NOT NULL DEFAULT 3;`);

    if (!artifactsCols.includes("upload_status")) this.sql.exec(`ALTER TABLE artifacts ADD COLUMN upload_status TEXT NOT NULL DEFAULT 'ready';`);
    if (!memCols.includes("mission_type")) this.sql.exec(`ALTER TABLE memory_entries ADD COLUMN mission_type TEXT NOT NULL DEFAULT 'general';`);
    if (!memCols.includes("tool_used")) this.sql.exec(`ALTER TABLE memory_entries ADD COLUMN tool_used TEXT NOT NULL DEFAULT 'native';`);
    if (!memCols.includes("sop_locked")) this.sql.exec(`ALTER TABLE memory_entries ADD COLUMN sop_locked INTEGER NOT NULL DEFAULT 0;`);
    if (!memCols.includes("quality_score")) this.sql.exec(`ALTER TABLE memory_entries ADD COLUMN quality_score REAL NOT NULL DEFAULT 85.0;`);

    this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_mission ON tasks(mission_id, status, created_at DESC);`);
    this.sql.exec(`CREATE INDEX IF NOT EXISTS idx_tasks_qa_status ON tasks(qa_status, status, updated_at DESC);`);

    const qaReviewCols = this.sql
      .exec<{ name: string; notnull: number }>(`PRAGMA table_info(task_qa_reviews)`)
      .toArray();
    const reviewerNodeIdCol = qaReviewCols.find((c) => c.name === "reviewer_node_id");
    if (reviewerNodeIdCol && Number(reviewerNodeIdCol.notnull) === 1) {
      this.ctx.storage.transactionSync(() => {
        this.sql.exec(`
          CREATE TABLE task_qa_reviews_new (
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
          INSERT INTO task_qa_reviews_new (
            id, project_id, mission_id, task_id, reviewer_node_id, decision,
            quality_score, rubric_json, notes, sample_artifact_id, created_at
          )
          SELECT
            id, project_id, mission_id, task_id, reviewer_node_id, decision,
            quality_score, rubric_json, notes, sample_artifact_id, created_at
          FROM task_qa_reviews;
          DROP TABLE task_qa_reviews;
          ALTER TABLE task_qa_reviews_new RENAME TO task_qa_reviews;
          CREATE INDEX IF NOT EXISTS idx_qa_reviews_mission ON task_qa_reviews(mission_id, created_at ASC);
          CREATE INDEX IF NOT EXISTS idx_qa_reviews_task ON task_qa_reviews(task_id, created_at DESC);
        `);
      });
    }
  }

  private ensureDefaultWakeEpochsSync(): void {
    const nowIso = nowRfc3339();
    for (const role of ["planner", "research", "architecture", "qa", "failover", "__dashboard__"]) {
      this.sql.exec(
        `INSERT OR IGNORE INTO wake_epochs (role, epoch, updated_at) VALUES (?, 1, ?)`,
        role,
        nowIso
      );
    }
  }

  private migrateT02Sync(): void {
    this.sql.exec(T02_SCHEMA_SQL);
    const nodeCols = this.sql.exec<{ name: string }>(`PRAGMA table_info(nodes)`).toArray().map((c) => c.name);
    if (!nodeCols.includes("wake_mode")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN wake_mode TEXT;`);
    if (!nodeCols.includes("wake_origin_surface")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN wake_origin_surface TEXT;`);
    if (!nodeCols.includes("last_wake_attempt_at")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN last_wake_attempt_at TEXT;`);
    if (!nodeCols.includes("last_inbox_poll_at")) this.sql.exec(`ALTER TABLE nodes ADD COLUMN last_inbox_poll_at TEXT;`);
  }

  // Pembersihan hanya untuk pesan 'acked' > 14 hari dan wake_attempts > 14 hari.
  // 'pending' dan 'revoked' TIDAK pernah dihapus di sini.
  private cleanupNodeMessagesSync(nowIso = nowRfc3339()): boolean {
    const cutoff = addSecondsRfc3339(nowIso, -14 * 86400);
    const del = this.sql.exec(
      `DELETE FROM node_messages WHERE id IN (
         SELECT id FROM node_messages WHERE state = 'acked' AND acked_at IS NOT NULL AND acked_at <= ? ORDER BY acked_at ASC LIMIT 100)`,
      cutoff
    );
    this.sql.exec(
      `DELETE FROM wake_attempts WHERE id IN (SELECT id FROM wake_attempts WHERE created_at <= ? ORDER BY created_at ASC LIMIT 100)`,
      cutoff
    );
    return del.rowsWritten >= 100;
  }

  private bufferRoutineMetric(
    nodeId: string,
    field: keyof RoutineMetricDelta,
    nowIso: string
  ): void {
    const bucket = currentBucketHour(nowIso);
    const key = `${nodeId}|${bucket}`;
    const cur = this.metricsBuffer.get(key) ?? {
      claim_empty: 0,
      claim_busy: 0,
      claim_hit: 0,
      heartbeat: 0,
    };
    cur[field] += 1;
    this.metricsBuffer.set(key, cur);
    this.metricsEventCount += 1;
    if (
      this.metricsEventCount >= METRICS_FLUSH_EVENT_THRESHOLD ||
      Date.now() - this.metricsLastFlushMs >= METRICS_FLUSH_INTERVAL_MS
    ) {
      this.flushRoutineMetricsSync(nowIso);
    }
  }

  private flushRoutineMetricsSync(nowIso = nowRfc3339()): number {
    if (this.metricsBuffer.size === 0) {
      this.metricsLastFlushMs = Date.now();
      this.metricsEventCount = 0;
      return 0;
    }
    let flushed = 0;
    for (const [key, delta] of this.metricsBuffer.entries()) {
      const sep = key.indexOf("|");
      const nodeId = key.slice(0, sep);
      const bucketHour = key.slice(sep + 1);
      this.sql.exec(
        `INSERT INTO node_routine_metrics (node_id, bucket_hour, claim_empty, claim_busy, claim_hit, heartbeat, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)
         ON CONFLICT(node_id, bucket_hour) DO UPDATE SET
           claim_empty = claim_empty + excluded.claim_empty,
           claim_busy = claim_busy + excluded.claim_busy,
           claim_hit = claim_hit + excluded.claim_hit,
           heartbeat = heartbeat + excluded.heartbeat,
           updated_at = excluded.updated_at`,
        nodeId,
        bucketHour,
        delta.claim_empty,
        delta.claim_busy,
        delta.claim_hit,
        delta.heartbeat,
        nowIso
      );
      flushed += delta.claim_empty + delta.claim_busy + delta.claim_hit + delta.heartbeat;
    }
    this.metricsBuffer.clear();
    this.metricsEventCount = 0;
    this.metricsLastFlushMs = Date.now();
    return flushed;
  }

  private reconcileOverdueItemsSync(): boolean {
    const nowIso = nowRfc3339();
    const nowMs = parseRfc3339Ms(nowIso);
    const leaseCutoffIso = toRfc3339Utc(nowMs - LEASE_GRACE_SECS * 1000);
    let processed = 0;
    let hasMore = false;

    // 1. Expired leases (lease_expires_at + 60s grace <= now)
    const expiredLeases = this.sql
      .exec<{
        id: string;
        project_id: string;
        assigned_node_id: string | null;
        target_role: string;
        attempt_count: number;
        max_attempts: number;
        reserved_tokens: number;
        started_at: string | null;
        max_runtime_secs: number;
        deadline_at: string | null;
      }>(
        `SELECT id, project_id, assigned_node_id, target_role, attempt_count, max_attempts, reserved_tokens, started_at, COALESCE(timeout_secs, max_runtime_secs) AS max_runtime_secs, deadline_at
         FROM tasks
         WHERE status IN ('accepted', 'running') AND lease_expires_at IS NOT NULL AND lease_expires_at <= ?
         ORDER BY lease_expires_at ASC
         LIMIT ?`,
        leaseCutoffIso,
        ALARM_BATCH_LIMIT + 1
      )
      .toArray();

    for (const row of expiredLeases) {
      if (processed >= ALARM_BATCH_LIMIT) {
        hasMore = true;
        break;
      }
      processed++;
      if (row.reserved_tokens > 0) {
        this.sql.exec(
          `UPDATE projects SET token_reserved = MAX(0, token_reserved - ?), updated_at = ? WHERE id = ?`,
          row.reserved_tokens,
          nowIso,
          row.project_id
        );
      }
      const capIso = row.started_at
        ? computeRuntimeCapIso(row.started_at, row.max_runtime_secs, row.deadline_at)
        : row.deadline_at;
      const runtimeExceeded = capIso ? parseRfc3339Ms(capIso) <= nowMs : false;
      const exhaustAttempts = row.attempt_count >= row.max_attempts || runtimeExceeded;
      const nextStatus = exhaustAttempts ? "dead_letter" : "queued";

      this.sql.exec(
        `UPDATE tasks
         SET status = ?,
             failover_eligible = CASE WHEN ? = 'queued' AND target_role NOT IN ('qa', 'planner') THEN 1 ELSE failover_eligible END,
             assigned_node_id = NULL,
             lease_token_hash = NULL,
             lease_expires_at = NULL,
             reserved_tokens = 0,
             updated_at = ?
         WHERE id = ? AND status IN ('accepted', 'running')`,
        nextStatus,
        nextStatus,
        nowIso,
        row.id
      );

      insertTaskEventSync(this.sql, {
        taskId: row.id,
        nodeId: row.assigned_node_id,
        eventType: "lease_expired",
        detail: { reason: runtimeExceeded ? "timeout_secs_exceeded" : "lease_grace_expired", next_status: nextStatus },
        nowIso,
      });
      insertTaskEventSync(this.sql, {
        taskId: row.id,
        nodeId: row.assigned_node_id,
        eventType: exhaustAttempts ? "dead_letter" : "failover",
        detail: { target_role: row.target_role },
        nowIso,
      });
      if (!exhaustAttempts) {
        bumpWakeEpochSync(this.sql, row.target_role, nowIso);
        if (row.target_role !== "qa" && row.target_role !== "planner") {
          bumpWakeEpochSync(this.sql, "failover", nowIso);
        }
      }
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
    }

    // 2. Max runtime / deadline exceeded (even if lease was extended)
    if (!hasMore && processed < ALARM_BATCH_LIMIT) {
      const activeTasks = this.sql
        .exec<{
          id: string;
          project_id: string;
          assigned_node_id: string | null;
          reserved_tokens: number;
          started_at: string | null;
          max_runtime_secs: number;
          deadline_at: string | null;
        }>(
          `SELECT id, project_id, assigned_node_id, reserved_tokens, started_at, COALESCE(timeout_secs, max_runtime_secs) AS max_runtime_secs, deadline_at
           FROM tasks
           WHERE status IN ('accepted', 'running')`
        )
        .toArray();
      for (const t of activeTasks) {
        const capIso = t.started_at
          ? computeRuntimeCapIso(t.started_at, t.max_runtime_secs, t.deadline_at)
          : t.deadline_at;
        if (capIso && parseRfc3339Ms(capIso) <= nowMs) {
          if (processed >= ALARM_BATCH_LIMIT) {
            hasMore = true;
            break;
          }
          processed++;
          if (t.reserved_tokens > 0) {
            this.sql.exec(
              `UPDATE projects SET token_reserved = MAX(0, token_reserved - ?), updated_at = ? WHERE id = ?`,
              t.reserved_tokens,
              nowIso,
              t.project_id
            );
          }
          this.sql.exec(
            `UPDATE tasks
             SET status = 'timeout', assigned_node_id = NULL, lease_token_hash = NULL, lease_expires_at = NULL, reserved_tokens = 0, updated_at = ?
             WHERE id = ? AND status IN ('accepted', 'running')`,
            nowIso,
            t.id
          );
          insertTaskEventSync(this.sql, {
            taskId: t.id,
            nodeId: t.assigned_node_id,
            eventType: "timeout",
            detail: { cap_iso: capIso },
            nowIso,
          });
          bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
        }
      }
    }

    // 3. Expired pending approvals
    if (!hasMore && processed < ALARM_BATCH_LIMIT) {
      const rem = ALARM_BATCH_LIMIT - processed;
      const expApprovals = this.sql
        .exec<{ id: string; task_id: string }>(
          `SELECT id, task_id FROM approvals WHERE status = 'pending' AND expires_at <= ? ORDER BY expires_at ASC LIMIT ?`,
          nowIso,
          rem + 1
        )
        .toArray();
      for (const app of expApprovals) {
        if (processed >= ALARM_BATCH_LIMIT) {
          hasMore = true;
          break;
        }
        processed++;
        this.sql.exec(
          `UPDATE approvals SET status = 'expired', decided_at = ? WHERE id = ? AND status = 'pending'`,
          nowIso,
          app.id
        );
        this.sql.exec(
          `UPDATE node_messages
           SET state = 'revoked', revoked_at = ?, revoked_by = 'system', revoke_reason = 'approval_expired'
           WHERE approval_id = ? AND kind = 'APPROVAL_REQ' AND state = 'pending'`,
          nowIso,
          app.id
        );
        this.sql.exec(
          `UPDATE tasks SET status = 'dead_letter', updated_at = ? WHERE id = ? AND status = 'waiting_approval'`,
          nowIso,
          app.task_id
        );
        insertTaskEventSync(this.sql, {
          taskId: app.task_id,
          eventType: "approval_expired",
          detail: { approval_id: app.id },
          nowIso,
        });
        insertTaskEventSync(this.sql, {
          taskId: app.task_id,
          eventType: "dead_letter",
          detail: { reason: "approval_expired" },
          nowIso,
        });
        bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      }
    }

    // 4. Expired memory entries (candidates > 7d or active valid_until <= now)
    if (!hasMore && processed < ALARM_BATCH_LIMIT) {
      const rem = ALARM_BATCH_LIMIT - processed;
      const expMem = this.sql
        .exec<{ id: string; index_status: string }>(
          `SELECT id, index_status FROM memory_entries
           WHERE (status = 'candidate' AND candidate_expires_at IS NOT NULL AND candidate_expires_at <= ?)
              OR (status = 'active' AND valid_until IS NOT NULL AND valid_until <= ?)
           LIMIT ?`,
          nowIso,
          nowIso,
          rem + 1
        )
        .toArray();
      for (const m of expMem) {
        if (processed >= ALARM_BATCH_LIMIT) {
          hasMore = true;
          break;
        }
        processed++;
        this.sql.exec(
          `UPDATE memory_entries SET status = 'expired', index_status = CASE WHEN index_status IN ('indexed', 'pending') THEN 'delete_pending' ELSE index_status END, updated_at = ? WHERE id = ?`,
          nowIso,
          m.id
        );
        this.sql.exec(
          `DELETE FROM memory_fts WHERE memory_id = ?`,
          m.id
        );
        if (m.index_status === "indexed" || m.index_status === "pending") {
          this.sql.exec(
            `INSERT INTO vector_sync_outbox (id, memory_id, operation, status, attempt_count, next_retry_at, created_at, updated_at)
             VALUES (?, ?, 'delete', 'pending', 0, ?, ?, ?)`,
            uid("out"),
            m.id,
            nowIso,
            nowIso,
            nowIso
          );
        }
        this.sql.exec(
          `INSERT INTO memory_audit_log (id, memory_id, actor_type, actor_id, action, detail_json, created_at)
           VALUES (?, ?, 'alarm', 'system', 'expired', '{}', ?)`,
          uid("maud"),
          m.id,
          nowIso
        );
      }
    }

    if (Date.now() - this.metricsLastFlushMs >= METRICS_FLUSH_INTERVAL_MS && this.metricsBuffer.size > 0) {
      this.flushRoutineMetricsSync(nowIso);
    }

    return hasMore;
  }

  private recomputeNextAlarmSync(hasMoreOverdue = false): void {
    if (hasMoreOverdue) {
      void this.ctx.storage.setAlarm(Date.now() + 100);
      return;
    }

    const candidatesMs: number[] = [];

    const activeTasks = this.sql
      .exec<{ lease_expires_at: string | null; started_at: string | null; max_runtime_secs: number; deadline_at: string | null }>(
        `SELECT lease_expires_at, started_at, COALESCE(timeout_secs, max_runtime_secs) AS max_runtime_secs, deadline_at
         FROM tasks WHERE status IN ('accepted', 'running')`
      )
      .toArray();
    for (const t of activeTasks) {
      if (t.lease_expires_at) {
        candidatesMs.push(parseRfc3339Ms(t.lease_expires_at) + LEASE_GRACE_SECS * 1000);
      }
      if (t.started_at) {
        candidatesMs.push(parseRfc3339Ms(addSecondsRfc3339(t.started_at, t.max_runtime_secs)));
      }
      if (t.deadline_at) {
        candidatesMs.push(parseRfc3339Ms(t.deadline_at));
      }
    }

    const nextApp = this.sql
      .exec<{ expires_at: string }>(
        `SELECT expires_at FROM approvals WHERE status = 'pending' ORDER BY expires_at ASC LIMIT 1`
      )
      .toArray()[0];
    if (nextApp) candidatesMs.push(parseRfc3339Ms(nextApp.expires_at));

    const nextCandMem = this.sql
      .exec<{ candidate_expires_at: string }>(
        `SELECT candidate_expires_at FROM memory_entries WHERE status = 'candidate' AND candidate_expires_at IS NOT NULL ORDER BY candidate_expires_at ASC LIMIT 1`
      )
      .toArray()[0];
    if (nextCandMem) candidatesMs.push(parseRfc3339Ms(nextCandMem.candidate_expires_at));

    const nextValidMem = this.sql
      .exec<{ valid_until: string }>(
        `SELECT valid_until FROM memory_entries WHERE status = 'active' AND valid_until IS NOT NULL ORDER BY valid_until ASC LIMIT 1`
      )
      .toArray()[0];
    if (nextValidMem) candidatesMs.push(parseRfc3339Ms(nextValidMem.valid_until));

    const nextOutbox = this.sql
      .exec<{ next_retry_at: string }>(
        `SELECT next_retry_at FROM vector_sync_outbox WHERE status = 'pending' ORDER BY next_retry_at ASC LIMIT 1`
      )
      .toArray()[0];
    if (nextOutbox) candidatesMs.push(parseRfc3339Ms(nextOutbox.next_retry_at));

    const nextAcked = this.sql
      .exec<{ acked_at: string }>(`SELECT acked_at FROM node_messages WHERE state = 'acked' AND acked_at IS NOT NULL ORDER BY acked_at ASC LIMIT 1`)
      .toArray()[0];
    if (nextAcked) candidatesMs.push(parseRfc3339Ms(addSecondsRfc3339(nextAcked.acked_at, 14 * 86400)));

    if (this.metricsBuffer.size > 0) {
      candidatesMs.push(this.metricsLastFlushMs + METRICS_FLUSH_INTERVAL_MS);
    }

    const valid = candidatesMs.filter((n) => Number.isFinite(n));
    if (valid.length === 0) {
      void this.ctx.storage.deleteAlarm();
      return;
    }
    const earliest = Math.min(...valid);
    void this.ctx.storage.setAlarm(Math.max(Date.now() + 100, earliest));
  }

  override async alarm(): Promise<void> {
    this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const moreCleanup = this.cleanupNodeMessagesSync();
      this.recomputeNextAlarmSync(hasMore || moreCleanup);
    });
    await this.processVectorOutboxOnce();
  }

  // ==================== AUTH & BOOTSTRAP ====================

  async authenticateKey(keyHash: string): Promise<AuthPrincipal | null> {
    return this.ctx.storage.transactionSync(() => {
      const op = this.sql
        .exec<{ id: string; api_key_prefix: string }>(
          `SELECT id, api_key_prefix FROM operators WHERE api_key_hash = ? AND status = 'active' LIMIT 1`,
          keyHash
        )
        .toArray()[0];
      if (op) {
        return { kind: "operator", operatorId: op.id, prefix: op.api_key_prefix } as AuthPrincipal;
      }
      const node = this.sql
        .exec<{ id: string; role: NodeRole; status: string; api_key_prefix: string }>(
          `SELECT id, role, status, api_key_prefix FROM nodes WHERE api_key_hash = ? LIMIT 1`,
          keyHash
        )
        .toArray()[0];
      if (node) {
        return {
          kind: "node",
          nodeId: node.id,
          role: node.role,
          prefix: node.api_key_prefix,
          disabled: node.status === "disabled",
        } as AuthPrincipal;
      }
      return null;
    });
  }

  async seedMvp(options?: { project_token_budget?: number }): Promise<DoHttpResult> {
    const kOp = await generateApiKey("operator");
    const kCtr01 = await generateApiKey("node");
    const kCtr02 = await generateApiKey("node");
    const kCtr05 = await generateApiKey("node");

    return this.ctx.storage.transactionSync(() => {
      const existingOps = this.sql
        .exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM operators`)
        .one().cnt;
      if (existingOps > 0) {
        return {
          status: 409,
          body: { error: "ALREADY_BOOTSTRAPPED", message: "Bootstrap sudah terkunci." },
        };
      }
      const nowIso = nowRfc3339();
      const projId = "prj_mvp_01";
      const budget = options?.project_token_budget ?? 200000;

      this.sql.exec(
        `INSERT INTO operators (id, label, status, api_key_hash, api_key_prefix, created_at, updated_at)
         VALUES ('op_android_main', 'MuseHub Studio Android', 'active', ?, ?, ?, ?)`,
        kOp.keyHash,
        kOp.prefix,
        nowIso,
        nowIso
      );

      this.sql.exec(
        `INSERT INTO projects (id, name, status, token_budget, token_reserved, token_used, artifact_bytes_used, policy_json, created_at, updated_at)
         VALUES (?, 'MuseHub MVP Workspace', 'active', ?, 0, 0, 0, '{}', ?, ?)`,
        projId,
        budget,
        nowIso,
        nowIso
      );

      const seeds: Array<[string, NodeRole, { keyHash: string; prefix: string }]> = [
        ["CTR-01", "planner", kCtr01],
        ["CTR-02", "research", kCtr02],
        ["CTR-05", "failover", kCtr05],
      ];
      for (const [id, role, k] of seeds) {
        this.sql.exec(
          `INSERT INTO nodes (id, role, label, status, protocol_version, skill_version, quota_state, elastic_only, api_key_hash, api_key_prefix, created_at, updated_at)
           VALUES (?, ?, ?, 'idle', 1, 'v1', 'ok', ?, ?, ?, ?, ?)`,
          id,
          role,
          defaultLabelForRole(role),
          id === "CTR-05" ? 1 : 0,
          k.keyHash,
          k.prefix,
          nowIso,
          nowIso
        );
        this.sql.exec(
          `INSERT INTO project_nodes (project_id, node_id, created_at) VALUES (?, ?, ?)`,
          projId,
          id,
          nowIso
        );
      }

      return {
        status: 201,
        body: {
          project_id: projId,
          operator: { id: "op_android_main", api_key: kOp.rawKey },
          nodes: {
            "CTR-01": { role: "planner", api_key: kCtr01.rawKey },
            "CTR-02": { role: "research", api_key: kCtr02.rawKey },
            "CTR-05": { role: "failover", api_key: kCtr05.rawKey },
          },
        },
      };
    });
  }


  async createNode(
    operatorId: string,
    input: {
      node_id: string;
      role: string;
      label?: string;
      project_ids?: string[];
      status: "active" | "online" | "idle" | "offline" | "disabled";
      skills?: string[];
      capabilities?: Record<string, any>;
      elastic_only?: boolean;
    }
  ): Promise<DoHttpResult> {
    const newKey = await generateApiKey("node");
    return this.ctx.storage.transactionSync(() => {
      const existing = this.sql
        .exec<{ id: string }>(`SELECT id FROM nodes WHERE id = ? LIMIT 1`, input.node_id)
        .toArray()[0];
      if (existing) {
        return { status: 409, body: { error: "NODE_ALREADY_EXISTS", node_id: input.node_id } };
      }

      const projectIds = input.project_ids && input.project_ids.length > 0 ? Array.from(new Set(input.project_ids)) : ["prj_mvp_01"];
      for (const pid of projectIds) {
        const proj = this.sql.exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, pid).toArray()[0];
        if (!proj) {
          return { status: 404, body: { error: "PROJECT_NOT_FOUND", project_id: pid } };
        }
      }

      const nowIso = nowRfc3339();
      const label = input.label?.trim() || defaultLabelForRole(input.role);

      const skills = Array.from(new Set(input.skills ?? []));
      const capabilities = input.capabilities ?? {};
      const elasticOnly = input.elastic_only ? 1 : 0;
      this.sql.exec(
        `INSERT INTO nodes (id, role, label, status, protocol_version, skill_version, quota_state, skills_json, capabilities_json, elastic_only, api_key_hash, api_key_prefix, created_at, updated_at)
         VALUES (?, ?, ?, ?, 1, 'v1', 'ok', ?, ?, ?, ?, ?, ?, ?)`,
        input.node_id,
        input.role,
        label,
        input.status,
        JSON.stringify(skills),
        JSON.stringify(capabilities),
        elasticOnly,
        newKey.keyHash,
        newKey.prefix,
        nowIso,
        nowIso
      );

      for (const pid of projectIds) {
        this.sql.exec(
          `INSERT OR IGNORE INTO project_nodes (project_id, node_id, created_at) VALUES (?, ?, ?)`,
          pid,
          input.node_id,
          nowIso
        );
      }

      this.sql.exec(
        `INSERT OR IGNORE INTO wake_epochs (role, epoch, updated_at) VALUES (?, 1, ?)`,
        input.role,
        nowIso
      );
      this.sql.exec(
        `INSERT INTO admin_audit_log (id, actor_id, action, target_id, detail_json, created_at)
         VALUES (?, ?, 'node_created', ?, ?, ?)`,
        uid("aud"),
        operatorId,
        input.node_id,
        JSON.stringify({ role: input.role, label, status: input.status, project_ids: projectIds }),
        nowIso
      );
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);

      return {
        status: 201,
        body: {
          node_id: input.node_id,
          role: input.role,
          label,
          status: normalizeAdminStatus(input.status, null, nowIso),
          liveness: "offline",
          last_heartbeat_at: null,
          skills,
          capabilities,
          elastic_only: Boolean(elasticOnly),
          scale_state: "active",
          project_ids: projectIds,
          api_key: newKey.rawKey,
        },
      };
    });
  }

  async updateNode(
    nodeId: string,
    operatorId: string,
    input: {
      role?: string;
      label?: string;
      status?: "active" | "online" | "offline" | "disabled" | "cooldown";
      project_ids?: string[];
      skills?: string[];
      capabilities?: Record<string, any>;
      elastic_only?: boolean;
    }
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const node = this.sql
        .exec<{ id: string; role: string; label: string | null; status: string; skills_json: string; capabilities_json: string; elastic_only: number }>(
          `SELECT id, role, label, status, skills_json, capabilities_json, elastic_only FROM nodes WHERE id = ? LIMIT 1`,
          nodeId
        )
        .toArray()[0];
      if (!node) {
        return { status: 404, body: { error: "NODE_NOT_FOUND", node_id: nodeId } };
      }

      const nowIso = nowRfc3339();
      let finalProjectIds: string[] = [];

      if (input.project_ids !== undefined) {
        const deduped = Array.from(new Set(input.project_ids));
        for (const pid of deduped) {
          const proj = this.sql.exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, pid).toArray()[0];
          if (!proj) {
            return { status: 404, body: { error: "PROJECT_NOT_FOUND", project_id: pid } };
          }
        }
        this.sql.exec(`DELETE FROM project_nodes WHERE node_id = ?`, nodeId);
        for (const pid of deduped) {
          this.sql.exec(
            `INSERT INTO project_nodes (project_id, node_id, created_at) VALUES (?, ?, ?)`,
            pid,
            nodeId,
            nowIso
          );
        }
        finalProjectIds = deduped;
      } else {
        finalProjectIds = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM project_nodes WHERE node_id = ? ORDER BY project_id ASC`, nodeId)
          .toArray()
          .map((r) => r.project_id);
      }

      const nextRole = input.role ?? node.role;
      const nextLabel = input.label !== undefined ? input.label.trim() : (node.label ?? defaultLabelForRole(nextRole));
      const nextStatus = input.status ?? node.status;
      const nextSkills = input.skills !== undefined ? Array.from(new Set(input.skills)) : safeJsonParse<string[]>(node.skills_json, []);
      const nextCaps = input.capabilities !== undefined ? input.capabilities : safeJsonParse<Record<string, any>>(node.capabilities_json, {});
      const nextElastic = input.elastic_only !== undefined ? (input.elastic_only ? 1 : 0) : node.elastic_only;

      this.sql.exec(
        `UPDATE nodes SET role = ?, label = ?, status = ?, skills_json = ?, capabilities_json = ?, elastic_only = ?, updated_at = ? WHERE id = ?`,
        nextRole,
        nextLabel,
        nextStatus,
        JSON.stringify(nextSkills),
        JSON.stringify(nextCaps),
        nextElastic,
        nowIso,
        nodeId
      );

      if (input.role) {
        this.sql.exec(
          `INSERT OR IGNORE INTO wake_epochs (role, epoch, updated_at) VALUES (?, 1, ?)`,
          nextRole,
          nowIso
        );
      }

      this.sql.exec(
        `INSERT INTO admin_audit_log (id, actor_id, action, target_id, detail_json, created_at)
         VALUES (?, ?, 'node_updated', ?, ?, ?)`,
        uid("aud"),
        operatorId,
        nodeId,
        JSON.stringify({ role: nextRole, label: nextLabel, status: nextStatus, project_ids: finalProjectIds }),
        nowIso
      );
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);

      return {
        status: 200,
        body: {
          node_id: nodeId,
          role: nextRole,
          label: nextLabel,
          status: nextStatus,
          skills: nextSkills,
          capabilities: nextCaps,
          elastic_only: Boolean(nextElastic),
          project_ids: finalProjectIds,
          updated_at: nowIso,
        },
      };
    });
  }

  async rotateNodeKey(
    nodeId: string,
    operatorId: string,
    input: { release_active_lease: boolean; skill_version?: string; protocol_version?: number }
  ): Promise<DoHttpResult> {
    const newKey = await generateApiKey("node");
    return this.ctx.storage.transactionSync(() => {
      const node = this.sql
        .exec<{ id: string; role: string }>(
          `SELECT id, role FROM nodes WHERE id = ? LIMIT 1`,
          nodeId
        )
        .toArray()[0];
      if (!node) {
        return { status: 404, body: { error: "NODE_NOT_FOUND" } };
      }

      const nowIso = nowRfc3339();
      this.sql.exec(
        `UPDATE nodes
         SET api_key_hash = ?,
             api_key_prefix = ?,
             key_rotated_at = ?,
             skill_version = COALESCE(?, skill_version),
             protocol_version = COALESCE(?, protocol_version),
             updated_at = ?
         WHERE id = ?`,
        newKey.keyHash,
        newKey.prefix,
        nowIso,
        input.skill_version ?? null,
        input.protocol_version ?? null,
        nowIso,
        nodeId
      );

      let releasedTaskId: string | null = null;
      if (input.release_active_lease) {
        const active = this.sql
          .exec<{ id: string; project_id: string; target_role: string; reserved_tokens: number }>(
            `SELECT id, project_id, target_role, reserved_tokens
             FROM tasks WHERE assigned_node_id = ? AND status IN ('accepted', 'running') LIMIT 1`,
            nodeId
          )
          .toArray()[0];
        if (active) {
          releasedTaskId = active.id;
          if (active.reserved_tokens > 0) {
            this.sql.exec(
              `UPDATE projects SET token_reserved = MAX(0, token_reserved - ?), updated_at = ? WHERE id = ?`,
              active.reserved_tokens,
              nowIso,
              active.project_id
            );
          }
          this.sql.exec(
            `UPDATE tasks
             SET status = 'queued',
                 fencing_token = fencing_token + 1,
                 assigned_node_id = NULL,
                 lease_token_hash = NULL,
                 lease_expires_at = NULL,
                 reserved_tokens = 0,
                 updated_at = ?
             WHERE id = ?`,
            nowIso,
            active.id
          );
          insertTaskEventSync(this.sql, {
            taskId: active.id,
            nodeId,
            operatorId,
            eventType: "failover",
            detail: { reason: "node_key_rotated" },
            nowIso,
          });
          bumpWakeEpochSync(this.sql, active.target_role, nowIso);
          bumpWakeEpochSync(this.sql, "failover", nowIso);
        }
      }

      bumpWakeEpochSync(this.sql, node.role, nowIso);
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync();

      return {
        status: 200,
        body: {
          node_id: nodeId,
          role: node.role,
          api_key: newKey.rawKey,
          api_key_prefix: newKey.prefix,
          key_rotated_at: nowIso,
          released_task_id: releasedTaskId,
        },
      };
    });
  }

  // ==================== TASKS & APPROVALS ====================

  async recordPolicyBlocked(
    projectId: string,
    principal: AuthPrincipal,
    field: string
  ): Promise<void> {
    this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const proj = this.sql
        .exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, projectId)
        .toArray()[0];
      if (!proj) return;
      const taskId = uid("tsk_blk");
      this.sql.exec(
        `INSERT INTO tasks (id, project_id, context_hash, target_role, status, side_effect_risk, objective, available_at, created_at, updated_at)
         VALUES (?, ?, 'blocked', 'planner', 'cancelled', 'none', '[POLICY_BLOCKED]', ?, ?, ?)`,
        taskId,
        projectId,
        nowIso,
        nowIso,
        nowIso
      );
      insertTaskEventSync(this.sql, {
        taskId,
        nodeId: principal.kind === "node" ? principal.nodeId : null,
        operatorId: principal.kind === "operator" ? principal.operatorId : null,
        eventType: "policy_blocked",
        detail: { field, code: "SECRET_DETECTED" },
        nowIso,
      });
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
    });
  }

  private wouldCreateDependencyCycleSync(newTaskId: string, depIds: string[]): boolean {
    if (depIds.includes(newTaskId)) return true;
    const visited = new Set<string>();
    const stack = [...depIds];
    while (stack.length > 0) {
      const cur = stack.pop()!;
      if (cur === newTaskId) return true;
      if (visited.has(cur)) continue;
      visited.add(cur);
      const parents = this.sql
        .exec<{ depends_on_task_id: string }>(`SELECT depends_on_task_id FROM task_dependencies WHERE task_id = ?`, cur)
        .toArray();
      for (const row of parents) {
        if (!visited.has(row.depends_on_task_id)) stack.push(row.depends_on_task_id);
      }
    }
    return false;
  }

  async createTask(
    principal: AuthPrincipal,
    input: {
      project_id: string;
      mission_id?: string | null;
      run_id?: string | null;
      parent_task_id?: string | null;
      idempotency_key?: string;
      target_role: NodeRole;
      objective: string;
      context: Record<string, any>;
      acceptance: string[];
      constraints: string[];
      output_limit_words: number;
      token_budget: number;
      max_token_budget?: number;
      lease_duration_secs: number;
      max_runtime_secs: number;
      timeout_secs?: number;
      max_revisions?: number;
      side_effect_risk: string;
      priority: number;
      allow_cache: boolean;
      cache_ttl_secs: number;
      available_at?: string;
      deadline_at?: string;
      depends_on?: Array<string | { task_id: string; condition?: "completed" | "approved"; require_qa_approval?: boolean }>;
      required_skills?: string[];
      execution_method?: "NATIVE" | "EXTERNAL_API" | "BROWSER_AUTOMATION" | "LOCAL_RENDER";
      fallback_method?: "NATIVE" | "EXTERNAL_API" | "BROWSER_AUTOMATION" | "LOCAL_RENDER" | null;
      fallback_config?: Record<string, any>;
      is_pilot?: boolean;
    },
    contextHash: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const nowIso = nowRfc3339();

      const proj = this.sql.exec<{ id: string; status: string }>(`SELECT id, status FROM projects WHERE id = ? LIMIT 1`, input.project_id).toArray()[0];
      if (!proj) return { status: 404, body: { error: "PROJECT_NOT_FOUND" } };

      if (input.mission_id) {
        const mission = this.sql.exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM missions WHERE id = ? LIMIT 1`, input.mission_id).toArray()[0];
        if (!mission) return { status: 404, body: { error: "MISSION_NOT_FOUND" } };
        if (mission.project_id !== input.project_id) return { status: 400, body: { error: "MISSION_PROJECT_MISMATCH" } };
      }

      if (principal.kind === "node") {
        if (principal.role !== "planner") return { status: 403, body: { error: "PLANNER_ROLE_REQUIRED" } };
        const member = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`, input.project_id, principal.nodeId).toArray()[0];
        if (!member) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }

      if (input.idempotency_key) {
        const dup = this.sql.exec<{ id: string; status: string; context_hash: string }>(
          `SELECT id, status, context_hash FROM tasks WHERE project_id = ? AND COALESCE(run_id, '') = COALESCE(?, '') AND idempotency_key = ? LIMIT 1`,
          input.project_id,
          input.run_id ?? null,
          input.idempotency_key
        ).toArray()[0];
        if (dup) {
          return {
            status: 200,
            body: { task_id: dup.id, status: dup.status, context_hash: dup.context_hash, idempotent_replay: true, cache_hit: false },
          };
        }
      }

      if (input.allow_cache) {
        const cached = this.sql
          .exec<{ id: string; result_hash: string | null; result_json: string | null }>(
            `SELECT id, result_hash, result_json FROM tasks
             WHERE project_id = ? AND COALESCE(run_id, '') = COALESCE(?, '') AND context_hash = ?
               AND status = 'approved' AND qa_status = 'approved'
               AND cache_expires_at IS NOT NULL AND cache_expires_at > ?
             ORDER BY updated_at DESC LIMIT 1`,
            input.project_id,
            input.run_id ?? null,
            contextHash,
            nowIso
          )
          .toArray()[0];
        if (cached) {
          return {
            status: 200,
            body: {
              task_id: cached.id,
              status: "completed",
              context_hash: contextHash,
              cache_hit: true,
              result_hash: cached.result_hash,
              result: cached.result_json ? JSON.parse(cached.result_json) : null,
            },
          };
        }
      }

      // Operator-only QA gate relaxation check
      const rawDeps = input.depends_on ?? [];
      const ctxRelaxesQa = input.context?.require_qa_gate === false || input.context?.no_qa_gate === true;
      const depRelaxesQa = rawDeps.some(
        (d) => typeof d !== "string" && (d.condition === "completed" || d.require_qa_approval === false)
      );
      if ((ctxRelaxesQa || depRelaxesQa) && principal.kind !== "operator") {
        return { status: 403, body: { error: "OPERATOR_ONLY_QA_GATE_RELAXATION" } };
      }

      if (input.parent_task_id) {
        const parentTask = this.sql.exec<{ id: string; project_id: string; run_id: string | null; mission_id: string | null }>(
          `SELECT id, project_id, run_id, mission_id FROM tasks WHERE id = ? LIMIT 1`,
          input.parent_task_id
        ).toArray()[0];
        if (!parentTask) return { status: 404, body: { error: "PARENT_TASK_NOT_FOUND" } };
        if (
          parentTask.project_id !== input.project_id ||
          (parentTask.run_id ?? null) !== (input.run_id ?? null) ||
          (parentTask.mission_id ?? null) !== (input.mission_id ?? null)
        ) {
          return { status: 422, body: { error: "CROSS_RUN_DEPENDENCY_FORBIDDEN", parent_task_id: input.parent_task_id } };
        }
      }
      const depSpecsMap = new Map<string, { task_id: string; condition?: "completed" | "approved"; require_qa_approval?: boolean }>();
      for (const raw of rawDeps) {
        if (typeof raw === "string") {
          if (!depSpecsMap.has(raw)) depSpecsMap.set(raw, { task_id: raw });
        } else {
          depSpecsMap.set(raw.task_id, raw);
        }
      }
      const depSpecs = Array.from(depSpecsMap.values());
      const depStatusMap = new Map<string, { id: string; requiredStatus: "completed" | "approved"; satisfied: boolean }>();
      const upsertDepStatus = (id: string, requiredStatus: "completed" | "approved", satisfied: boolean) => {
        const existing = depStatusMap.get(id);
        if (!existing) {
          depStatusMap.set(id, { id, requiredStatus, satisfied });
        } else if (requiredStatus === "approved" && existing.requiredStatus !== "approved") {
          depStatusMap.set(id, { id, requiredStatus: "approved", satisfied });
        }
      };

      for (const spec of depSpecs) {
        const depId = spec.task_id;
        const depTask = this.sql.exec<{ id: string; project_id: string; run_id: string | null; mission_id: string | null; target_role: string; context_json: string; status: string; qa_status: string; quality_score: number | null }>(
          `SELECT id, project_id, run_id, mission_id, target_role, context_json, status, qa_status, quality_score FROM tasks WHERE id = ? LIMIT 1`,
          depId
        ).toArray()[0];
        if (!depTask) return { status: 404, body: { error: "DEPENDENCY_TASK_NOT_FOUND", depends_on_task_id: depId } };
        if (
          depTask.project_id !== input.project_id ||
          (depTask.run_id ?? null) !== (input.run_id ?? null) ||
          (depTask.mission_id ?? null) !== (input.mission_id ?? null)
        ) {
          return { status: 422, body: { error: "CROSS_RUN_DEPENDENCY_FORBIDDEN", depends_on_task_id: depId } };
        }
        if (depTask.status === "cancelled" || depTask.status === "superseded") {
          return { status: 409, body: { error: "DEPENDENCY_TASK_TERMINAL", depends_on_task_id: depId, status: depTask.status } };
        }

        let requiredStatus: "completed" | "approved";
        if (input.target_role !== "qa" && depTask.target_role === "qa") {
          requiredStatus = "approved";
        } else if (spec.condition) {
          requiredStatus = spec.condition;
        } else if (spec.require_qa_approval !== undefined) {
          requiredStatus = spec.require_qa_approval ? "approved" : "completed";
        } else {
          let upCtx: Record<string, unknown> = {};
          try { upCtx = JSON.parse(depTask.context_json || "{}"); } catch {}
          if (upCtx.require_qa_gate === false || upCtx.no_qa_gate === true || upCtx.stage === "ingestion" || upCtx.task_type === "ingestion") {
            requiredStatus = "completed";
          } else if (upCtx.require_qa_gate === true) {
            requiredStatus = "approved";
          } else if (input.target_role === "qa" || depTask.target_role === "planner" || depTask.target_role === "qa" || depTask.target_role === "ingestion") {
            requiredStatus = "completed";
          } else {
            requiredStatus = "approved";
          }
        }

        const satisfied = requiredStatus === "completed"
          ? (depTask.status === "completed" || depTask.status === "approved")
          : (depTask.status === "approved" && depTask.qa_status === "approved" && depTask.quality_score !== null);
        upsertDepStatus(depId, requiredStatus, satisfied);

        if (input.target_role !== "qa" && depTask.target_role === "qa") {
          const auditedProducers = this.sql.exec<{ id: string; status: string; qa_status: string; quality_score: number | null }>(
            `SELECT u.id, u.status, u.qa_status, u.quality_score
             FROM task_dependencies td
             JOIN tasks u ON u.id = td.depends_on_task_id
             WHERE td.task_id = ? AND u.target_role NOT IN ('qa', 'planner', 'ingestion')`,
            depId
          ).toArray();
          for (const prod of auditedProducers) {
            const prodSatisfied = prod.status === "approved" && prod.qa_status === "approved" && prod.quality_score !== null;
            upsertDepStatus(prod.id, "approved", prodSatisfied);
          }
        }
      }
      const depStatuses = Array.from(depStatusMap.values());
      const dependsOn = depStatuses.map((d) => d.id);
      const hasUnsatisfiedDeps = depStatuses.some((d) => !d.satisfied);

      const taskId = uid("tsk");
      if (dependsOn.length > 0 && this.wouldCreateDependencyCycleSync(taskId, dependsOn)) {
        return { status: 400, body: { error: "DAG_CYCLE_DETECTED" } };
      }

      const needsApproval = input.side_effect_risk === "external_write" || input.side_effect_risk === "irreversible";
      const taskStatus = hasUnsatisfiedDeps ? "blocked" : needsApproval ? "waiting_approval" : "queued";
      const availableAt = input.available_at ?? nowIso;
      const cacheExpiresAt = addSecondsRfc3339(nowIso, input.cache_ttl_secs);
      const effectiveMaxBudget = input.max_token_budget ?? input.token_budget;
      const requiredSkills = Array.from(new Set(input.required_skills ?? []));
      const executionMethod = input.execution_method ?? "NATIVE";
      const fallbackMethod = input.fallback_method ?? null;
      const fallbackConfig = input.fallback_config ?? {};
      const isPilot = input.is_pilot ? 1 : 0;

      this.sql.exec(
        `INSERT INTO tasks (
           id, project_id, mission_id, run_id, parent_task_id, idempotency_key, protocol_version,
           context_hash, allow_cache, cache_expires_at, target_role, failover_eligible,
           status, side_effect_risk, priority, objective, context_json, acceptance_json,
           constraints_json, required_skills_json, execution_method, fallback_method, fallback_config_json,
           output_limit_words, token_budget, max_token_budget, is_pilot, lease_duration_secs,
           max_runtime_secs, timeout_secs, max_revisions, available_at, deadline_at, created_at, updated_at
         ) VALUES (?, ?, ?, ?, ?, ?, 1, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        taskId,
        input.project_id,
        input.mission_id ?? null,
        input.run_id ?? null,
        input.parent_task_id ?? null,
        input.idempotency_key ?? null,
        contextHash,
        input.allow_cache ? 1 : 0,
        cacheExpiresAt,
        input.target_role,
        taskStatus,
        input.side_effect_risk,
        input.priority,
        input.objective,
        JSON.stringify(input.context ?? {}),
        JSON.stringify(input.acceptance ?? []),
        JSON.stringify(input.constraints ?? []),
        JSON.stringify(requiredSkills),
        executionMethod,
        fallbackMethod,
        JSON.stringify(fallbackConfig),
        input.output_limit_words,
        effectiveMaxBudget,
        effectiveMaxBudget,
        isPilot,
        input.lease_duration_secs,
        input.max_runtime_secs,
        input.timeout_secs ?? null,
        input.max_revisions ?? 3,
        availableAt,
        input.deadline_at ?? null,
        nowIso,
        nowIso
      );

      for (const dep of depStatuses) {
        this.sql.exec(
          `INSERT INTO task_dependencies (task_id, depends_on_task_id, required_status, satisfied, satisfied_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?)`,
          taskId,
          dep.id,
          dep.requiredStatus,
          dep.satisfied ? 1 : 0,
          dep.satisfied ? nowIso : null,
          nowIso
        );
      }

      insertTaskEventSync(this.sql, {
        taskId,
        nodeId: principal.kind === "node" ? principal.nodeId : null,
        operatorId: principal.kind === "operator" ? principal.operatorId : null,
        eventType: "created",
        detail: {
          target_role: input.target_role,
          side_effect_risk: input.side_effect_risk,
          depends_on: dependsOn,
          required_skills: requiredSkills,
          execution_method: executionMethod,
        },
        nowIso,
      });

      let approvalId: string | null = null;
      if (taskStatus === "waiting_approval") {
        approvalId = uid("apr");
        const expAt = addSecondsRfc3339(nowIso, 1800);
        this.sql.exec(
          `INSERT INTO approvals (id, project_id, task_id, action, scope, status, requested_by, expires_at, created_at)
           VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)`,
          approvalId,
          input.project_id,
          taskId,
          input.side_effect_risk,
          input.objective.slice(0, 120),
          principal.kind === "node" ? principal.nodeId : principal.operatorId,
          expAt,
          nowIso
        );
        this.insertApprovalReqMirrorSync({
          projectId: input.project_id,
          taskId,
          approvalId,
          missionId: input.mission_id ?? null,
          summary: input.objective,
          expiresAt: expAt,
          nodeId: principal.kind === "node" ? principal.nodeId : null,
          nodeRole: principal.kind === "node" ? principal.role : null,
          nowIso,
        });
        insertTaskEventSync(this.sql, {
          taskId,
          nodeId: principal.kind === "node" ? principal.nodeId : null,
          operatorId: principal.kind === "operator" ? principal.operatorId : null,
          eventType: "waiting_approval",
          detail: { approval_id: approvalId, expires_at: expAt },
          nowIso,
        });
      } else if (taskStatus === "queued") {
        bumpWakeEpochSync(this.sql, input.target_role, nowIso);
      }

      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      return {
        status: 201,
        body: {
          task_id: taskId,
          mission_id: input.mission_id ?? null,
          run_id: input.run_id ?? null,
          status: taskStatus,
          context_hash: contextHash,
          cache_hit: false,
          approval_id: approvalId,
          depends_on: dependsOn,
          required_skills: requiredSkills,
          execution_method: executionMethod,
          fallback_method: fallbackMethod,
          max_token_budget: effectiveMaxBudget,
          is_pilot: Boolean(isPilot),
        },
      };
    });
  }

  private evaluateClaimEligibilitySync(
    nodeId: string,
    authRole?: NodeRole,
    options: { taskId?: string; nowIso?: string } = {}
  ): ClaimEvaluation {
    const nowIso = options.nowIso ?? nowRfc3339();
    const nowMs = parseRfc3339Ms(nowIso);
    const cluster = this.getClusterStateSync();

    const node = this.sql
      .exec<{ id: string; role: NodeRole; status: string; cooldown_until: string | null; skills_json: string; elastic_only: number }>(
        `SELECT id, role, status, cooldown_until, skills_json, elastic_only FROM nodes WHERE id = ? LIMIT 1`,
        nodeId
      )
      .toArray()[0];
    if (!node) {
      return { kind: "node_gate", gate: "NOT_FOUND", status: 404, body: { error: "NODE_NOT_FOUND" }, detail: `Node ${nodeId} not found` };
    }
    if (node.status === "disabled") {
      return { kind: "node_gate", gate: "DISABLED", status: 403, body: { error: "NODE_DISABLED" }, detail: `Node ${nodeId} is disabled` };
    }

    const isElasticNode = node.elastic_only === 1 || node.id === cluster.elastic_node_id;
    if (isElasticNode && cluster.workload_mode === "LIGHT_ROUTINE" && cluster.elastic_scale_down === 1) {
      return {
        kind: "node_gate",
        gate: "SCALED_DOWN",
        status: 204,
        headers: { "X-MuseHub-Scale-State": "scaled_down" },
        body: null,
        detail: `Node ${nodeId} is scaled down`,
      };
    }

    if (node.cooldown_until && parseRfc3339Ms(node.cooldown_until) > nowMs) {
      const retryAfter = Math.max(1, Math.ceil((parseRfc3339Ms(node.cooldown_until) - nowMs) / 1000));
      return {
        kind: "node_gate",
        gate: "COOLDOWN",
        status: 429,
        headers: { "Retry-After": String(retryAfter) },
        body: { error: "NODE_COOLDOWN", retry_after_seconds: retryAfter },
        detail: `Node ${nodeId} is in cooldown`,
      };
    }

    const active = this.sql
      .exec<{ id: string; lease_expires_at: string }>(
        `SELECT id, lease_expires_at FROM tasks WHERE assigned_node_id = ? AND status IN ('accepted', 'running') AND lease_expires_at > ? LIMIT 1`,
        nodeId,
        nowIso
      )
      .toArray()[0];
    if (active) {
      return {
        kind: "node_gate",
        gate: "BUSY",
        status: 409,
        body: { code: "node_busy", retryable: true, active_task_id: active.id, lease_expires_at: active.lease_expires_at },
        detail: `Node ${nodeId} is busy with task ${active.id}`,
      };
    }

    const effectiveRole = authRole ?? node.role;
    const nodeSkills = new Set(safeJsonParse<string[]>(node.skills_json, []));

    const evaluateTask = (taskId: string): TaskClaimCheckResult => {
      const task = this.sql
        .exec<ClaimCandidateRow>(
          `SELECT t.id, t.project_id, t.mission_id, t.run_id, t.target_role, t.objective, t.context_hash, t.context_json,
                  t.acceptance_json, t.constraints_json, t.required_skills_json,
                  t.execution_method, t.fallback_method, t.fallback_config_json,
                  t.output_limit_words, t.token_budget, t.max_token_budget, t.is_pilot,
                  t.lease_duration_secs, COALESCE(t.timeout_secs, t.max_runtime_secs) AS max_runtime_secs,
                  t.started_at, t.deadline_at, t.fencing_token, t.status, t.available_at, t.failover_eligible
           FROM tasks t WHERE t.id = ? LIMIT 1`,
          taskId
        )
        .toArray()[0];
      if (!task) {
        return { eligible: false, reason_code: "TASK_NOT_QUEUED", detail: `Task ${taskId} not found`, task_id: taskId };
      }
      if (task.status !== "queued") {
        return {
          eligible: false,
          reason_code: "TASK_NOT_QUEUED",
          detail: `Task ${taskId} is ${task.status}, expected queued`,
          task_id: taskId,
        };
      }

      const project = this.sql
        .exec<{ id: string; status: string; token_budget: number; token_reserved: number; token_used: number }>(
          `SELECT id, status, token_budget, token_reserved, token_used FROM projects WHERE id = ? LIMIT 1`,
          task.project_id
        )
        .toArray()[0];
      if (!project || project.status !== "active") {
        return {
          eligible: false,
          reason_code: "PROJECT_NOT_ACTIVE",
          detail: project ? `Project ${task.project_id} is ${project.status}` : `Project ${task.project_id} not found`,
          task_id: task.id,
        };
      }

      const member = this.sql
        .exec<{ node_id: string }>(
          `SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`,
          task.project_id,
          nodeId
        )
        .toArray()[0];
      if (!member) {
        return {
          eligible: false,
          reason_code: "NODE_NOT_IN_PROJECT",
          detail: `Node ${nodeId} is not a member of project ${task.project_id}`,
          task_id: task.id,
        };
      }

      const availableAtMs = parseRfc3339Ms(task.available_at);
      if (Number.isFinite(availableAtMs) ? availableAtMs > nowMs : task.available_at > nowIso) {
        return {
          eligible: false,
          reason_code: "NOT_AVAILABLE_YET",
          detail: `Task ${task.id} is not available until ${task.available_at}`,
          task_id: task.id,
        };
      }

      const failoverEligible =
        effectiveRole === "failover" &&
        task.failover_eligible === 1 &&
        task.target_role !== "qa" &&
        task.target_role !== "planner";
      if (task.target_role !== effectiveRole && !failoverEligible) {
        return {
          eligible: false,
          reason_code: "ROLE_MISMATCH",
          detail: `Task ${task.id} targets ${task.target_role}, node role is ${effectiveRole}`,
          task_id: task.id,
        };
      }

      if (
        project.token_budget !== 0 &&
        project.token_used + project.token_reserved + task.token_budget > project.token_budget
      ) {
        return {
          eligible: false,
          reason_code: "PROJECT_TOKEN_BUDGET_EXCEEDED",
          detail: `Project ${project.id} token budget exhausted for task ${task.id}`,
          task_id: task.id,
        };
      }

      const deps = this.sql
        .exec<{ depends_on_task_id: string; satisfied: number; upstream_status: string | null }>(
          `SELECT td.depends_on_task_id, td.satisfied, up.status AS upstream_status
           FROM task_dependencies td
           LEFT JOIN tasks up ON up.id = td.depends_on_task_id
           WHERE td.task_id = ?
           ORDER BY td.depends_on_task_id ASC`,
          task.id
        )
        .toArray();
      const blockedUpstream = deps.find(
        (d) =>
          d.upstream_status !== null &&
          (d.upstream_status === "blocked" || d.upstream_status === "cancelled" || d.upstream_status === "superseded")
      );
      if (blockedUpstream) {
        return {
          eligible: false,
          reason_code: "UPSTREAM_BLOCKED_OR_CANCELLED",
          detail: `Upstream task ${blockedUpstream.depends_on_task_id} is ${blockedUpstream.upstream_status}`,
          task_id: task.id,
        };
      }
      const unsatisfied = deps.find((d) => d.satisfied === 0);
      if (unsatisfied) {
        return {
          eligible: false,
          reason_code: "DEPENDENCY_UNSATISFIED",
          detail: `Task ${task.id} depends on unresolved task ${unsatisfied.depends_on_task_id}`,
          task_id: task.id,
        };
      }

      const requiredSkills = safeJsonParse<string[]>(task.required_skills_json, []);
      const missingSkills = requiredSkills.filter((skill) => !nodeSkills.has(skill));
      if (missingSkills.length > 0) {
        return {
          eligible: false,
          reason_code: "SKILL_MISMATCH",
          detail: `Node ${nodeId} is missing required skills: ${missingSkills.join(", ")}`,
          task_id: task.id,
        };
      }

      return { eligible: true, task };
    };

    if (options.taskId) {
      const result = evaluateTask(options.taskId);
      if (result.eligible) {
        return { kind: "eligible", task: result.task, queued_checked: 1 };
      }
      return {
        kind: "task_ineligible",
        reason_code: result.reason_code,
        detail: result.detail,
        task_id: result.task_id,
        queued_checked: 1,
      };
    }

    let offset = 0;
    let checked = 0;
    let topReason: ClaimReasonCode | null = null;
    let topDetail: string | null = null;
    let topTaskId: string | null = null;
    const pageSize = 50;
    while (true) {
      const rows = this.sql
        .exec<{ id: string }>(
          `SELECT id FROM tasks WHERE status = 'queued' ORDER BY priority DESC, created_at ASC, id ASC LIMIT ? OFFSET ?`,
          pageSize,
          offset
        )
        .toArray();
      if (rows.length === 0) break;
      for (const row of rows) {
        checked += 1;
        const result = evaluateTask(row.id);
        if (result.eligible) {
          return { kind: "eligible", task: result.task, queued_checked: checked };
        }
        if (topReason === null) {
          topReason = result.reason_code;
          topDetail = result.detail;
          topTaskId = result.task_id;
        }
      }
      if (rows.length < pageSize) break;
      offset += pageSize;
    }

    return {
      kind: "task_ineligible",
      reason_code: topReason ?? "NO_QUEUED_TASKS",
      detail: topDetail ?? "No queued tasks available",
      task_id: topTaskId,
      queued_checked: checked,
    };
  }

  async checkClaimEligibility(nodeId: string, taskId?: string | null): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const evaluation = this.evaluateClaimEligibilitySync(nodeId, undefined, {
        taskId: taskId ?? undefined,
      });
      if (evaluation.kind === "node_gate") {
        if (evaluation.gate === "NOT_FOUND") {
          return { status: 404, body: { error: "NODE_NOT_FOUND", node_id: nodeId } };
        }
        if (evaluation.gate === "DISABLED") {
          return { status: 403, body: { error: "NODE_DISABLED", node_id: nodeId } };
        }
        return {
          status: 200,
          body: {
            node_id: nodeId,
            task_id: taskId ?? null,
            eligible: false,
            reason_code: `NODE_${evaluation.gate}`,
            detail: evaluation.detail,
            queued_checked: 0,
          },
        };
      }
      if (evaluation.kind === "eligible") {
        return {
          status: 200,
          body: {
            node_id: nodeId,
            task_id: evaluation.task.id,
            eligible: true,
            reason_code: null,
            detail: null,
            queued_checked: evaluation.queued_checked,
          },
        };
      }
      return {
        status: 200,
        body: {
          node_id: nodeId,
          task_id: evaluation.task_id,
          eligible: false,
          reason_code: evaluation.reason_code,
          detail: evaluation.detail,
          queued_checked: evaluation.queued_checked,
        },
      };
    });
  }

  async claimTask(
    nodeId: string,
    authRole: NodeRole,
    strict?: { task_id: string; expected_context_hash: string }
  ): Promise<DoHttpResult> {
    const lease = await generateOpaqueToken("lease");
    return this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const nowIso = nowRfc3339();
      const evaluation = this.evaluateClaimEligibilitySync(nodeId, authRole, {
        taskId: strict?.task_id,
        nowIso,
      });

      if (evaluation.kind === "node_gate") {
        if (evaluation.gate === "SCALED_DOWN") {
          this.sql.exec(`UPDATE nodes SET scale_state = 'scaled_down', last_claim_at = ?, last_seen_at = ?, updated_at = ? WHERE id = ?`, nowIso, nowIso, nowIso, nodeId);
          this.bufferRoutineMetric(nodeId, "claim_empty", nowIso);
          this.recomputeNextAlarmSync(hasMore);
          return {
            status: 204,
            headers: {
              ...(evaluation.headers ?? {}),
              "X-MuseHub-Claim-Reason": "NODE_SCALED_DOWN",
              "X-MuseHub-Queued-Checked": "0",
            } as Record<string, string>,
            body: null,
          };
        }
        if (evaluation.gate === "NOT_FOUND" || evaluation.gate === "DISABLED") {
          return { status: evaluation.status, body: evaluation.body };
        }

        this.sql.exec(`UPDATE nodes SET scale_state = 'active', last_claim_at = ?, last_seen_at = ?, updated_at = ? WHERE id = ?`, nowIso, nowIso, nowIso, nodeId);
        if (evaluation.gate === "COOLDOWN") {
          this.recomputeNextAlarmSync(hasMore);
          return { status: evaluation.status, headers: evaluation.headers, body: evaluation.body };
        }
        if (evaluation.gate === "BUSY") {
          this.bufferRoutineMetric(nodeId, "claim_busy", nowIso);
          this.recomputeNextAlarmSync(hasMore);
          return { status: evaluation.status, body: evaluation.body };
        }
        return { status: evaluation.status, headers: evaluation.headers, body: evaluation.body };
      }

      this.sql.exec(`UPDATE nodes SET scale_state = 'active', last_claim_at = ?, last_seen_at = ?, updated_at = ? WHERE id = ?`, nowIso, nowIso, nowIso, nodeId);

      if (evaluation.kind === "task_ineligible") {
        if (strict) {
          return {
            status: 409,
            body: {
              error: "TASK_NOT_CLAIMABLE",
              reason_code: evaluation.reason_code,
              detail: evaluation.detail,
            },
          };
        }
        this.bufferRoutineMetric(nodeId, "claim_empty", nowIso);
        this.recomputeNextAlarmSync(hasMore);
        return {
          status: 204,
          headers: {
            "X-MuseHub-Claim-Reason": evaluation.reason_code,
            "X-MuseHub-Queued-Checked": String(evaluation.queued_checked),
          } as Record<string, string>,
          body: null,
        };
      }

      const candidate = evaluation.task;
      if (
        strict &&
        candidate.context_hash.toLowerCase() !== strict.expected_context_hash.toLowerCase()
      ) {
        return { status: 409, body: { error: "CONTEXT_HASH_MISMATCH" } };
      }

      const startedAt = candidate.started_at ?? nowIso;
      const runtimeCap = computeRuntimeCapIso(startedAt, candidate.max_runtime_secs, candidate.deadline_at);
      const rawLeaseExp = addSecondsRfc3339(nowIso, candidate.lease_duration_secs);
      const leaseExp = minIso(rawLeaseExp, runtimeCap);
      const nextFencing = candidate.fencing_token + 1;

      if (candidate.token_budget > 0) {
        this.sql.exec(`UPDATE projects SET token_reserved = token_reserved + ?, updated_at = ? WHERE id = ?`, candidate.token_budget, nowIso, candidate.project_id);
      }

      this.sql.exec(
        `UPDATE tasks
         SET status = 'accepted', assigned_node_id = ?, reserved_tokens = ?, fencing_token = ?,
             attempt_count = attempt_count + 1, lease_token_hash = ?, started_at = ?, lease_expires_at = ?, updated_at = ?
         WHERE id = ? AND status = 'queued'`,
        nodeId, candidate.token_budget, nextFencing, lease.hash, startedAt, leaseExp, nowIso, candidate.id
      );

      this.sql.exec(`UPDATE nodes SET status = 'busy', updated_at = ? WHERE id = ?`, nowIso, nodeId);
      this.bufferRoutineMetric(nodeId, "claim_hit", nowIso);
      insertTaskEventSync(this.sql, { taskId: candidate.id, nodeId, eventType: "claim_hit", detail: { fencing_token: nextFencing, role: candidate.target_role }, nowIso });
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      const inputArtifacts = candidate.mission_id
        ? this.sql
            .exec<{
              id: string; source_type: string; kind: string; title: string; mime_type: string;
              sha256: string | null; size_bytes: number; upload_status: string; drive_url: string | null;
              drive_file_id: string | null; extraction_status: string; extraction_metadata_json: string;
            }>(
              `SELECT id, source_type, kind, title, mime_type, sha256, size_bytes, upload_status,
                      drive_url, drive_file_id, extraction_status, extraction_metadata_json
               FROM input_artifacts WHERE mission_id = ? AND (task_id IS NULL OR task_id = ?) ORDER BY created_at ASC`,
              candidate.mission_id, candidate.id
            )
            .toArray()
            .map((ia) => ({ ...ia, extraction_metadata: safeJsonParse<Record<string, any>>(ia.extraction_metadata_json, {}) }))
        : [];

      return {
        status: 200,
        body: {
          v: 2,
          task_id: candidate.id,
          project_id: candidate.project_id,
          mission_id: candidate.mission_id,
          run_id: candidate.run_id,
          role: candidate.target_role,
          context_hash: candidate.context_hash,
          fencing_token: nextFencing,
          lease_token: lease.token,
          lease_expires_at: leaseExp,
          objective: candidate.objective,
          context: safeJsonParse<Record<string, any>>(candidate.context_json, {}),
          acceptance: safeJsonParse<string[]>(candidate.acceptance_json, []),
          constraints: safeJsonParse<string[]>(candidate.constraints_json, []),
          required_skills: safeJsonParse<string[]>(candidate.required_skills_json, []),
          execution_method: candidate.execution_method,
          fallback_method: candidate.fallback_method,
          fallback_config: safeJsonParse<Record<string, any>>(candidate.fallback_config_json, {}),
          output_limit_words: candidate.output_limit_words,
          max_token_budget: candidate.max_token_budget || candidate.token_budget,
          is_pilot: Boolean(candidate.is_pilot),
          input_artifacts: inputArtifacts,
        },
      };
    });
  }

  async heartbeatNode(
    nodeId: string,
    input: {
      protocol_version?: number;
      skill_version?: string;
      quota_state?: "ok" | "low" | "cooldown";
      skills?: string[];
      capabilities?: Record<string, any>;
      helper_version?: string;
      helper_sha256?: string;
    } = {}
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const nowMs = Date.now();
      const cluster = this.getClusterStateSync();
      const node = this.sql
        .exec<{
          id: string; role: string; label: string | null; status: string; protocol_version: number;
          skill_version: string; quota_state: string; skills_json: string; capabilities_json: string;
          elastic_only: number; scale_state: string; cooldown_until: string | null;
          helper_version: string | null; helper_sha256: string | null;
        }>(
          `SELECT id, role, label, status, protocol_version, skill_version, quota_state,
                  skills_json, capabilities_json, elastic_only, scale_state, cooldown_until,
                  helper_version, helper_sha256
           FROM nodes WHERE id = ? LIMIT 1`,
          nodeId
        )
        .toArray()[0];

      if (!node) return { status: 404, body: { error: "NODE_NOT_FOUND", node_id: nodeId } };
      if (node.status === "disabled") return { status: 403, body: { error: "NODE_DISABLED", node_id: nodeId } };

      const nextProto = input.protocol_version ?? node.protocol_version;
      const nextSkill = input.skill_version ?? node.skill_version;
      const nextQuota = input.quota_state ?? node.quota_state;
      const nextSkills = input.skills !== undefined ? Array.from(new Set(input.skills)) : safeJsonParse<string[]>(node.skills_json, []);
      const nextCaps = input.capabilities !== undefined ? input.capabilities : safeJsonParse<Record<string, any>>(node.capabilities_json, {});
      const isElastic = node.elastic_only === 1 || node.id === cluster.elastic_node_id;
      const nextScaleState = isElastic && cluster.workload_mode === "LIGHT_ROUTINE" && cluster.elastic_scale_down === 1 ? "scaled_down" : "active";

      const nextHelperVer = input.helper_version ?? node.helper_version ?? null;
      const nextHelperSha = input.helper_sha256 ?? node.helper_sha256 ?? null;
      this.sql.exec(
        `UPDATE nodes
         SET last_heartbeat_at = ?, last_seen_at = ?, protocol_version = ?, skill_version = ?,
             quota_state = ?, skills_json = ?, capabilities_json = ?, scale_state = ?,
             helper_version = ?, helper_sha256 = ?, updated_at = ?
         WHERE id = ?`,
        nowIso, nowIso, nextProto, nextSkill, nextQuota, JSON.stringify(nextSkills), JSON.stringify(nextCaps), nextScaleState,
        nextHelperVer, nextHelperSha, nowIso, nodeId
      );
      this.bufferRoutineMetric(nodeId, "heartbeat", nowIso);

      return {
        status: 200,
        body: {
          node_id: node.id,
          role: node.role,
          label: node.label ?? defaultLabelForRole(node.role),
          status: normalizeAdminStatus(node.status, node.cooldown_until, nowIso),
          liveness: computeNodeLiveness(nowIso, nowMs, cluster.heartbeat_ttl_secs, cluster.stale_ttl_secs),
          last_heartbeat_at: nowIso,
          heartbeat_ttl_secs: cluster.heartbeat_ttl_secs,
          stale_ttl_secs: cluster.stale_ttl_secs,
          skills: nextSkills,
          capabilities: nextCaps,
          elastic_only: Boolean(node.elastic_only),
          scale_state: nextScaleState,
          helper_version: nextHelperVer,
          helper_sha256: nextHelperSha,
          workload_mode: cluster.workload_mode,
        },
      };
    });
  }

  async heartbeatTask(
    taskId: string,
    nodeId: string,
    fencingToken: number,
    leaseTokenHash: string,
    extendSecs: number,
    progressNote?: string,
    phase?: string,
    progressPct?: number
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const nowIso = nowRfc3339();
      const nowMs = parseRfc3339Ms(nowIso);

      const nodeRow = this.sql
        .exec<{ status: string }>(`SELECT status FROM nodes WHERE id = ? LIMIT 1`, nodeId)
        .toArray()[0];
      if (!nodeRow || nodeRow.status === "disabled") {
        return { status: 403, body: { error: "NODE_DISABLED" } };
      }

      const task = this.sql
        .exec<{
          id: string;
          status: string;
          assigned_node_id: string | null;
          fencing_token: number;
          lease_token_hash: string | null;
          started_at: string | null;
          max_runtime_secs: number;
          deadline_at: string | null;
        }>(
          `SELECT id, status, assigned_node_id, fencing_token, lease_token_hash, started_at, COALESCE(timeout_secs, max_runtime_secs) AS max_runtime_secs, deadline_at
           FROM tasks WHERE id = ? LIMIT 1`,
          taskId
        )
        .toArray()[0];

      if (!task) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (
        task.assigned_node_id !== nodeId ||
        task.fencing_token !== fencingToken ||
        task.lease_token_hash !== leaseTokenHash ||
        (task.status !== "accepted" && task.status !== "running")
      ) {
        this.recomputeNextAlarmSync(hasMore);
        return { status: 409, body: { error: "STALE_FENCING_OR_LEASE" } };
      }

      const capIso = task.started_at
        ? computeRuntimeCapIso(task.started_at, task.max_runtime_secs, task.deadline_at)
        : task.deadline_at;
      if (capIso && nowMs >= parseRfc3339Ms(capIso)) {
        this.recomputeNextAlarmSync(hasMore);
        return { status: 409, body: { error: "TASK_MAX_RUNTIME_EXCEEDED" } };
      }

      const rawExp = addSecondsRfc3339(nowIso, extendSecs);
      const nextExp = capIso ? minIso(rawExp, capIso) : rawExp;

      this.sql.exec(
        `UPDATE tasks SET status = 'running', lease_expires_at = ?, updated_at = ?
         WHERE id = ? AND fencing_token = ? AND status IN ('accepted', 'running')`,
        nextExp,
        nowIso,
        taskId,
        fencingToken
      );
      this.sql.exec(`UPDATE nodes SET last_heartbeat_at = ?, last_seen_at = ?, updated_at = ? WHERE id = ?`, nowIso, nowIso, nowIso, nodeId);
      this.bufferRoutineMetric(nodeId, "heartbeat", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      return { status: 200, body: { task_id: taskId, status: "running", lease_expires_at: nextExp, phase: phase ?? "in_progress", progress_pct: progressPct ?? null, progress_note: progressNote ?? null } };
    });
  }

  private satisfyDependenciesForUpstreamSync(
    upstreamTaskId: string,
    nowIso: string,
    actor: { nodeId?: string | null; operatorId?: string | null },
    qaApproved: boolean
  ): string[] {
    const impacted = this.sql
      .exec<{ task_id: string; target_role: string; required_status: string }>(
        `SELECT DISTINCT td.task_id, t.target_role, td.required_status
         FROM task_dependencies td
         JOIN tasks t ON t.id = td.task_id
         WHERE td.depends_on_task_id = ? AND td.satisfied = 0`,
        upstreamTaskId
      )
      .toArray();

    const unblockedTaskIds: string[] = [];
    for (const depRow of impacted) {
      const canSatisfy = depRow.required_status === "completed" ? true : qaApproved;
      if (!canSatisfy) continue;

      this.sql.exec(
        `UPDATE task_dependencies SET satisfied = 1, satisfied_at = ?
         WHERE task_id = ? AND depends_on_task_id = ? AND satisfied = 0`,
        nowIso,
        depRow.task_id,
        upstreamTaskId
      );

      const remaining = this.sql
        .exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM task_dependencies WHERE task_id = ? AND satisfied = 0`, depRow.task_id)
        .one().cnt;

      if (remaining === 0) {
        const child = this.sql
          .exec<{ id: string; project_id: string; status: string; target_role: string; side_effect_risk: string; objective: string }>(
            `SELECT id, project_id, status, target_role, side_effect_risk, objective FROM tasks WHERE id = ? LIMIT 1`,
            depRow.task_id
          )
          .toArray()[0];
        if (child && child.status === "blocked") {
          const needsApproval = child.side_effect_risk === "external_write" || child.side_effect_risk === "irreversible";
          const unblockedStatus = needsApproval ? "waiting_approval" : "queued";
          this.sql.exec(`UPDATE tasks SET status = ?, updated_at = ? WHERE id = ? AND status = 'blocked'`, unblockedStatus, nowIso, child.id);
          if (needsApproval) {
            const approvalId = uid("apr");
            const expAt = addSecondsRfc3339(nowIso, 1800);
            this.sql.exec(
              `INSERT INTO approvals (id, project_id, task_id, action, scope, status, requested_by, expires_at, created_at) VALUES (?, ?, ?, ?, ?, 'pending', ?, ?, ?)`,
              approvalId, child.project_id, child.id, child.side_effect_risk, child.objective.slice(0, 120), actor.nodeId ?? actor.operatorId ?? "system", expAt, nowIso
            );
            let actorRole: string | null = null;
            if (actor.nodeId) {
              actorRole =
                this.sql
                  .exec<{ role: string }>(`SELECT role FROM nodes WHERE id = ? LIMIT 1`, actor.nodeId)
                  .toArray()[0]?.role ?? null;
            }
            this.insertApprovalReqMirrorSync({
              projectId: child.project_id,
              taskId: child.id,
              approvalId,
              summary: child.objective,
              expiresAt: expAt,
              nodeId: actor.nodeId ?? null,
              nodeRole: actorRole,
              nowIso,
            });
            insertTaskEventSync(this.sql, {
              taskId: child.id, nodeId: actor.nodeId ?? null, operatorId: actor.operatorId ?? null,
              eventType: "waiting_approval", detail: { approval_id: approvalId, expires_at: expAt }, nowIso,
            });
          } else {
            bumpWakeEpochSync(this.sql, child.target_role, nowIso);
          }
          insertTaskEventSync(this.sql, {
            taskId: child.id, nodeId: actor.nodeId ?? null, operatorId: actor.operatorId ?? null,
            eventType: "dag_unblocked", detail: { unblocked_by_task_id: upstreamTaskId, next_status: unblockedStatus }, nowIso,
          });
          unblockedTaskIds.push(child.id);
        }
      }
    }
    return unblockedTaskIds;
  }

  private getProjectPolicyThresholdSync(projectId: string): number {
    const proj = this.sql.exec<{ policy_json: string }>(`SELECT policy_json FROM projects WHERE id = ? LIMIT 1`, projectId).toArray()[0];
    const policy = safeJsonParse<Record<string, unknown>>(proj?.policy_json, {});
    const t = policy.min_quality_threshold;
    return typeof t === "number" && Number.isFinite(t) && t >= 0 && t <= 100 ? t : 80.0;
  }

  private revokeDownstreamApprovalsSync(
    upstreamTaskId: string,
    nowIso: string,
    actor: { nodeId?: string | null; operatorId?: string | null }
  ): string[] {
    const impacted = this.sql
      .exec<{ task_id: string; status: string; target_role: string }>(
        `SELECT DISTINCT td.task_id, t.status, t.target_role
         FROM task_dependencies td
         JOIN tasks t ON t.id = td.task_id
         WHERE td.depends_on_task_id = ? AND td.required_status = 'approved'`,
        upstreamTaskId
      )
      .toArray();

    this.sql.exec(
      `UPDATE task_dependencies SET satisfied = 0, satisfied_at = NULL
       WHERE depends_on_task_id = ? AND required_status = 'approved'`,
      upstreamTaskId
    );

    const revertedIds: string[] = [];
    for (const row of impacted) {
      if (row.status === "queued") {
        this.sql.exec(`UPDATE tasks SET status = 'blocked', updated_at = ? WHERE id = ? AND status = 'queued'`, nowIso, row.task_id);
        insertTaskEventSync(this.sql, {
          taskId: row.task_id,
          nodeId: actor.nodeId ?? null,
          operatorId: actor.operatorId ?? null,
          eventType: "needs_review",
          detail: { reason: "upstream_approval_revoked", upstream_task_id: upstreamTaskId, reverted_to: "blocked" },
          nowIso,
        });
        revertedIds.push(row.task_id);
      } else if (row.status === "accepted" || row.status === "running") {
        insertTaskEventSync(this.sql, {
          taskId: row.task_id,
          nodeId: actor.nodeId ?? null,
          operatorId: actor.operatorId ?? null,
          eventType: "needs_review",
          detail: { reason: "upstream_approval_revoked", upstream_task_id: upstreamTaskId, current_status: row.status },
          nowIso,
        });
      }
    }
    return revertedIds;
  }

  async completeTask(
    taskId: string,
    nodeId: string,
    authRole: NodeRole,
    fencingToken: number,
    leaseTokenHash: string,
    actualTokenUsed: number,
    resultJson: string,
    resultHash: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const task = this.sql
        .exec<{
          id: string;
          project_id: string;
          mission_id: string | null;
          run_id: string | null;
          target_role: string;
          status: string;
          assigned_node_id: string | null;
          fencing_token: number;
          lease_token_hash: string | null;
          reserved_tokens: number;
          token_budget: number;
          result_hash: string | null;
        }>(
          `SELECT id, project_id, mission_id, run_id, target_role, status, assigned_node_id, fencing_token, lease_token_hash, reserved_tokens, token_budget, result_hash
           FROM tasks WHERE id = ? LIMIT 1`,
          taskId
        )
        .toArray()[0];

      if (!task) return { status: 404, body: { error: "TASK_NOT_FOUND" } };

      // Separation of duties: QA task can only be completed by a QA node
      if (task.target_role === "qa" && authRole !== "qa") {
        return { status: 403, body: { error: "QA_ROLE_REQUIRED" } };
      }

      // Check idempotency BEFORE expiry check (covers both 'completed' and 'approved')
      if (
        (task.status === "completed" || task.status === "approved") &&
        task.assigned_node_id === nodeId &&
        task.fencing_token === fencingToken &&
        task.lease_token_hash === leaseTokenHash
      ) {
        if (task.result_hash === resultHash) {
          return {
            status: 200,
            body: { task_id: taskId, status: task.status, result_hash: resultHash, idempotent_replay: true },
          };
        }
        return { status: 409, body: { code: "result_conflict", error: "RESULT_CONFLICT" } };
      }

      const hasMore = this.reconcileOverdueItemsSync();
      if (
        task.assigned_node_id !== nodeId ||
        task.fencing_token !== fencingToken ||
        task.lease_token_hash !== leaseTokenHash ||
        (task.status !== "accepted" && task.status !== "running")
      ) {
        this.recomputeNextAlarmSync(hasMore);
        return { status: 409, body: { error: "STALE_FENCING_OR_LEASE" } };
      }

      // Pre-validate QA payload & write-back targets BEFORE mutating SQLite
      let parsedQa: {
        decision: "APPROVED" | "REJECTED" | "REVISION_REQUESTED";
        quality_score: number;
        min_quality_threshold?: number;
        reviewed_task_id?: string;
        target_task_id?: string;
        rubric?: Record<string, unknown>;
        notes?: string;
        summary?: string;
        sample_artifact_id?: string | null;
      } | null = null;
      let validatedQaTargets: Array<{ id: string; project_id: string; mission_id: string | null; run_id: string | null; target_role: string; status: string; assigned_node_id: string | null; revision_count: number; max_revisions: number }> = [];
      let effectiveQaThreshold = 80.0;

      if (task.target_role === "qa") {
        const resObj = safeJsonParse<Record<string, any>>(resultJson, {});
        const qaParse = QaResultSchema.safeParse(resObj);
        if (!qaParse.success) {
          const issues = qaParse.error.issues;
          const hasScoreIssue = issues.some((iss) => iss.path.includes("quality_score"));
          const hasDecisionIssue = issues.some((iss) => iss.path.includes("decision"));
          if (hasDecisionIssue) {
            return { status: 422, body: { error: "QA_DECISION_REQUIRED", details: qaParse.error.flatten() } };
          }
          if (hasScoreIssue) {
            return { status: 422, body: { error: "INVALID_QUALITY_SCORE", details: qaParse.error.flatten() } };
          }
          return { status: 422, body: { error: "QA_RESULT_INVALID", details: qaParse.error.flatten() } };
        }
        parsedQa = qaParse.data;
        const policyThreshold = this.getProjectPolicyThresholdSync(task.project_id);
        effectiveQaThreshold = Math.max(policyThreshold, parsedQa.min_quality_threshold ?? policyThreshold);

        const explicitTarget = parsedQa.reviewed_task_id ?? parsedQa.target_task_id ?? null;
        const depIds = this.sql
          .exec<{ depends_on_task_id: string }>(`SELECT depends_on_task_id FROM task_dependencies WHERE task_id = ?`, taskId)
          .toArray()
          .map((r) => r.depends_on_task_id);

        if (explicitTarget && !depIds.includes(explicitTarget)) {
          return { status: 422, body: { error: "QA_TARGET_NOT_A_DEPENDENCY", target_task_id: explicitTarget } };
        }

        const targetIds = explicitTarget ? [explicitTarget] : depIds;
        for (const targetId of targetIds) {
          const upTask = this.sql
            .exec<{ id: string; project_id: string; mission_id: string | null; run_id: string | null; target_role: string; status: string; assigned_node_id: string | null; revision_count: number; max_revisions: number }>(
              `SELECT id, project_id, mission_id, run_id, target_role, status, assigned_node_id, revision_count, max_revisions FROM tasks WHERE id = ? LIMIT 1`,
              targetId
            )
            .toArray()[0];
          if (!upTask) {
            return { status: 404, body: { error: "QA_TARGET_NOT_FOUND", target_task_id: targetId } };
          }
          if (upTask.project_id !== task.project_id || (upTask.run_id ?? null) !== (task.run_id ?? null)) {
            return { status: 422, body: { error: "QA_TARGET_SCOPE_MISMATCH", target_task_id: targetId } };
          }
          if (upTask.status !== "completed" && upTask.status !== "approved") {
            return { status: 409, body: { error: "QA_TARGET_NOT_REVIEWABLE", target_task_id: targetId, status: upTask.status } };
          }
          if (upTask.assigned_node_id === nodeId) {
            return { status: 403, body: { error: "SELF_REVIEW_FORBIDDEN", target_task_id: targetId } };
          }
          validatedQaTargets.push(upTask);
        }
      }

      const upd = this.sql.exec(
        `UPDATE tasks
         SET status = 'completed',
             result_hash = ?,
             result_json = ?,
             token_used = ?,
             reserved_tokens = 0,
             lease_expires_at = NULL,
             updated_at = ?
         WHERE id = ? AND status IN ('accepted', 'running') AND fencing_token = ?`,
        resultHash,
        resultJson,
        actualTokenUsed,
        nowIso,
        taskId,
        fencingToken
      );

      if (upd.rowsWritten === 0) {
        this.recomputeNextAlarmSync(hasMore);
        return { status: 409, body: { error: "CONCURRENT_STATE_CONFLICT" } };
      }

      this.sql.exec(
        `UPDATE projects
         SET token_reserved = MAX(0, token_reserved - ?),
             token_used = token_used + ?,
             updated_at = ?
         WHERE id = ?`,
        task.reserved_tokens,
        actualTokenUsed,
        nowIso,
        task.project_id
      );

      this.sql.exec(`UPDATE nodes SET status = 'idle', last_heartbeat_at = ?, last_seen_at = ?, updated_at = ? WHERE id = ?`, nowIso, nowIso, nowIso, nodeId);

      const budgetExceeded = task.token_budget > 0 && actualTokenUsed > task.token_budget;
      insertTaskEventSync(this.sql, {
        taskId,
        nodeId,
        eventType: "completed",
        detail: { actual_token_used: actualTokenUsed, budget_exceeded: budgetExceeded },
        nowIso,
      });
      if (budgetExceeded) {
        insertTaskEventSync(this.sql, {
          taskId,
          nodeId,
          eventType: "budget_exceeded",
          detail: { reserved: task.reserved_tokens, actual: actualTokenUsed },
          nowIso,
        });
      }
      const unblockedTaskIds: string[] = [];
      let finalTaskStatus = "completed";
      const qaWrittenBackTasks: string[] = [];

      if (task.target_role === "qa" && parsedQa) {
        const rawDecision = parsedQa.decision;
        const parsedScore = parsedQa.quality_score;
        const isApproved = rawDecision === "APPROVED" && parsedScore >= effectiveQaThreshold;
        const qaStatusVal = isApproved ? "approved" : (rawDecision === "REVISION_REQUESTED" ? "revision_requested" : "rejected");

        if (isApproved) {
          finalTaskStatus = "approved";
          this.sql.exec(`UPDATE tasks SET status = 'approved', qa_status = 'approved', quality_score = ?, updated_at = ? WHERE id = ?`, parsedScore, nowIso, taskId);
        } else {
          this.sql.exec(`UPDATE tasks SET qa_status = ?, quality_score = ?, updated_at = ? WHERE id = ?`, qaStatusVal, parsedScore, nowIso, taskId);
        }

        for (const upTask of validatedQaTargets) {
          const reviewId = uid("qar");
          this.sql.exec(
            `INSERT INTO task_qa_reviews (id, project_id, mission_id, task_id, reviewer_node_id, decision, quality_score, rubric_json, notes, sample_artifact_id, created_at)
             VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
            reviewId, upTask.project_id, upTask.mission_id, upTask.id, nodeId, rawDecision,
            parsedScore, JSON.stringify(parsedQa.rubric ?? {}), String(parsedQa.notes ?? parsedQa.summary ?? ""), parsedQa.sample_artifact_id ?? null, nowIso
          );

          if (isApproved) {
            this.sql.exec(`UPDATE tasks SET status = 'approved', qa_status = 'approved', quality_score = ?, updated_at = ? WHERE id = ?`, parsedScore, nowIso, upTask.id);
            unblockedTaskIds.push(...this.satisfyDependenciesForUpstreamSync(upTask.id, nowIso, { nodeId }, true));
          } else if (rawDecision === "REVISION_REQUESTED") {
            const nextRev = (upTask.revision_count ?? 0) + 1;
            const maxRev = upTask.max_revisions ?? 3;
            if (nextRev > maxRev) {
              this.sql.exec(
                `UPDATE tasks SET status = 'failed', qa_status = 'rejected', quality_score = ?, revision_count = ?, assigned_node_id = NULL, lease_token_hash = NULL, lease_expires_at = NULL, updated_at = ? WHERE id = ?`,
                parsedScore, nextRev, nowIso, upTask.id
              );
              this.revokeDownstreamApprovalsSync(upTask.id, nowIso, { nodeId });
              insertTaskEventSync(this.sql, {
                taskId: upTask.id, nodeId, eventType: "failed",
                detail: { reason: "max_revisions_exceeded", revision_count: nextRev, max_revisions: maxRev }, nowIso,
              });
            } else {
              this.sql.exec(
                `UPDATE tasks SET status = 'queued', qa_status = 'revision_requested', quality_score = ?, revision_count = ?, assigned_node_id = NULL, lease_token_hash = NULL, lease_expires_at = NULL, available_at = ?, updated_at = ? WHERE id = ?`,
                parsedScore, nextRev, nowIso, nowIso, upTask.id
              );
              this.revokeDownstreamApprovalsSync(upTask.id, nowIso, { nodeId });
              bumpWakeEpochSync(this.sql, upTask.target_role, nowIso);
            }
          } else {
            this.sql.exec(`UPDATE tasks SET status = 'failed', qa_status = 'rejected', quality_score = ?, updated_at = ? WHERE id = ?`, parsedScore, nowIso, upTask.id);
            this.revokeDownstreamApprovalsSync(upTask.id, nowIso, { nodeId });
          }

          insertTaskEventSync(this.sql, {
            taskId: upTask.id, nodeId, eventType: "qa_reviewed",
            detail: { review_id: reviewId, qa_task_id: taskId, decision: rawDecision, quality_score: parsedScore, write_back: true }, nowIso,
          });
          qaWrittenBackTasks.push(upTask.id);
        }

        if (isApproved) {
          unblockedTaskIds.push(...this.satisfyDependenciesForUpstreamSync(taskId, nowIso, { nodeId }, true));
        }
      } else {
        // Producer task completed -> immediately unblock any downstream QA Gate tasks!
        unblockedTaskIds.push(...this.satisfyDependenciesForUpstreamSync(taskId, nowIso, { nodeId }, false));
      }

      bumpWakeEpochSync(this.sql, "planner", nowIso);
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      return {
        status: 200,
        body: {
          task_id: taskId,
          status: finalTaskStatus,
          result_hash: resultHash,
          budget_exceeded: budgetExceeded,
          qa_written_back_tasks: qaWrittenBackTasks,
          unblocked_task_ids: Array.from(new Set(unblockedTaskIds)),
        },
      };
    });
  }

  async failTask(
    taskId: string,
    nodeId: string,
    fencingToken: number,
    leaseTokenHash: string,
    reason: string,
    quotaCooldown: boolean,
    cooldownSecs: number,
    actualTokenUsed: number
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const nowIso = nowRfc3339();
      const task = this.sql
        .exec<{
          id: string;
          project_id: string;
          target_role: string;
          status: string;
          assigned_node_id: string | null;
          fencing_token: number;
          lease_token_hash: string | null;
          reserved_tokens: number;
          attempt_count: number;
          max_attempts: number;
        }>(
          `SELECT id, project_id, target_role, status, assigned_node_id, fencing_token, lease_token_hash, reserved_tokens, attempt_count, max_attempts
           FROM tasks WHERE id = ? LIMIT 1`,
          taskId
        )
        .toArray()[0];

      if (!task) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (
        task.assigned_node_id !== nodeId ||
        task.fencing_token !== fencingToken ||
        task.lease_token_hash !== leaseTokenHash ||
        (task.status !== "accepted" && task.status !== "running")
      ) {
        this.recomputeNextAlarmSync(hasMore);
        return { status: 409, body: { error: "STALE_FENCING_OR_LEASE" } };
      }

      const exhausted = task.attempt_count >= task.max_attempts;
      const nextStatus = exhausted ? "dead_letter" : "queued";

      this.sql.exec(
        `UPDATE tasks
         SET status = ?,
             failover_eligible = CASE WHEN ? = 'queued' AND target_role NOT IN ('qa', 'planner') THEN 1 ELSE failover_eligible END,
             assigned_node_id = NULL,
             lease_token_hash = NULL,
             lease_expires_at = NULL,
             reserved_tokens = 0,
             token_used = token_used + ?,
             updated_at = ?
         WHERE id = ? AND status IN ('accepted', 'running') AND fencing_token = ?`,
        nextStatus,
        nextStatus,
        actualTokenUsed,
        nowIso,
        taskId,
        fencingToken
      );

      this.sql.exec(
        `UPDATE projects
         SET token_reserved = MAX(0, token_reserved - ?),
             token_used = token_used + ?,
             updated_at = ?
         WHERE id = ?`,
        task.reserved_tokens,
        actualTokenUsed,
        nowIso,
        task.project_id
      );

      if (quotaCooldown) {
        const cdUntil = addSecondsRfc3339(nowIso, cooldownSecs);
        this.sql.exec(
          `UPDATE nodes SET status = 'cooldown', quota_state = 'cooldown', cooldown_until = ?, updated_at = ? WHERE id = ?`,
          cdUntil,
          nowIso,
          nodeId
        );
      } else {
        this.sql.exec(`UPDATE nodes SET status = 'idle', updated_at = ? WHERE id = ?`, nowIso, nodeId);
      }

      insertTaskEventSync(this.sql, {
        taskId,
        nodeId,
        eventType: quotaCooldown ? "quota_cooldown" : "failed",
        detail: { reason: redactSecrets(reason).slice(0, 400), next_status: nextStatus },
        nowIso,
      });
      if (exhausted) {
        insertTaskEventSync(this.sql, { taskId, nodeId, eventType: "dead_letter", detail: { reason: redactSecrets(reason).slice(0, 400) }, nowIso });
      } else {
        insertTaskEventSync(this.sql, { taskId, nodeId, eventType: "failover", detail: { target_role: task.target_role }, nowIso });
        bumpWakeEpochSync(this.sql, task.target_role, nowIso);
        if (task.target_role !== "qa" && task.target_role !== "planner") {
          bumpWakeEpochSync(this.sql, "failover", nowIso);
        }
      }
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      return { status: 200, body: { task_id: taskId, status: nextStatus, failover_eligible: !exhausted } };
    });
  }

  async qaReviewTask(
    taskId: string,
    principal: AuthPrincipal,
    input: {
      decision: "APPROVED" | "REJECTED" | "REVISION_REQUESTED";
      quality_score: number;
      min_quality_threshold: number;
      rubric: Record<string, any>;
      notes: string;
      sample_artifact_id?: string | null;
    }
  ): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "qa") {
      return { status: 403, body: { error: "QA_ROLE_REQUIRED" } };
    }

    return this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const nowIso = nowRfc3339();
      const task = this.sql
        .exec<{ id: string; project_id: string; mission_id: string | null; status: string; target_role: string; assigned_node_id: string | null; revision_count: number; max_revisions: number }>(
          `SELECT id, project_id, mission_id, status, target_role, assigned_node_id, revision_count, max_revisions FROM tasks WHERE id = ? LIMIT 1`,
          taskId
        )
        .toArray()[0];

      if (!task) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`, task.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
        if (task.assigned_node_id === principal.nodeId) return { status: 403, body: { error: "SELF_REVIEW_FORBIDDEN" } };
      }
      if (task.status !== "completed" && task.status !== "approved") {
        return { status: 409, body: { error: "TASK_NOT_REVIEWABLE", status: task.status } };
      }
      if (input.sample_artifact_id) {
        const sample = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM artifacts WHERE id = ? LIMIT 1`, input.sample_artifact_id)
          .toArray()[0];
        if (!sample) return { status: 404, body: { error: "SAMPLE_ARTIFACT_NOT_FOUND" } };
        if (!this.assertSameProjectSync(task.project_id, sample.project_id)) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
      }

      const policyThreshold = this.getProjectPolicyThresholdSync(task.project_id);
      const effectiveThreshold = Math.max(policyThreshold, input.min_quality_threshold ?? policyThreshold);
      if (input.decision === "APPROVED" && input.quality_score < effectiveThreshold) {
        return {
          status: 422,
          body: { error: "QUALITY_SCORE_BELOW_THRESHOLD", quality_score: input.quality_score, min_quality_threshold: effectiveThreshold },
        };
      }

      const reviewerId = principal.kind === "node" ? principal.nodeId : null;
      const reviewId = uid("qar");
      this.sql.exec(
        `INSERT INTO task_qa_reviews (id, project_id, mission_id, task_id, reviewer_node_id, decision, quality_score, rubric_json, notes, sample_artifact_id, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
        reviewId, task.project_id, task.mission_id, taskId, reviewerId, input.decision,
        input.quality_score, JSON.stringify(input.rubric ?? {}), input.notes ?? "", input.sample_artifact_id ?? null, nowIso
      );

      let nextStatus = task.status;
      let nextQaStatus: "approved" | "revision_requested" | "rejected" = "approved";
      const unblockedTaskIds: string[] = [];

      if (input.decision === "APPROVED") {
        nextStatus = "approved";
        nextQaStatus = "approved";
        this.sql.exec(`UPDATE tasks SET status = 'approved', qa_status = 'approved', quality_score = ?, updated_at = ? WHERE id = ?`, input.quality_score, nowIso, taskId);

        unblockedTaskIds.push(...this.satisfyDependenciesForUpstreamSync(
          taskId,
          nowIso,
          { nodeId: principal.kind === "node" ? principal.nodeId : null, operatorId: principal.kind === "operator" ? principal.operatorId : null },
          true
        ));
      } else if (input.decision === "REVISION_REQUESTED") {
        const nextRev = (task.revision_count ?? 0) + 1;
        const maxRev = task.max_revisions ?? 3;
        const revActor = { nodeId: principal.kind === "node" ? principal.nodeId : null, operatorId: principal.kind === "operator" ? principal.operatorId : null };
        if (nextRev > maxRev) {
          nextStatus = "failed";
          nextQaStatus = "rejected";
          this.sql.exec(
            `UPDATE tasks SET status = 'failed', qa_status = 'rejected', quality_score = ?, revision_count = ?, assigned_node_id = NULL, lease_token_hash = NULL, lease_expires_at = NULL, updated_at = ? WHERE id = ?`,
            input.quality_score, nextRev, nowIso, taskId
          );
          this.revokeDownstreamApprovalsSync(taskId, nowIso, revActor);
          insertTaskEventSync(this.sql, {
            taskId, ...revActor, eventType: "failed",
            detail: { reason: "max_revisions_exceeded", revision_count: nextRev, max_revisions: maxRev }, nowIso,
          });
        } else {
          nextStatus = "queued";
          nextQaStatus = "revision_requested";
          this.sql.exec(
            `UPDATE tasks SET status = 'queued', qa_status = 'revision_requested', quality_score = ?, revision_count = ?, assigned_node_id = NULL, lease_token_hash = NULL, lease_expires_at = NULL, available_at = ?, updated_at = ? WHERE id = ?`,
            input.quality_score, nextRev, nowIso, nowIso, taskId
          );
          this.revokeDownstreamApprovalsSync(taskId, nowIso, revActor);
          bumpWakeEpochSync(this.sql, task.target_role, nowIso);
        }
      } else {
        nextStatus = "failed";
        nextQaStatus = "rejected";
        this.sql.exec(`UPDATE tasks SET status = 'failed', qa_status = 'rejected', quality_score = ?, updated_at = ? WHERE id = ?`, input.quality_score, nowIso, taskId);
        this.revokeDownstreamApprovalsSync(taskId, nowIso, { nodeId: principal.kind === "node" ? principal.nodeId : null, operatorId: principal.kind === "operator" ? principal.operatorId : null });
      }

      insertTaskEventSync(this.sql, {
        taskId, nodeId: principal.kind === "node" ? principal.nodeId : null, operatorId: principal.kind === "operator" ? principal.operatorId : null,
        eventType: "qa_reviewed", detail: { review_id: reviewId, decision: input.decision, quality_score: input.quality_score, unblocked_task_ids: unblockedTaskIds }, nowIso,
      });

      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      return {
        status: 200,
        body: { review_id: reviewId, task_id: taskId, decision: input.decision, status: nextStatus, qa_status: nextQaStatus, quality_score: input.quality_score, unblocked_task_ids: unblockedTaskIds },
      };
    });
  }

  async cancelTask(
    taskId: string,
    principal: AuthPrincipal,
    input: { reason: string; release_node_lease: boolean; status?: "cancelled" | "superseded"; superseded_by_task_id?: string | null }
  ): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "planner") {
      return { status: 403, body: { error: "PLANNER_OR_OPERATOR_REQUIRED" } };
    }
    return this.ctx.storage.transactionSync(() => {
      const hasMore = this.reconcileOverdueItemsSync();
      const nowIso = nowRfc3339();
      const targetStatus = input.status === "superseded" ? "superseded" : "cancelled";
      const task = this.sql.exec<{ id: string; project_id: string; status: string; assigned_node_id: string | null; reserved_tokens: number }>(
        `SELECT id, project_id, status, assigned_node_id, reserved_tokens FROM tasks WHERE id = ? LIMIT 1`, taskId
      ).toArray()[0];

      if (!task) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`, task.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (task.status === "cancelled" || task.status === "superseded") {
        return { status: 200, body: { task_id: taskId, status: task.status, idempotent_replay: true } };
      }
      if (task.status === "approved") return { status: 409, body: { error: "TASK_ALREADY_APPROVED" } };

      if (task.reserved_tokens > 0) {
        this.sql.exec(`UPDATE projects SET token_reserved = MAX(0, token_reserved - ?), updated_at = ? WHERE id = ?`, task.reserved_tokens, nowIso, task.project_id);
      }
      if (input.release_node_lease && task.assigned_node_id) {
        this.sql.exec(`UPDATE nodes SET status = 'idle', updated_at = ? WHERE id = ? AND status = 'busy'`, nowIso, task.assigned_node_id);
      }
      this.sql.exec(`UPDATE tasks SET status = ?, reserved_tokens = 0, lease_token_hash = NULL, lease_expires_at = NULL, updated_at = ? WHERE id = ?`, targetStatus, nowIso, taskId);
      insertTaskEventSync(this.sql, {
        taskId,
        nodeId: principal.kind === "node" ? principal.nodeId : null,
        operatorId: principal.kind === "operator" ? principal.operatorId : null,
        eventType: targetStatus,
        detail: { reason: input.reason, released_node_id: task.assigned_node_id, superseded_by_task_id: input.superseded_by_task_id ?? null },
        nowIso,
      });
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync(hasMore);

      return { status: 200, body: { task_id: taskId, status: targetStatus, released_node_id: task.assigned_node_id, reason: input.reason } };
    });
  }

  private decideApprovalSync(
    approvalId: string,
    operatorId: string,
    decision: "approve" | "reject",
    note: string | undefined,
    nowIso: string,
    opts?: { idempotencyKey?: string; sha256?: string; summary?: string }
  ): DoHttpResult & {
    decisionMessage?: Record<string, unknown> | null;
    decisionToNode?: string;
    decisionBumped?: boolean;
  } {
    const app = this.sql
      .exec<{ id: string; task_id: string; status: string; expires_at: string }>(
        `SELECT id, task_id, status, expires_at FROM approvals WHERE id = ? LIMIT 1`,
        approvalId
      )
      .toArray()[0];

    if (!app) return { status: 404, body: { error: "APPROVAL_NOT_FOUND" } };
    if (app.status !== "pending") {
      return { status: 409, body: { error: "APPROVAL_ALREADY_DECIDED", status: app.status } };
    }

    if (parseRfc3339Ms(app.expires_at) <= parseRfc3339Ms(nowIso)) {
      this.sql.exec(
        `UPDATE approvals SET status = 'expired', decided_at = ? WHERE id = ? AND status = 'pending'`,
        nowIso,
        approvalId
      );
      this.sql.exec(
        `UPDATE node_messages
         SET state = 'revoked', revoked_at = ?, revoked_by = 'system', revoke_reason = 'approval_expired'
         WHERE approval_id = ? AND kind = 'APPROVAL_REQ' AND state = 'pending'`,
        nowIso,
        approvalId
      );
      this.sql.exec(
        `UPDATE tasks SET status = 'dead_letter', updated_at = ? WHERE id = ? AND status = 'waiting_approval'`,
        nowIso,
        app.task_id
      );
      insertTaskEventSync(this.sql, { taskId: app.task_id, operatorId, eventType: "approval_expired", detail: { approval_id: approvalId }, nowIso });
      insertTaskEventSync(this.sql, { taskId: app.task_id, operatorId, eventType: "dead_letter", detail: { reason: "approval_expired" }, nowIso });
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync();
      return { status: 409, body: { error: "APPROVAL_EXPIRED" } };
    }

    const nextAppStatus = decision === "approve" ? "used" : "rejected";
    const upd = this.sql.exec(
      `UPDATE approvals SET status = ?, decided_by = ?, decided_at = ?
       WHERE id = ? AND status = 'pending' AND expires_at > ?`,
      nextAppStatus,
      operatorId,
      nowIso,
      approvalId,
      nowIso
    );
    if (upd.rowsWritten === 0) {
      return { status: 409, body: { error: "APPROVAL_CONFLICT" } };
    }

    const nextTaskStatus = decision === "approve" ? "queued" : "cancelled";
    const taskRow = this.sql
      .exec<{ target_role: string }>(`SELECT target_role FROM tasks WHERE id = ? LIMIT 1`, app.task_id)
      .toArray()[0];

    this.sql.exec(
      `UPDATE tasks SET status = ?, updated_at = ? WHERE id = ? AND status = 'waiting_approval'`,
      nextTaskStatus,
      nowIso,
      app.task_id
    );
    insertTaskEventSync(this.sql, {
      taskId: app.task_id,
      operatorId,
      eventType: "approval_decided",
      detail: { decision, note: note ?? "" },
      nowIso,
    });

    let decisionMessage: Record<string, unknown> | null = null;
    let decisionToNode: string | undefined;
    let decisionBumped = false;
    const req = this.sql
      .exec<NodeMessageRow>(
        `SELECT * FROM node_messages
         WHERE approval_id = ? AND kind = 'APPROVAL_REQ' AND state = 'pending'
         LIMIT 1`,
        approvalId
      )
      .toArray()[0];
    if (req) {
      decisionToNode = req.from_node === "system" ? "system" : req.from_node;
      const nextSeq =
        this.sql
          .exec<{ next_seq: number }>(
            `SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM node_messages WHERE thread_id = ?`,
            req.thread_id
          )
          .toArray()[0]?.next_seq ?? 1;
      const decisionId = uid("nmsg");
      const decisionSummary = (opts?.summary?.trim() || note?.trim() || decision).slice(0, 500);
      const decisionPayload: Record<string, unknown> = {
        decision,
        approval_id: approvalId,
        ...(note ? { note } : {}),
      };
      decisionBumped = this.insertNodeMessageSync({
        id: decisionId,
        threadId: req.thread_id,
        seq: nextSeq,
        projectId: req.project_id,
        workstreamId: req.workstream_id,
        missionId: req.mission_id ?? null,
        taskId: req.task_id ?? app.task_id,
        approvalId,
        replyToId: req.id,
        fromNode: OPERATOR_MAILBOX,
        fromRole: "operator",
        toNode: decisionToNode,
        kind: "DECISION",
        idempotencyKey: opts?.idempotencyKey ?? ("dec:" + approvalId),
        summary: decisionSummary,
        payload: decisionPayload,
        artifactRefs: [],
        sha256: opts?.sha256 ?? sha256HexSync(JSON.stringify(decisionPayload)),
        createdAt: nowIso,
      });
      this.sql.exec(
        `UPDATE node_messages SET state = 'acked', acked_at = ?, acked_by = ? WHERE id = ? AND state = 'pending'`,
        nowIso,
        operatorId,
        req.id
      );
      const inserted = this.sql
        .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, decisionId)
        .toArray()[0];
      decisionMessage = inserted ? this.projectNodeMessage(inserted) : null;
    }

    if (decision === "approve" && taskRow) {
      bumpWakeEpochSync(this.sql, taskRow.target_role, nowIso);
    }
    bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
    this.recomputeNextAlarmSync();

    return {
      status: 200,
      body: { approval_id: approvalId, status: nextAppStatus, task_id: app.task_id, task_status: nextTaskStatus },
      decisionMessage,
      decisionToNode,
      decisionBumped,
    };
  }

  async decideApproval(
    approvalId: string,
    operatorId: string,
    decision: "approve" | "reject",
    note?: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const result = this.decideApprovalSync(
        approvalId,
        operatorId,
        decision,
        note,
        nowRfc3339()
      );
      return { status: result.status, body: result.body };
    });
  }

  // ==================== ARTIFACTS ====================

  async checkArtifactUploadEligibility(
    principal: AuthPrincipal,
    projectId: string,
    taskId: string,
    sizeBytes: number,
    maxProjectBytes = 50 * 1024 * 1024,
    inputRunId: string | null = null,
    leaseTokenHash: string | null = null
  ): Promise<{ ok: boolean; status?: number; error?: string; runId?: string | null }> {
    return this.ctx.storage.transactionSync(() => {
      const proj = this.sql
        .exec<{ id: string; artifact_bytes_used: number }>(
          `SELECT id, artifact_bytes_used FROM projects WHERE id = ? LIMIT 1`,
          projectId
        )
        .toArray()[0];
      if (!proj) return { ok: false, status: 404, error: "PROJECT_NOT_FOUND" };

      if (principal.kind === "node") {
        const mem = this.sql
          .exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, projectId, principal.nodeId)
          .toArray()[0];
        if (!mem) return { ok: false, status: 403, error: "PROJECT_ACCESS_DENIED" };
      }

      const t = this.sql
        .exec<{ id: string; run_id: string | null; status: string; assigned_node_id: string | null; lease_token_hash: string | null }>(
          `SELECT id, run_id, status, assigned_node_id, lease_token_hash FROM tasks WHERE id = ? AND project_id = ? LIMIT 1`,
          taskId,
          projectId
        )
        .toArray()[0];
      if (!t) return { ok: false, status: 404, error: "TASK_NOT_FOUND" };

      if (t.run_id && inputRunId && inputRunId !== t.run_id) {
        return { ok: false, status: 400, error: "RUN_ID_MISMATCH" };
      }

      if (principal.kind === "node") {
        if ((t.status !== "accepted" && t.status !== "running") || t.assigned_node_id !== principal.nodeId) {
          return { ok: false, status: 409, error: "ARTIFACT_UPLOAD_REQUIRES_ACTIVE_LEASE" };
        }
        if (leaseTokenHash && t.lease_token_hash && leaseTokenHash !== t.lease_token_hash) {
          return { ok: false, status: 409, error: "STALE_FENCING_OR_LEASE" };
        }
      }

      if (proj.artifact_bytes_used + sizeBytes > maxProjectBytes) {
        return { ok: false, status: 413, error: "PROJECT_ARTIFACT_QUOTA_EXCEEDED" };
      }
      return { ok: true, runId: t.run_id ?? null };
    });
  }

  async saveArtifactMetadataSync(params: {
    artifactId: string;
    projectId: string;
    taskId: string;
    runId?: string | null;
    nodeId: string;
    kind: string;
    title: string;
    version: number;
    mimeType: string;
    storageBackend: "do_blob" | "r2";
    storageKey: string;
    sha256: string;
    sizeBytes: number;
    summary: string;
    expiresAt?: string;
    blobBytes?: Uint8Array;
  }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      try {
        const taskRow = this.sql.exec<{ run_id: string | null }>(`SELECT run_id FROM tasks WHERE id = ? LIMIT 1`, params.taskId).toArray()[0];
        const effectiveRunId = taskRow?.run_id ?? params.runId ?? null;
        this.sql.exec(
          `INSERT INTO artifacts (
             id, project_id, task_id, run_id, node_id, kind, title, version, mime_type,
             storage_backend, storage_key, sha256, size_bytes, summary, expires_at, created_at
           ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
          params.artifactId,
          params.projectId,
          params.taskId,
          effectiveRunId,
          params.nodeId,
          params.kind,
          params.title,
          params.version,
          params.mimeType,
          params.storageBackend,
          params.storageKey,
          params.sha256,
          params.sizeBytes,
          params.summary,
          params.expiresAt ?? null,
          nowIso
        );
        if (params.storageBackend === "do_blob" && params.blobBytes) {
          this.sql.exec(
            `INSERT INTO artifact_blobs (artifact_id, content_blob, created_at) VALUES (?, ?, ?)`,
            params.artifactId,
            params.blobBytes,
            nowIso
          );
        }
        this.sql.exec(
          `UPDATE projects SET artifact_bytes_used = artifact_bytes_used + ?, updated_at = ? WHERE id = ?`,
          params.sizeBytes,
          nowIso,
          params.projectId
        );
        bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
        return {
          status: 201,
          body: {
            artifact_id: params.artifactId,
            project_id: params.projectId,
            task_id: params.taskId,
            storage_backend: params.storageBackend,
            sha256: params.sha256,
            size_bytes: params.sizeBytes,
            created_at: nowIso,
          },
        };
      } catch (err) {
        return {
          status: 409,
          body: { error: "ARTIFACT_INSERT_CONFLICT", message: String(err) },
        };
      }
    });
  }

  async getArtifactMeta(
    artifactId: string,
    principal: AuthPrincipal,
    scopeCheck?: { projectId?: string | null; runId?: string | null }
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql
        .exec<{
          id: string;
          project_id: string;
          task_id: string;
          run_id: string | null;
          node_id: string;
          kind: string;
          title: string;
          version: number;
          mime_type: string;
          storage_backend: string;
          storage_key: string;
          sha256: string;
          size_bytes: number;
          summary: string;
          created_at: string;
        }>(`SELECT * FROM artifacts WHERE id = ? LIMIT 1`, artifactId)
        .toArray()[0];
      if (!row) return { status: 404, body: { error: "ARTIFACT_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql
          .exec<{ node_id: string }>(
            `SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`,
            row.project_id,
            principal.nodeId
          )
          .toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (scopeCheck?.projectId && scopeCheck.projectId !== row.project_id) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (scopeCheck?.runId && scopeCheck.runId !== (row.run_id ?? null)) {
        return { status: 403, body: { error: "RUN_ID_MISMATCH" } };
      }
      return { status: 200, body: row };
    });
  }

  async getArtifactForDownload(artifactId: string): Promise<{
    id: string;
    project_id: string;
    run_id: string | null;
    title: string;
    mime_type: string;
    storage_backend: string;
    storage_key: string;
    blob_b64?: string;
  } | null> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql
        .exec<{
          id: string;
          project_id: string;
          run_id: string | null;
          title: string;
          mime_type: string;
          storage_backend: string;
          storage_key: string;
        }>(
          `SELECT id, project_id, run_id, title, mime_type, storage_backend, storage_key FROM artifacts WHERE id = ? LIMIT 1`,
          artifactId
        )
        .toArray()[0];
      if (!row) return null;
      if (row.storage_backend === "do_blob") {
        const blobRow = this.sql
          .exec<{ content_blob: ArrayBuffer }>(`SELECT content_blob FROM artifact_blobs WHERE artifact_id = ? LIMIT 1`, artifactId)
          .toArray()[0];
        if (!blobRow) return null;
        return {
          ...row,
          blob_b64: uint8ArrayToBase64(new Uint8Array(blobRow.content_blob)),
        };
      }
      return row;
    });
  }

  // ==================== READS, CP0 OPERATOR LISTS, WAKE & EXPORT ====================

  private getTaskDependenciesMetaSync(taskId: string, taskStatus: string): {
    depends_on: Array<{
      upstream_task_id: string;
      upstream_status: string;
      upstream_qa_status: string;
      condition: string;
      satisfied: boolean;
      satisfied_at: string | null;
    }>;
    blocked_reason: string | null;
  } {
    const depRows = this.sql
      .exec<{
        depends_on_task_id: string;
        required_status: string;
        satisfied: number;
        satisfied_at: string | null;
        upstream_status: string;
        upstream_qa_status: string;
      }>(
        `SELECT td.depends_on_task_id, td.required_status, td.satisfied, td.satisfied_at,
                u.status AS upstream_status, u.qa_status AS upstream_qa_status
         FROM task_dependencies td
         JOIN tasks u ON u.id = td.depends_on_task_id
         WHERE td.task_id = ?`,
        taskId
      )
      .toArray();

    const depends_on = depRows.map((d) => ({
      upstream_task_id: d.depends_on_task_id,
      upstream_status: d.upstream_status,
      upstream_qa_status: d.upstream_qa_status,
      condition: d.required_status,
      satisfied: Boolean(d.satisfied),
      satisfied_at: d.satisfied_at,
    }));

    let blocked_reason: string | null = null;
    if (taskStatus === "blocked") {
      const terminalFailure = depRows.some((d) =>
        ["failed", "timeout", "dead_letter", "cancelled", "superseded"].includes(d.upstream_status)
      );
      if (terminalFailure) {
        blocked_reason = "upstream_failed_or_cancelled";
      } else if (depRows.some((d) => d.satisfied === 0 && d.required_status === "approved" && d.upstream_status === "completed")) {
        blocked_reason = "waiting_upstream_qa_approved";
      } else if (depRows.some((d) => d.satisfied === 0)) {
        blocked_reason = "waiting_upstream_completed";
      }
    }
    return { depends_on, blocked_reason };
  }

  async getTaskById(taskId: string, principal: AuthPrincipal): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const t = this.sql
        .exec<Record<string, SqlStorageValue>>(
          `SELECT id, project_id, mission_id, run_id, parent_task_id, idempotency_key, protocol_version,
                  context_hash, allow_cache, cache_expires_at, target_role, failover_eligible,
                  assigned_node_id, status, side_effect_risk, priority, objective, context_json,
                  acceptance_json, constraints_json, required_skills_json, execution_method,
                  fallback_method, fallback_config_json, output_limit_words, token_budget,
                  max_token_budget, reserved_tokens, token_used, is_pilot, qa_status,
                  quality_score, lease_duration_secs, max_runtime_secs, timeout_secs, revision_count, max_revisions, started_at,
                  attempt_count, max_attempts, fencing_token, lease_expires_at,
                  result_hash, result_json, available_at, deadline_at, created_at, updated_at
           FROM tasks WHERE id = ? LIMIT 1`,
          taskId
        )
        .toArray()[0];
      if (!t) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql
          .exec<{ node_id: string }>(
            `SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`,
            t.project_id as string,
            principal.nodeId
          )
          .toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const depMeta = this.getTaskDependenciesMetaSync(taskId, String(t.status ?? ""));
      const isRestrictedWorker =
        principal.kind === "node" &&
        principal.role !== "planner" &&
        t.assigned_node_id !== principal.nodeId;
      if (isRestrictedWorker) {
        const { idempotency_key: _ik, result_hash: _rh, result_json: _rj, ...safeFields } = t;
        return { status: 200, body: { ...safeFields, ...depMeta } };
      }
      return { status: 200, body: { ...t, ...depMeta } };
    });
  }

  async listProjects(cursor?: string | null, limit = 20): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const safeLimit = Math.min(Math.max(1, limit), 100);
      const cur = decodeCursor(cursor);
      const rows = cur
        ? this.sql
            .exec<{ id: string; name: string; status: string; token_budget: number; token_reserved: number; token_used: number; artifact_bytes_used: number; created_at: string; updated_at: string }>(
              `SELECT id, name, status, token_budget, token_reserved, token_used, artifact_bytes_used, created_at, updated_at
               FROM projects
               WHERE (created_at < ? OR (created_at = ? AND id < ?))
               ORDER BY created_at DESC, id DESC LIMIT ?`,
              cur.createdAt,
              cur.createdAt,
              cur.id,
              safeLimit + 1
            )
            .toArray()
        : this.sql
            .exec<{ id: string; name: string; status: string; token_budget: number; token_reserved: number; token_used: number; artifact_bytes_used: number; created_at: string; updated_at: string }>(
              `SELECT id, name, status, token_budget, token_reserved, token_used, artifact_bytes_used, created_at, updated_at
               FROM projects
               ORDER BY created_at DESC, id DESC LIMIT ?`,
              safeLimit + 1
            )
            .toArray();
      const hasMore = rows.length > safeLimit;
      const items = rows.slice(0, safeLimit);
      const last = items[items.length - 1];
      return {
        status: 200,
        body: {
          items,
          next_cursor: hasMore && last ? encodeCursor(last.created_at, last.id) : null,
        },
      };
    });
  }

  async listApprovals(cursor?: string | null, limit = 20, statusFilter = "pending"): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const safeLimit = Math.min(Math.max(1, limit), 100);
      const cur = decodeCursor(cursor);
      const rows = cur
        ? this.sql
            .exec<{ id: string; project_id: string; task_id: string; action: string; scope: string; status: string; requested_by: string; expires_at: string; created_at: string }>(
              `SELECT id, project_id, task_id, action, scope, status, requested_by, expires_at, created_at
               FROM approvals
               WHERE status = ? AND (expires_at > ? OR (expires_at = ? AND id > ?))
               ORDER BY expires_at ASC, id ASC LIMIT ?`,
              statusFilter,
              cur.createdAt,
              cur.createdAt,
              cur.id,
              safeLimit + 1
            )
            .toArray()
        : this.sql
            .exec<{ id: string; project_id: string; task_id: string; action: string; scope: string; status: string; requested_by: string; expires_at: string; created_at: string }>(
              `SELECT id, project_id, task_id, action, scope, status, requested_by, expires_at, created_at
               FROM approvals
               WHERE status = ?
               ORDER BY expires_at ASC, id ASC LIMIT ?`,
              statusFilter,
              safeLimit + 1
            )
            .toArray();
      const hasMore = rows.length > safeLimit;
      const items = rows.slice(0, safeLimit);
      const last = items[items.length - 1];
      return {
        status: 200,
        body: {
          items,
          next_cursor: hasMore && last ? encodeApprovalCursor(last.expires_at, last.id) : null,
        },
      };
    });
  }

  async listTasks(
    principal: AuthPrincipal,
    cursor?: string | null,
    limit = 20,
    projectId?: string | null,
    statusFilter?: string | null,
    runId?: string | null,
    missionId?: string | null,
    includeTerminal = false
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      if (principal.kind === "node" && projectId) {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`, projectId, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const safeLimit = Math.min(Math.max(1, limit), 100);
      const cur = decodeCursor(cursor);
      const conditions: string[] = [];
      const args: unknown[] = [];

      if (principal.kind === "node") {
        conditions.push("EXISTS (SELECT 1 FROM project_nodes pn WHERE pn.project_id = tasks.project_id AND pn.node_id = ?)");
        args.push(principal.nodeId);
      }
      if (projectId) {
        conditions.push("project_id = ?");
        args.push(projectId);
      }
      if (runId) {
        conditions.push("run_id = ?");
        args.push(runId);
      }
      if (missionId) {
        conditions.push("mission_id = ?");
        args.push(missionId);
      }
      if (statusFilter === "active") {
        conditions.push("status IN ('blocked', 'queued', 'accepted', 'running', 'waiting_approval')");
      } else if (statusFilter) {
        conditions.push("status = ?");
        args.push(statusFilter);
      } else if (!includeTerminal) {
        conditions.push("status NOT IN ('cancelled', 'superseded')");
      }
      if (cur) {
        conditions.push("(created_at < ? OR (created_at = ? AND id < ?))");
        args.push(cur.createdAt, cur.createdAt, cur.id);
      }
      const where = conditions.length > 0 ? `WHERE ${conditions.join(" AND ")}` : "";
      args.push(safeLimit + 1);

      const rows = this.sql
        .exec<{
          id: string; project_id: string; mission_id: string | null; run_id: string | null;
          target_role: string; assigned_node_id: string | null; status: string; qa_status: string;
          quality_score: number | null; priority: number; objective: string; fencing_token: number;
          created_at: string; updated_at: string;
        }>(
          `SELECT id, project_id, mission_id, run_id, target_role, assigned_node_id, status, qa_status, quality_score, priority, objective, fencing_token, created_at, updated_at
           FROM tasks ${where} ORDER BY created_at DESC, id DESC LIMIT ?`,
          ...args
        )
        .toArray();

      const hasMore = rows.length > safeLimit;
      const items = rows.slice(0, safeLimit).map((row) => ({
        ...row,
        ...this.getTaskDependenciesMetaSync(row.id, row.status),
      }));
      const last = items[items.length - 1];
      return {
        status: 200,
        body: {
          items,
          next_cursor: hasMore && last ? encodeCursor(last.created_at, last.id) : null,
        },
      };
    });
  }

  async batchTaskStatus(principal: AuthPrincipal, input: { task_ids: string[]; run_id?: string; include_artifacts?: boolean }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const uniqueIds = Array.from(new Set(input.task_ids)).slice(0, 50);
      if (uniqueIds.length === 0) return { status: 200, body: { items: [], summary: { total: 0, by_status: {} } } };
      const placeholders = uniqueIds.map(() => "?").join(", ");
      const args: unknown[] = [...uniqueIds];
      let runClause = "";
      if (input.run_id) {
        runClause = " AND run_id = ?";
        args.push(input.run_id);
      }
      let scopeClause = "";
      if (principal.kind === "node") {
        scopeClause = " AND EXISTS (SELECT 1 FROM project_nodes pn WHERE pn.project_id = tasks.project_id AND pn.node_id = ?)";
        args.push(principal.nodeId);
      }
      const rows = this.sql
        .exec<{
          id: string; project_id: string; mission_id: string | null; run_id: string | null;
          target_role: string; assigned_node_id: string | null; status: string; qa_status: string;
          quality_score: number | null; fencing_token: number; token_used: number; updated_at: string;
        }>(
          `SELECT id, project_id, mission_id, run_id, target_role, assigned_node_id, status, qa_status, quality_score, fencing_token, token_used, updated_at
           FROM tasks WHERE id IN (${placeholders})${runClause}${scopeClause}`,
          ...args
        )
        .toArray();

      const byStatus: Record<string, number> = {};
      const items = rows.map((row) => {
        byStatus[row.status] = (byStatus[row.status] ?? 0) + 1;
        const artifacts = input.include_artifacts
          ? this.sql
              .exec<{ id: string; kind: string; title: string; mime_type: string; sha256: string; size_bytes: number; upload_status: string }>(
                `SELECT id, kind, title, mime_type, sha256, size_bytes, upload_status FROM artifacts WHERE task_id = ? ORDER BY created_at DESC`,
                row.id
              )
              .toArray()
          : undefined;
        const depMeta = this.getTaskDependenciesMetaSync(row.id, row.status);
        return input.include_artifacts ? { ...row, ...depMeta, artifacts } : { ...row, ...depMeta };
      });

      return { status: 200, body: { items, summary: { total: items.length, by_status: byStatus } } };
    });
  }

  async listArtifacts(cursor?: string | null, limit = 20, projectId?: string | null, taskId?: string | null): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const safeLimit = Math.min(Math.max(1, limit), 100);
      const cur = decodeCursor(cursor);
      const conditions: string[] = [];
      const args: unknown[] = [];

      if (projectId) {
        conditions.push("project_id = ?");
        args.push(projectId);
      }
      if (taskId) {
        conditions.push("task_id = ?");
        args.push(taskId);
      }
      if (cur) {
        conditions.push("(created_at < ? OR (created_at = ? AND id < ?))");
        args.push(cur.createdAt, cur.createdAt, cur.id);
      }
      const where = conditions.length > 0 ? `WHERE ${conditions.join(" AND ")}` : "";
      args.push(safeLimit + 1);

      const rows = this.sql
        .exec<{ id: string; project_id: string; task_id: string; node_id: string; kind: string; title: string; version: number; mime_type: string; storage_backend: string; sha256: string; size_bytes: number; summary: string; created_at: string }>(
          `SELECT id, project_id, task_id, node_id, kind, title, version, mime_type, storage_backend, sha256, size_bytes, summary, created_at
           FROM artifacts ${where} ORDER BY created_at DESC, id DESC LIMIT ?`,
          ...args
        )
        .toArray();

      const hasMore = rows.length > safeLimit;
      const items = rows.slice(0, safeLimit);
      const last = items[items.length - 1];
      return {
        status: 200,
        body: {
          items,
          next_cursor: hasMore && last ? encodeCursor(last.created_at, last.id) : null,
        },
      };
    });
  }

  async flushMetrics(): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const flushed = this.flushRoutineMetricsSync(nowIso);
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      this.recomputeNextAlarmSync();
      return { status: 200, body: { flushed_events: flushed, flushed_at: nowIso } };
    });
  }

  async getWakeEpoch(role: string): Promise<{ epoch: number; updated_at: string }> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql
        .exec<{ epoch: number; updated_at: string }>(`SELECT epoch, updated_at FROM wake_epochs WHERE role = ? LIMIT 1`, role)
        .toArray()[0];
      return row ?? { epoch: 1, updated_at: nowRfc3339() };
    });
  }

  async getWake(
    principal: AuthPrincipal,
    id: string,
    query: { wake_mode?: "hook" | "cron" | "manual"; origin_surface?: string; scope?: "node" | "role" } = {},
    ifNoneMatch?: string | null
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      let nodeModeId: string | null = null;

      if (id === OPERATOR_MAILBOX) {
        if (principal.kind !== "operator") {
          return { status: 403, body: { error: "OPERATOR_AUTH_REQUIRED" } };
        }
        nodeModeId = id;
      } else if (query.scope !== "role") {
        const nodeRow = this.sql
          .exec<{ id: string }>(`SELECT id FROM nodes WHERE id = ? LIMIT 1`, id)
          .toArray()[0];
        if (nodeRow) {
          if (principal.kind === "node" && principal.nodeId !== id) {
            return { status: 403, body: { error: "NODE_ID_MISMATCH" } };
          }
          nodeModeId = id;
        }
      }

      if (nodeModeId !== null) {
        const wakeRow = this.sql
          .exec<{ epoch: number; last_kind: string | null; updated_at: string }>(
            `SELECT epoch, last_kind, updated_at FROM node_wake_epochs WHERE node_id = ? LIMIT 1`,
            nodeModeId
          )
          .toArray()[0];
        const epoch = wakeRow?.epoch ?? 0;
        const updatedAt = wakeRow?.updated_at ?? nowIso;
        const lastKind = wakeRow?.last_kind ?? null;
        const pendingRow = this.sql
          .exec<{ count: number }>(
            `SELECT COUNT(*) AS count FROM node_messages WHERE to_node = ? AND state = 'pending'`,
            nodeModeId
          )
          .toArray()[0];
        const pendingCount = pendingRow?.count ?? 0;
        const etag = `"wake-node-${nodeModeId}-${epoch}"`;
        const notModified = matchesIfNoneMatch(ifNoneMatch, etag);

        if (principal.kind === "node" && principal.nodeId === nodeModeId) {
          const nodeStored = this.sql
            .exec<{ wake_mode: string | null; wake_origin_surface: string | null }>(
              `SELECT wake_mode, wake_origin_surface FROM nodes WHERE id = ? LIMIT 1`,
              nodeModeId
            )
            .toArray()[0];
          const wakeMode = query.wake_mode ?? "manual";
          const originSurface = query.origin_surface ?? "unspecified";
          const modeChanged =
            wakeMode !== (nodeStored?.wake_mode ?? "manual") ||
            originSurface !== (nodeStored?.wake_origin_surface ?? "unspecified");
          this.sql.exec(
            `UPDATE nodes SET wake_mode = ?, wake_origin_surface = ?, last_wake_attempt_at = ? WHERE id = ?`,
            wakeMode,
            originSurface,
            nowIso,
            nodeModeId
          );
          if (!notModified || modeChanged) {
            this.sql.exec(
              `INSERT INTO wake_attempts (id, node_id, wake_mode, origin_surface, outcome, epoch, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?)`,
              uid("wka"),
              nodeModeId,
              wakeMode,
              originSurface,
              notModified ? "not_modified" : "changed",
              epoch,
              nowIso
            );
          }
        }

        if (notModified) {
          return { status: 304, body: null, headers: { ETag: etag } };
        }
        return {
          status: 200,
          body: {
            node_id: nodeModeId,
            epoch,
            updated_at: updatedAt,
            last_kind: lastKind,
            pending_count: pendingCount,
            resolved_as: "node",
          },
          headers: { ETag: etag },
        };
      }

      const roleRow = this.sql
        .exec<{ epoch: number; updated_at: string }>(`SELECT epoch, updated_at FROM wake_epochs WHERE role = ? LIMIT 1`, id)
        .toArray()[0];
      const wake = roleRow ?? { epoch: 1, updated_at: nowIso };
      const etag = `"wake-${id}-${wake.epoch}"`;
      if (matchesIfNoneMatch(ifNoneMatch, etag)) {
        return { status: 304, body: null, headers: { ETag: etag } };
      }
      return {
        status: 200,
        body: { role: id, epoch: wake.epoch, updated_at: wake.updated_at },
        headers: { ETag: etag },
      };
    });
  }

  async listNodes(principal: AuthPrincipal): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "planner") {
      return { status: 403, body: { error: "PLANNER_OR_OPERATOR_REQUIRED" } };
    }
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const nowMs = Date.now();
      const cluster = this.getClusterStateSync();
      const rawNodes = this.sql
        .exec<{
          id: string;
          role: string;
          label: string | null;
          status: string;
          quota_state: string;
          elastic_only: number;
          scale_state: string;
          last_heartbeat_at: string | null;
          last_claim_at: string | null;
          last_seen_at: string | null;
          cooldown_until: string | null;
          helper_version: string | null;
          helper_sha256: string | null;
        }>(
          `SELECT id, role, label, status, quota_state, elastic_only,
                  scale_state, last_heartbeat_at, last_claim_at, last_seen_at, cooldown_until,
                  helper_version, helper_sha256
           FROM nodes ORDER BY id ASC`
        )
        .toArray();

      const activeTasks = this.sql
        .exec<{ id: string; assigned_node_id: string }>(
          `SELECT id, assigned_node_id FROM tasks
           WHERE assigned_node_id IS NOT NULL AND status IN ('accepted', 'running')
           ORDER BY updated_at DESC`
        )
        .toArray();
      const activeByNode = new Map<string, string>();
      for (const t of activeTasks) {
        if (!activeByNode.has(t.assigned_node_id)) activeByNode.set(t.assigned_node_id, t.id);
      }

      const items = rawNodes.map((n) => {
        const effectiveHb = n.last_heartbeat_at ?? n.last_seen_at;
        const liveness = computeNodeLiveness(effectiveHb, nowMs, cluster.heartbeat_ttl_secs, cluster.stale_ttl_secs);
        const claimMs = n.last_claim_at ? parseRfc3339Ms(n.last_claim_at) : NaN;
        const claimReady =
          liveness === "online" &&
          Number.isFinite(claimMs) &&
          (nowMs - claimMs) / 1000 <= cluster.stale_ttl_secs;
        return {
          node_id: n.id,
          role: n.role,
          label: n.label,
          status: normalizeAdminStatus(n.status, n.cooldown_until, nowIso),
          liveness,
          mode: n.scale_state,
          scale_state: n.scale_state,
          quota_state: n.quota_state,
          elastic_only: Boolean(n.elastic_only),
          last_heartbeat_at: effectiveHb,
          last_claim_at: n.last_claim_at,
          claim_ready: claimReady,
          helper_version: n.helper_version,
          helper_sha256: n.helper_sha256,
          active_task_id: activeByNode.get(n.id) ?? null,
        };
      });

      return {
        status: 200,
        body: {
          cluster_workload_mode: cluster.workload_mode,
          items,
          generated_at: nowIso,
        },
      };
    });
  }

  async getDashboardSummary(): Promise<{ etag: string; payload: Record<string, any> }> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      this.flushRoutineMetricsSync(nowIso);
      const since24h = addSecondsRfc3339(nowIso, -86400);

      const pendingCount = this.sql
        .exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM approvals WHERE status = 'pending'`)
        .one().cnt;
      const pendingApprovals = this.sql
        .exec<Record<string, SqlStorageValue>>(
          `SELECT id, project_id, task_id, action, scope, status, requested_by, expires_at, created_at
           FROM approvals WHERE status = 'pending' ORDER BY expires_at ASC LIMIT 10`
        )
        .toArray();

      const rawEvents = this.sql
        .exec<{ id: string; task_id: string; node_id: string | null; operator_id: string | null; event_type: string; detail_json: string; created_at: string }>(
          `SELECT id, task_id, node_id, operator_id, event_type, detail_json, created_at
           FROM task_events ORDER BY created_at DESC LIMIT 80`
        )
        .toArray();
      const actionableEvents = rawEvents.filter((e) => isActionableTaskEvent(e.event_type)).slice(0, 50);

      const routineMetrics = this.sql
        .exec<Record<string, SqlStorageValue>>(
          `SELECT node_id, bucket_hour, claim_empty, claim_busy, claim_hit, heartbeat, updated_at
           FROM node_routine_metrics WHERE bucket_hour >= ? ORDER BY bucket_hour DESC`,
          since24h
        )
        .toArray();

      const nowMs = Date.now();
      const cluster = this.getClusterStateSync();
      const rawNodes = this.sql
        .exec<{
          id: string; role: string; label: string | null; status: string; protocol_version: number;
          skill_version: string; quota_state: string; skills_json: string; capabilities_json: string;
          elastic_only: number; scale_state: string; last_heartbeat_at: string | null; last_claim_at: string | null;
          last_seen_at: string | null; cooldown_until: string | null; helper_version: string | null; helper_sha256: string | null;
        }>(
          `SELECT id, role, label, status, protocol_version, skill_version, quota_state,
                  skills_json, capabilities_json, elastic_only, scale_state,
                  last_heartbeat_at, last_claim_at, last_seen_at, cooldown_until,
                  helper_version, helper_sha256
           FROM nodes ORDER BY id ASC`
        )
        .toArray();
      const nodes = rawNodes.map((n) => {
        const effectiveHb = n.last_heartbeat_at ?? n.last_seen_at;
        const liveness = computeNodeLiveness(effectiveHb, nowMs, cluster.heartbeat_ttl_secs, cluster.stale_ttl_secs);
        const claimMs = n.last_claim_at ? parseRfc3339Ms(n.last_claim_at) : NaN;
        const claimReady =
          liveness === "online" &&
          Number.isFinite(claimMs) &&
          (nowMs - claimMs) / 1000 <= cluster.stale_ttl_secs;
        return {
          id: n.id, role: n.role, label: n.label,
          status: normalizeAdminStatus(n.status, n.cooldown_until, nowIso),
          liveness,
          protocol_version: n.protocol_version, skill_version: n.skill_version, quota_state: n.quota_state,
          skills: safeJsonParse<string[]>(n.skills_json, []),
          capabilities: safeJsonParse<Record<string, any>>(n.capabilities_json, {}),
          elastic_only: Boolean(n.elastic_only), scale_state: n.scale_state,
          last_heartbeat_at: effectiveHb, last_claim_at: n.last_claim_at, claim_ready: claimReady,
          helper_version: n.helper_version, helper_sha256: n.helper_sha256,
          last_seen_at: n.last_seen_at, cooldown_until: n.cooldown_until,
        };
      });

      const oldestQueuedRow = this.sql
        .exec<{ oldest_at: string | null }>(`SELECT MIN(created_at) AS oldest_at FROM tasks WHERE status = 'queued'`)
        .toArray()[0];
      const oldestQueuedAgeSecs = oldestQueuedRow?.oldest_at
        ? Math.max(0, Math.floor((nowMs - parseRfc3339Ms(oldestQueuedRow.oldest_at)) / 1000))
        : 0;
      const stallCutoffIso = addSecondsRfc3339(nowIso, -cluster.stale_ttl_secs);
      const stalledQueuedCount = this.sql
        .exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM tasks WHERE status = 'queued' AND created_at <= ?`, stallCutoffIso)
        .one().cnt;

      const pendingProposalsCount = this.sql.exec<{ cnt: number }>(
        `SELECT COUNT(*) AS cnt FROM optimization_proposals WHERE qa_verification_status = 'VERIFIED_NO_REGRESSION' AND operator_status = 'pending'`
      ).one().cnt;
      const missionsCount = this.sql.exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM missions`).one().cnt;
      const epochRow = this.sql.exec<{ epoch: number }>(`SELECT epoch FROM wake_epochs WHERE role = '__dashboard__' LIMIT 1`).toArray()[0];
      const etag = `"dash-e${epochRow?.epoch ?? 1}-p${pendingCount}-pr${pendingProposalsCount}-ev${actionableEvents.length}"`;

      return {
        etag,
        payload: {
          cluster_state: {
            workload_mode: cluster.workload_mode,
            heartbeat_ttl_secs: cluster.heartbeat_ttl_secs,
            stale_ttl_secs: cluster.stale_ttl_secs,
            elastic_node_id: cluster.elastic_node_id,
            elastic_scale_down: Boolean(cluster.elastic_scale_down),
            heavy_queue_threshold: cluster.heavy_queue_threshold,
            updated_at: cluster.updated_at,
          },
          oldest_queued_age_secs: oldestQueuedAgeSecs,
          stalled_queued_count: stalledQueuedCount,
          missions_count: missionsCount,
          pending_proposals_count: pendingProposalsCount,
          pending_approvals_count: pendingCount,
          pending_approvals: pendingApprovals,
          actionable_events: actionableEvents,
          routine_metrics: routineMetrics,
          nodes,
          generated_at: nowIso,
        },
      };
    });
  }

  async exportSnapshot(): Promise<Record<string, any>> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      this.flushRoutineMetricsSync(nowIso);
      const tables = [
        "projects",
        "nodes",
        "operators",
        "project_nodes",
        "tasks",
        "task_events",
        "node_routine_metrics",
        "artifacts",
        "approvals",
        "wake_epochs",
        "memory_entries",
        "memory_relations",
        "memory_feedback",
        "vector_sync_outbox",
        "memory_audit_log",
      ];
      const data: Record<string, unknown[]> = {};
      for (const tbl of tables) {
        data[tbl] = this.sql.exec<Record<string, SqlStorageValue>>(`SELECT * FROM ${tbl}`).toArray();
      }
      return {
        version: SERVER_VERSION,
        exported_at: nowIso,
        tables: data,
      };
    });
  }

  // ==================== WAVE 2A: CLUSTER, UPLOAD, MISSIONS & PROPOSALS ====================

  async getClusterWorkload(): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const cluster = this.getClusterStateSync();
      const queuedCount = this.sql.exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM tasks WHERE status IN ('queued', 'blocked')`).one().cnt;
      const activeCount = this.sql.exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM tasks WHERE status IN ('accepted', 'running')`).one().cnt;
      return { status: 200, body: { ...cluster, elastic_scale_down: Boolean(cluster.elastic_scale_down), queued_tasks_count: queuedCount, active_tasks_count: activeCount } };
    });
  }

  async updateClusterWorkload(
    operatorId: string,
    input: { workload_mode: "HEAVY_DISCOVERY" | "LIGHT_ROUTINE"; heartbeat_ttl_secs?: number; stale_ttl_secs?: number; elastic_scale_down?: boolean; heavy_queue_threshold?: number; reason?: string }
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const cur = this.getClusterStateSync();
      const nowIso = nowRfc3339();
      const nextHbTtl = input.heartbeat_ttl_secs ?? cur.heartbeat_ttl_secs;
      const nextStaleTtl = input.stale_ttl_secs ?? cur.stale_ttl_secs;
      const nextElasticDown = input.elastic_scale_down !== undefined ? (input.elastic_scale_down ? 1 : 0) : cur.elastic_scale_down;
      const nextThreshold = input.heavy_queue_threshold ?? cur.heavy_queue_threshold;
      const nextReason = input.reason ?? "";

      this.sql.exec(
        `UPDATE cluster_state SET workload_mode = ?, heartbeat_ttl_secs = ?, stale_ttl_secs = ?, elastic_scale_down = ?, heavy_queue_threshold = ?, reason = ?, updated_by = ?, updated_at = ? WHERE id = 'global'`,
        input.workload_mode, nextHbTtl, nextStaleTtl, nextElasticDown, nextThreshold, nextReason, operatorId, nowIso
      );

      const nextScaleState = input.workload_mode === "LIGHT_ROUTINE" && nextElasticDown === 1 ? "scaled_down" : "active";
      this.sql.exec(`UPDATE nodes SET scale_state = ?, updated_at = ? WHERE id = ? OR elastic_only = 1`, nextScaleState, nowIso, cur.elastic_node_id);
      this.sql.exec(
        `INSERT INTO admin_audit_log (id, actor_id, action, target_id, detail_json, created_at) VALUES (?, ?, 'cluster_workload_updated', 'global', ?, ?)`,
        uid("aud"), operatorId, JSON.stringify({ workload_mode: input.workload_mode, elastic_scale_down: Boolean(nextElasticDown), reason: nextReason }), nowIso
      );
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);

      return {
        status: 200,
        body: {
          workload_mode: input.workload_mode, heartbeat_ttl_secs: nextHbTtl, stale_ttl_secs: nextStaleTtl,
          elastic_node_id: cur.elastic_node_id, elastic_scale_down: Boolean(nextElasticDown),
          heavy_queue_threshold: nextThreshold, elastic_node_scale_state: nextScaleState, reason: nextReason, updated_at: nowIso,
        },
      };
    });
  }

  async initArtifactUploadUrl(
    principal: AuthPrincipal,
    input: { project_id: string; task_id?: string | null; mission_id?: string | null; run_id?: string | null; target_type: "artifact" | "input"; kind: string; title: string; version: number; mime_type: string; size_bytes?: number; summary: string; expires_at?: string },
    leaseTokenHash: string | null = null
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const proj = this.sql.exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, input.project_id).toArray()[0];
      if (!proj) return { status: 404, body: { error: "PROJECT_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`, input.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      const sizeBytes = input.size_bytes ?? 0;

      if (input.target_type === "input") {
        if (!input.mission_id) return { status: 400, body: { error: "MISSION_ID_REQUIRED_FOR_INPUT" } };
        const mission = this.sql.exec<{ id: string }>(`SELECT id FROM missions WHERE id = ? AND project_id = ? LIMIT 1`, input.mission_id, input.project_id).toArray()[0];
        if (!mission) return { status: 404, body: { error: "MISSION_NOT_FOUND" } };
        if (input.task_id) {
          const refTask = this.sql
            .exec<{ project_id: string }>(`SELECT project_id FROM tasks WHERE id = ? LIMIT 1`, input.task_id)
            .toArray()[0];
          if (!refTask) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
          if (!this.assertSameProjectSync(input.project_id, refTask.project_id)) {
            return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
          }
        }
        const inputId = uid("inp");
        const storageKey = `projects/${input.project_id}/inputs/${inputId}`;
        const kind = new Set(["pdf", "image", "video", "document"]).has(input.kind) ? input.kind : "document";
        this.sql.exec(
          `INSERT INTO input_artifacts (id, project_id, mission_id, task_id, source_type, kind, title, mime_type, storage_backend, storage_key, sha256, size_bytes, upload_status, extraction_status, uploaded_by, created_at, updated_at)
           VALUES (?, ?, ?, ?, 'DIRECT_UPLOAD', ?, ?, ?, 'r2', ?, '', ?, 'pending_upload', 'pending', ?, ?, ?)`,
          inputId, input.project_id, input.mission_id, input.task_id ?? null, kind, input.title, input.mime_type, storageKey, sizeBytes, actorId, nowIso, nowIso
        );
        return { status: 201, body: { target_type: "input", input_id: inputId, project_id: input.project_id, storage_key: storageKey, upload_status: "pending_upload" } };
      }

      if (!input.task_id) return { status: 400, body: { error: "TASK_ID_REQUIRED_FOR_ARTIFACT" } };
      const task = this.sql.exec<{ id: string; run_id: string | null; status: string; assigned_node_id: string | null; lease_token_hash: string | null }>(
        `SELECT id, run_id, status, assigned_node_id, lease_token_hash FROM tasks WHERE id = ? AND project_id = ? LIMIT 1`,
        input.task_id, input.project_id
      ).toArray()[0];
      if (!task) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (task.run_id && input.run_id && input.run_id !== task.run_id) {
        return { status: 400, body: { error: "RUN_ID_MISMATCH" } };
      }
      if (principal.kind === "node") {
        if ((task.status !== "accepted" && task.status !== "running") || task.assigned_node_id !== principal.nodeId) {
          return { status: 409, body: { error: "ARTIFACT_UPLOAD_REQUIRES_ACTIVE_LEASE" } };
        }
        if (leaseTokenHash && task.lease_token_hash && leaseTokenHash !== task.lease_token_hash) {
          return { status: 409, body: { error: "STALE_FENCING_OR_LEASE" } };
        }
      }

      const effectiveRunId = task.run_id ?? input.run_id ?? null;
      const artifactId = uid("art");
      const storageKey = effectiveRunId ? `projects/${input.project_id}/runs/${effectiveRunId}/artifacts/${artifactId}` : `projects/${input.project_id}/artifacts/${artifactId}`;
      const backend: "r2" | "do_blob" = this.env.ARTIFACT_STORAGE_MODE === "r2" && this.env.ARTIFACTS_R2 ? "r2" : "do_blob";
      try {
        this.sql.exec(
          `INSERT INTO artifacts (id, project_id, task_id, run_id, node_id, kind, title, version, mime_type, storage_backend, storage_key, sha256, size_bytes, summary, upload_status, expires_at, created_at)
           VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, '', ?, ?, 'pending_upload', ?, ?)`,
          artifactId, input.project_id, input.task_id, effectiveRunId, actorId, input.kind, input.title, input.version, input.mime_type, backend, storageKey, sizeBytes, input.summary ?? "", input.expires_at ?? null, nowIso
        );
      } catch (err) {
        return { status: 409, body: { error: "ARTIFACT_INSERT_CONFLICT", message: String(err) } };
      }
      return { status: 201, body: { target_type: "artifact", artifact_id: artifactId, project_id: input.project_id, storage_backend: backend, storage_key: storageKey, upload_status: "pending_upload" } };
    });
  }

  async getArtifactUploadTarget(targetType: "artifact" | "input", id: string): Promise<{ id: string; project_id: string; mime_type: string; storage_backend: string; storage_key: string; upload_status: string; size_bytes: number; sha256: string | null } | null> {
    return this.ctx.storage.transactionSync(() => {
      if (targetType === "input") {
        const row = this.sql.exec<{ id: string; project_id: string; mime_type: string; storage_backend: string; storage_key: string | null; upload_status: string; size_bytes: number; sha256: string | null }>(
          `SELECT id, project_id, mime_type, storage_backend, storage_key, upload_status, size_bytes, sha256 FROM input_artifacts WHERE id = ? LIMIT 1`, id
        ).toArray()[0];
        return row && row.storage_key ? { ...row, storage_key: row.storage_key } : null;
      }
      return this.sql.exec<{ id: string; project_id: string; mime_type: string; storage_backend: string; storage_key: string; upload_status: string; size_bytes: number; sha256: string | null }>(
        `SELECT id, project_id, mime_type, storage_backend, storage_key, upload_status, size_bytes, sha256 FROM artifacts WHERE id = ? LIMIT 1`, id
      ).toArray()[0] ?? null;
    });
  }

  async saveUploadedBlobSync(targetType: "artifact" | "input", id: string, bytes: Uint8Array, sha256: string, storeBlob: boolean = true): Promise<void> {
    this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      if (targetType === "artifact") {
        if (storeBlob) {
          this.sql.exec(`INSERT OR REPLACE INTO artifact_blobs (artifact_id, content_blob, created_at) VALUES (?, ?, ?)`, id, bytes, nowIso);
        }
        this.sql.exec(`UPDATE artifacts SET sha256 = ?, size_bytes = ? WHERE id = ?`, sha256, bytes.byteLength, id);
      } else {
        this.sql.exec(`UPDATE input_artifacts SET sha256 = ?, size_bytes = ?, updated_at = ? WHERE id = ?`, sha256, bytes.byteLength, nowIso, id);
      }
    });
  }

  async confirmArtifactUpload(principal: AuthPrincipal, input: { artifact_id?: string; input_id?: string; sha256: string; size_bytes?: number }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const normalizedSha = input.sha256.toLowerCase();

      if (input.input_id) {
        const row = this.sql.exec<{ id: string; project_id: string; sha256: string | null; size_bytes: number; upload_status: string }>(
          `SELECT id, project_id, sha256, size_bytes, upload_status FROM input_artifacts WHERE id = ? LIMIT 1`, input.input_id
        ).toArray()[0];
        if (!row) return { status: 404, body: { error: "INPUT_ARTIFACT_NOT_FOUND" } };
        if (principal.kind === "node") {
          const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, row.project_id, principal.nodeId).toArray()[0];
          if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
        }
        if (row.sha256 && row.sha256.toLowerCase() !== normalizedSha) {
          return { status: 422, body: { error: "ARTIFACT_SHA256_MISMATCH", expected: row.sha256.toLowerCase(), actual: normalizedSha } };
        }
        if (input.size_bytes !== undefined && row.size_bytes > 0 && input.size_bytes !== row.size_bytes) {
          return { status: 422, body: { error: "ARTIFACT_SIZE_MISMATCH", expected: row.size_bytes, actual: input.size_bytes } };
        }
        const finalSize = input.size_bytes ?? row.size_bytes;
        this.sql.exec(`UPDATE input_artifacts SET upload_status = 'ready', sha256 = ?, size_bytes = ?, updated_at = ? WHERE id = ?`, normalizedSha, finalSize, nowIso, row.id);
        if (row.upload_status === "pending_upload" && finalSize > 0) {
          this.sql.exec(`UPDATE projects SET artifact_bytes_used = artifact_bytes_used + ?, updated_at = ? WHERE id = ?`, finalSize, nowIso, row.project_id);
        }
        bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
        return { status: 200, body: { input_id: row.id, upload_status: "ready", sha256: normalizedSha, size_bytes: finalSize } };
      }

      const row = this.sql.exec<{ id: string; project_id: string; sha256: string; size_bytes: number; upload_status: string }>(
        `SELECT id, project_id, sha256, size_bytes, upload_status FROM artifacts WHERE id = ? LIMIT 1`, input.artifact_id!
      ).toArray()[0];
      if (!row) return { status: 404, body: { error: "ARTIFACT_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, row.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (row.sha256 && row.sha256.toLowerCase() !== normalizedSha) {
        return { status: 422, body: { error: "ARTIFACT_SHA256_MISMATCH", expected: row.sha256.toLowerCase(), actual: normalizedSha } };
      }
      if (input.size_bytes !== undefined && row.size_bytes > 0 && input.size_bytes !== row.size_bytes) {
        return { status: 422, body: { error: "ARTIFACT_SIZE_MISMATCH", expected: row.size_bytes, actual: input.size_bytes } };
      }
      const finalSize = input.size_bytes ?? row.size_bytes;
      this.sql.exec(`UPDATE artifacts SET upload_status = 'ready', sha256 = ?, size_bytes = ? WHERE id = ?`, normalizedSha, finalSize, row.id);
      if (row.upload_status === "pending_upload" && finalSize > 0) {
        this.sql.exec(`UPDATE projects SET artifact_bytes_used = artifact_bytes_used + ?, updated_at = ? WHERE id = ?`, finalSize, nowIso, row.project_id);
      }
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return { status: 200, body: { artifact_id: row.id, upload_status: "ready", sha256: normalizedSha, size_bytes: finalSize } };
    });
  }

  async deleteArtifact(artifactId: string, operatorId: string): Promise<{ status: number; body: any; r2Key?: string }> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql.exec<{ id: string; project_id: string; storage_backend: string; storage_key: string; size_bytes: number }>(
        `SELECT id, project_id, storage_backend, storage_key, size_bytes FROM artifacts WHERE id = ? LIMIT 1`, artifactId
      ).toArray()[0];
      if (!row) return { status: 404, body: { error: "ARTIFACT_NOT_FOUND" } };

      const nowIso = nowRfc3339();
      this.sql.exec(`DELETE FROM artifact_blobs WHERE artifact_id = ?`, artifactId);
      this.sql.exec(`DELETE FROM artifacts WHERE id = ?`, artifactId);
      if (row.size_bytes > 0) {
        this.sql.exec(`UPDATE projects SET artifact_bytes_used = MAX(0, artifact_bytes_used - ?), updated_at = ? WHERE id = ?`, row.size_bytes, nowIso, row.project_id);
      }
      this.sql.exec(
        `INSERT INTO admin_audit_log (id, actor_id, action, target_id, detail_json, created_at) VALUES (?, ?, 'artifact_deleted', ?, ?, ?)`,
        uid("aud"), operatorId, artifactId, JSON.stringify({ project_id: row.project_id, storage_backend: row.storage_backend, size_bytes: row.size_bytes }), nowIso
      );
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return { status: 200, r2Key: row.storage_backend === "r2" ? row.storage_key : undefined, body: { deleted: true, artifact_id: artifactId, freed_bytes: row.size_bytes } };
    });
  }

  async createMission(principal: AuthPrincipal, input: { project_id: string; title: string; objective: string; mission_type: string; token_budget_total: number }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const proj = this.sql.exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, input.project_id).toArray()[0];
      if (!proj) return { status: 404, body: { error: "PROJECT_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, input.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const nowIso = nowRfc3339();
      const missionId = uid("msn");
      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      this.sql.exec(
        `INSERT INTO missions (id, project_id, title, objective, mission_type, status, token_budget_total, created_by, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, 'draft', ?, ?, ?, ?)`,
        missionId, input.project_id, input.title, input.objective, input.mission_type, input.token_budget_total, actorId, nowIso, nowIso
      );
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return { status: 201, body: { mission_id: missionId, project_id: input.project_id, title: input.title, objective: input.objective, mission_type: input.mission_type, status: "draft", token_budget_total: input.token_budget_total, created_at: nowIso } };
    });
  }

  async listMissions(principal: AuthPrincipal, projectId?: string | null, limit = 20): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const capped = Math.min(Math.max(1, limit), 100);
      if (principal.kind === "node" && projectId && !this.assertProjectMemberSync(principal, projectId)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      let rows: Record<string, SqlStorageValue>[];
      if (projectId) {
        rows = this.sql.exec<Record<string, SqlStorageValue>>(
          `SELECT * FROM missions WHERE project_id = ? ORDER BY created_at DESC LIMIT ?`, projectId, capped
        ).toArray();
      } else if (principal.kind === "node") {
        rows = this.sql.exec<Record<string, SqlStorageValue>>(
          `SELECT * FROM missions
           WHERE EXISTS (SELECT 1 FROM project_nodes pn WHERE pn.project_id = missions.project_id AND pn.node_id = ?)
           ORDER BY created_at DESC LIMIT ?`, principal.nodeId, capped
        ).toArray();
      } else {
        rows = this.sql.exec<Record<string, SqlStorageValue>>(
          `SELECT * FROM missions ORDER BY created_at DESC LIMIT ?`, capped
        ).toArray();
      }
      return { status: 200, body: { items: rows } };
    });
  }

  async getMission(missionId: string, principal: AuthPrincipal): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const mission = this.sql.exec<Record<string, any>>(`SELECT * FROM missions WHERE id = ? LIMIT 1`, missionId).toArray()[0];
      if (!mission) return { status: 404, body: { error: "MISSION_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, mission.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const tasks = this.sql.exec<Record<string, any>>(
        // Proyeksi eksplisit seluruh kolom non-rahasia tasks; satu-satunya
        // kolom yang dibuang adalah lease_token_hash (hash kredensial lease).
        `SELECT id, project_id, mission_id, run_id, parent_task_id, idempotency_key, protocol_version,
                context_hash, allow_cache, cache_expires_at, target_role, failover_eligible,
                assigned_node_id, status, side_effect_risk, priority, objective, context_json,
                acceptance_json, constraints_json, required_skills_json, execution_method,
                fallback_method, fallback_config_json, output_limit_words, token_budget,
                max_token_budget, reserved_tokens, token_used, is_pilot, qa_status,
                quality_score, lease_duration_secs, max_runtime_secs, timeout_secs, revision_count,
                max_revisions, started_at, attempt_count, max_attempts, fencing_token, lease_expires_at,
                result_hash, result_json, available_at, deadline_at, created_at, updated_at
         FROM tasks WHERE mission_id = ? ORDER BY created_at ASC`, missionId
      ).toArray()
        .map((t) => ({ ...t, required_skills: safeJsonParse<string[]>(t.required_skills_json, []) }));
      const inputs = this.sql.exec<Record<string, any>>(`SELECT * FROM input_artifacts WHERE mission_id = ? ORDER BY created_at ASC`, missionId).toArray()
        .map((ia) => ({ ...ia, extraction_metadata: safeJsonParse<Record<string, any>>(ia.extraction_metadata_json, {}) }));
      const qaReviews = this.sql.exec<Record<string, any>>(`SELECT * FROM task_qa_reviews WHERE mission_id = ? ORDER BY created_at ASC`, missionId).toArray();
      return { status: 200, body: { mission, tasks, input_artifacts: inputs, qa_reviews: qaReviews } };
    });
  }

  async addMissionInputMetadataSync(params: {
    inputId: string; missionId: string; projectId: string; taskId?: string | null;
    sourceType: "DIRECT_UPLOAD" | "GOOGLE_DRIVE"; kind: string; title: string; mimeType: string;
    storageBackend: "r2" | "external_gdrive"; storageKey: string | null; sha256: string | null; sizeBytes: number;
    driveUrl: string | null; driveFileId: string | null; extractionMetadata: Record<string, any>; uploadedBy: string;
  }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      if (params.taskId) {
        const refTask = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM tasks WHERE id = ? LIMIT 1`, params.taskId)
          .toArray()[0];
        if (!refTask) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
        if (!this.assertSameProjectSync(params.projectId, refTask.project_id)) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
      }
      const nowIso = nowRfc3339();
      const hasMeta = Object.keys(params.extractionMetadata ?? {}).length > 0;
      const extractionStatus = hasMeta ? "ready" : "pending";
      this.sql.exec(
        `INSERT INTO input_artifacts (id, project_id, mission_id, task_id, source_type, kind, title, mime_type, storage_backend, storage_key, sha256, size_bytes, upload_status, drive_url, drive_file_id, extraction_metadata_json, extraction_status, uploaded_by, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'ready', ?, ?, ?, ?, ?, ?, ?)`,
        params.inputId, params.projectId, params.missionId, params.taskId ?? null, params.sourceType, params.kind, params.title, params.mimeType,
        params.storageBackend, params.storageKey, params.sha256, params.sizeBytes, params.driveUrl, params.driveFileId,
        JSON.stringify(params.extractionMetadata ?? {}), extractionStatus, params.uploadedBy, nowIso, nowIso
      );
      if (params.sizeBytes > 0) {
        this.sql.exec(`UPDATE projects SET artifact_bytes_used = artifact_bytes_used + ?, updated_at = ? WHERE id = ?`, params.sizeBytes, nowIso, params.projectId);
      }
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return {
        status: 201,
        body: {
          input_id: params.inputId, mission_id: params.missionId, project_id: params.projectId, source_type: params.sourceType,
          kind: params.kind, title: params.title, sha256: params.sha256, size_bytes: params.sizeBytes,
          drive_url: params.driveUrl, drive_file_id: params.driveFileId, extraction_status: extractionStatus,
          extraction_metadata: params.extractionMetadata, created_at: nowIso,
        },
      };
    });
  }

  async checkMissionInputAccess(
    missionId: string,
    principal: AuthPrincipal,
    taskId?: string | null
  ): Promise<{ ok: boolean; status?: number; error?: string; projectId?: string }> {
    return this.ctx.storage.transactionSync(() => {
      const mission = this.sql.exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM missions WHERE id = ? LIMIT 1`, missionId).toArray()[0];
      if (!mission) return { ok: false, status: 404, error: "MISSION_NOT_FOUND" };
      if (!this.assertProjectMemberSync(principal, mission.project_id)) {
        return { ok: false, status: 403, error: "PROJECT_ACCESS_DENIED" };
      }
      if (taskId) {
        const refTask = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM tasks WHERE id = ? LIMIT 1`, taskId)
          .toArray()[0];
        if (!refTask) return { ok: false, status: 404, error: "TASK_NOT_FOUND" };
        if (!this.assertSameProjectSync(mission.project_id, refTask.project_id)) {
          return { ok: false, status: 422, error: "CROSS_PROJECT_REFERENCE" };
        }
      }
      return { ok: true, projectId: mission.project_id };
    });
  }

  async updateInputExtraction(inputId: string, principal: AuthPrincipal, input: { extraction_status: "pending" | "ready" | "failed"; extraction_metadata: Record<string, any> }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql.exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM input_artifacts WHERE id = ? LIMIT 1`, inputId).toArray()[0];
      if (!row) return { status: 404, body: { error: "INPUT_ARTIFACT_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, row.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const nowIso = nowRfc3339();
      this.sql.exec(`UPDATE input_artifacts SET extraction_status = ?, extraction_metadata_json = ?, updated_at = ? WHERE id = ?`, input.extraction_status, JSON.stringify(input.extraction_metadata ?? {}), nowIso, inputId);
      return { status: 200, body: { input_id: inputId, extraction_status: input.extraction_status, extraction_metadata: input.extraction_metadata, updated_at: nowIso } };
    });
  }

  async getInputForDownload(
    inputId: string,
    principal: AuthPrincipal,
    scopeProjectId?: string | null
  ): Promise<{ status: number; error?: string; row?: { id: string; project_id: string; source_type: string; title: string; mime_type: string; storage_backend: string; storage_key: string | null; drive_url: string | null } }> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql.exec<{ id: string; project_id: string; source_type: string; title: string; mime_type: string; storage_backend: string; storage_key: string | null; drive_url: string | null }>(
        `SELECT id, project_id, source_type, title, mime_type, storage_backend, storage_key, drive_url FROM input_artifacts WHERE id = ? LIMIT 1`, inputId
      ).toArray()[0];
      if (!row) return { status: 404, error: "INPUT_ARTIFACT_NOT_FOUND" };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(
          `SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ? LIMIT 1`,
          row.project_id, principal.nodeId
        ).toArray()[0];
        if (!mem) return { status: 403, error: "PROJECT_ACCESS_DENIED" };
      }
      if (scopeProjectId && scopeProjectId !== row.project_id) {
        return { status: 403, error: "PROJECT_ACCESS_DENIED" };
      }
      return { status: 200, row };
    });
  }

  async createOptimizationProposal(
    principal: AuthPrincipal,
    input: { project_id: string; mission_id?: string | null; proposal_type: "EFFICIENCY_GAIN" | "QUALITY_UPGRADE" | "HYBRID_OPTIMIZATION"; title: string; sop_target_key: string; summary: string; efficiency_delta: Record<string, any>; quality_delta: number; quality_notes: string; before_artifact_id: string; after_artifact_id: string }
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const proj = this.sql.exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, input.project_id).toArray()[0];
      if (!proj) return { status: 404, body: { error: "PROJECT_NOT_FOUND" } };
      if (principal.kind === "node") {
        const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, input.project_id, principal.nodeId).toArray()[0];
        if (!mem) return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (input.mission_id) {
        const refMission = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM missions WHERE id = ? LIMIT 1`, input.mission_id)
          .toArray()[0];
        if (!refMission) return { status: 404, body: { error: "MISSION_NOT_FOUND" } };
        if (!this.assertSameProjectSync(input.project_id, refMission.project_id)) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
      }
      const beforeArt = this.sql.exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM artifacts WHERE id = ? LIMIT 1`, input.before_artifact_id).toArray()[0];
      const afterArt = this.sql.exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM artifacts WHERE id = ? LIMIT 1`, input.after_artifact_id).toArray()[0];
      if (!beforeArt || !afterArt) return { status: 404, body: { error: "COMPARISON_ARTIFACT_NOT_FOUND" } };
      if (
        !this.assertSameProjectSync(input.project_id, beforeArt.project_id) ||
        !this.assertSameProjectSync(input.project_id, afterArt.project_id)
      ) {
        return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
      }

      const nowIso = nowRfc3339();
      const proposalId = uid("prp");
      const proposerId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      this.sql.exec(
        `INSERT INTO optimization_proposals (id, project_id, mission_id, proposer_node_id, proposal_type, title, sop_target_key, summary, efficiency_delta_json, quality_delta, quality_notes, before_artifact_id, after_artifact_id, qa_verification_status, operator_status, created_at, updated_at)
         VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'PENDING_QA', 'hidden', ?, ?)`,
        proposalId, input.project_id, input.mission_id ?? null, proposerId, input.proposal_type, input.title, input.sop_target_key,
        input.summary, JSON.stringify(input.efficiency_delta ?? {}), input.quality_delta, input.quality_notes ?? "",
        input.before_artifact_id, input.after_artifact_id, nowIso, nowIso
      );
      bumpWakeEpochSync(this.sql, "qa", nowIso);
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return { status: 201, body: { proposal_id: proposalId, qa_verification_status: "PENDING_QA", operator_status: "hidden", quality_delta: input.quality_delta, created_at: nowIso } };
    });
  }

  async qaVerifyOptimizationProposal(proposalId: string, principal: AuthPrincipal, input: { qa_verification_status: "VERIFIED_NO_REGRESSION" | "QA_REJECTED"; before_score?: number; after_score?: number; notes: string }): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "qa") return { status: 403, body: { error: "QA_ROLE_REQUIRED" } };
    return this.ctx.storage.transactionSync(() => {
      const prop = this.sql.exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM optimization_proposals WHERE id = ? LIMIT 1`, proposalId).toArray()[0];
      if (!prop) return { status: 404, body: { error: "PROPOSAL_NOT_FOUND" } };
      if (!this.assertProjectMemberSync(principal, prop.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const nowIso = nowRfc3339();
      const reviewerId = principal.kind === "node" ? principal.nodeId : null;
      const nextOperatorStatus = input.qa_verification_status === "VERIFIED_NO_REGRESSION" ? "pending" : "hidden";
      this.sql.exec(
        `UPDATE optimization_proposals SET qa_verification_status = ?, qa_reviewer_node_id = ?, qa_before_score = ?, qa_after_score = ?, qa_notes = ?, qa_verified_at = ?, operator_status = ?, updated_at = ? WHERE id = ?`,
        input.qa_verification_status, reviewerId, input.before_score ?? null, input.after_score ?? null, input.notes ?? "", nowIso, nextOperatorStatus, nowIso, proposalId
      );
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return { status: 200, body: { proposal_id: proposalId, qa_verification_status: input.qa_verification_status, operator_status: nextOperatorStatus, qa_verified_at: nowIso } };
    });
  }

  async decideOptimizationProposal(proposalId: string, operatorId: string, input: { decision: "APPROVE" | "REJECT" | "REQUEST_REVISION"; note: string }): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const prop = this.sql.exec<{ id: string; qa_verification_status: string }>(`SELECT id, qa_verification_status FROM optimization_proposals WHERE id = ? LIMIT 1`, proposalId).toArray()[0];
      if (!prop) return { status: 404, body: { error: "PROPOSAL_NOT_FOUND" } };
      if (prop.qa_verification_status !== "VERIFIED_NO_REGRESSION") {
        return { status: 409, body: { error: "QA_VERIFICATION_REQUIRED", qa_verification_status: prop.qa_verification_status } };
      }
      const nextStatus = ({ APPROVE: "approved", REJECT: "rejected", REQUEST_REVISION: "revision_requested" })[input.decision]!;
      const nowIso = nowRfc3339();
      this.sql.exec(`UPDATE optimization_proposals SET operator_status = ?, decided_by = ?, decision_note = ?, decided_at = ?, updated_at = ? WHERE id = ?`, nextStatus, operatorId, input.note ?? "", nowIso, nowIso, proposalId);
      bumpWakeEpochSync(this.sql, "__dashboard__", nowIso);
      return { status: 200, body: { proposal_id: proposalId, operator_status: nextStatus, decided_by: operatorId, decided_at: nowIso } };
    });
  }

  async getOperatorInbox(): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const pendingApprovals = this.sql.exec<Record<string, SqlStorageValue>>(
        `SELECT id, project_id, task_id, action, scope, status, requested_by, expires_at, created_at FROM approvals WHERE status = 'pending' ORDER BY expires_at ASC LIMIT 50`
      ).toArray();
      const pendingProposals = this.sql.exec<Record<string, any>>(
        `SELECT * FROM optimization_proposals WHERE qa_verification_status = 'VERIFIED_NO_REGRESSION' AND operator_status = 'pending' ORDER BY created_at DESC LIMIT 50`
      ).toArray().map((row) => ({ ...row, efficiency_delta: safeJsonParse<Record<string, any>>(row.efficiency_delta_json, {}) }));
      const recentQaReviews = this.sql.exec<Record<string, any>>(`SELECT * FROM task_qa_reviews ORDER BY created_at DESC LIMIT 20`).toArray();
      return { status: 200, body: { pending_approvals: pendingApprovals, pending_optimization_proposals: pendingProposals, recent_qa_reviews: recentQaReviews } };
    });
  }

  // ==================== NODE MESSAGES ====================

  private projectNodeMessage(row: NodeMessageRow): Record<string, unknown> {
    return {
      id: row.id,
      thread_id: row.thread_id,
      seq: row.seq,
      project_id: row.project_id,
      workstream_id: row.workstream_id,
      mission_id: row.mission_id ?? null,
      task_id: row.task_id ?? null,
      approval_id: row.approval_id ?? null,
      reply_to_id: row.reply_to_id ?? null,
      from_node: row.from_node,
      from_role: row.from_role,
      to_node: row.to_node,
      kind: row.kind,
      summary: row.summary,
      payload: safeJsonParse<Record<string, unknown>>(row.payload_json, {}),
      artifact_refs: safeJsonParse<Array<{ artifact_id: string; sha256: string }>>(row.artifact_refs_json, []),
      sha256: row.sha256,
      state: row.state,
      created_at: row.created_at,
      acked_at: row.acked_at ?? null,
      acked_by: row.acked_by ?? null,
      revoked_at: row.revoked_at ?? null,
      revoked_by: row.revoked_by ?? null,
      revoke_reason: row.revoke_reason ?? null,
    };
  }

  private insertNodeMessageSync(params: {
    id: string;
    threadId: string;
    seq: number;
    projectId: string;
    workstreamId: string;
    missionId: string | null;
    taskId: string | null;
    approvalId: string | null;
    replyToId: string | null;
    fromNode: string;
    fromRole: string;
    toNode: string;
    kind: string;
    idempotencyKey: string;
    summary: string;
    payload: Record<string, unknown>;
    artifactRefs: Array<{ artifact_id: string; sha256: string }>;
    sha256: string;
    createdAt: string;
  }): boolean {
    this.sql.exec(
      `INSERT INTO node_messages (
         id, thread_id, seq, project_id, workstream_id, mission_id, task_id, approval_id, reply_to_id,
         from_node, from_role, to_node, kind, idempotency_key, summary, payload_json, artifact_refs_json,
         sha256, state, created_at
       ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'pending', ?)`,
      params.id,
      params.threadId,
      params.seq,
      params.projectId,
      params.workstreamId,
      params.missionId,
      params.taskId,
      params.approvalId,
      params.replyToId,
      params.fromNode,
      params.fromRole,
      params.toNode,
      params.kind,
      params.idempotencyKey,
      params.summary,
      JSON.stringify(params.payload ?? {}),
      JSON.stringify(params.artifactRefs ?? []),
      params.sha256,
      params.createdAt
    );
    if (params.kind !== "PROGRESS" && params.toNode !== "system") {
      bumpNodeWakeEpochSync(this.sql, params.toNode, params.id, params.kind, params.createdAt);
      return true;
    }
    return false;
  }

  private insertApprovalReqMirrorSync(params: {
    projectId: string;
    taskId: string;
    approvalId: string;
    missionId?: string | null;
    summary: string;
    expiresAt: string;
    nodeId?: string | null;
    nodeRole?: string | null;
    nowIso: string;
  }): void {
    const payload = {
      approval_id: params.approvalId,
      task_id: params.taskId,
      expires_at: params.expiresAt,
    };
    this.insertNodeMessageSync({
      id: uid("nmsg"),
      threadId: uid("thr"),
      seq: 1,
      projectId: params.projectId,
      workstreamId: params.projectId,
      missionId: params.missionId ?? null,
      taskId: params.taskId,
      approvalId: params.approvalId,
      replyToId: null,
      fromNode: params.nodeId ?? "system",
      fromRole: params.nodeRole ?? "system",
      toNode: OPERATOR_MAILBOX,
      kind: "APPROVAL_REQ",
      idempotencyKey: "apr:" + params.approvalId,
      summary: params.summary.slice(0, 500),
      payload,
      artifactRefs: [],
      sha256: sha256HexSync(JSON.stringify(payload)),
      createdAt: params.nowIso,
    });
  }

  async sendNodeMessage(principal: AuthPrincipal, input: SendNodeMessageInput): Promise<DoHttpResult> {
    const fromNode = principal.kind === "operator" ? OPERATOR_MAILBOX : principal.nodeId;
    const fromRole = principal.kind === "operator" ? "operator" : principal.role;
    const workstreamId = input.workstream_id ?? input.project_id;
    const contentSha = await sha256Hex(
      canonicalJsonStringify({
        project_id: input.project_id,
        workstream_id: workstreamId,
        to_node: input.to_node ?? null,
        kind: input.kind,
        reply_to_id: input.reply_to_id ?? null,
        mission_id: input.mission_id ?? null,
        task_id: input.task_id ?? null,
        summary: input.summary,
        payload: input.payload,
        artifact_refs: input.artifact_refs,
      })
    );

    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const actorId = principal.kind === "operator" ? principal.operatorId : principal.nodeId;

      if (principal.kind === "operator") {
        const proj = this.sql
          .exec<{ id: string }>(`SELECT id FROM projects WHERE id = ? LIMIT 1`, input.project_id)
          .toArray()[0];
        if (!proj) {
          return { status: 404, body: { error: "PROJECT_NOT_FOUND" } };
        }
      } else if (!this.assertProjectMemberSync(principal, input.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }

      if (workstreamId !== input.project_id) {
        return { status: 422, body: { error: "WORKSTREAM_MISMATCH" } };
      }

      const existing = this.sql
        .exec<NodeMessageRow>(
          `SELECT * FROM node_messages WHERE from_node = ? AND idempotency_key = ? LIMIT 1`,
          fromNode,
          input.idempotency_key
        )
        .toArray()[0];
      if (existing) {
        if (existing.sha256 === contentSha) {
          return {
            status: 200,
            body: { message: this.projectNodeMessage(existing), idempotent_replay: true },
          };
        }
        return { status: 409, body: { error: "IDEMPOTENCY_CONFLICT" } };
      }

      let toNode: string | null = input.to_node ?? null;
      let threadId: string | null = input.thread_id ?? null;
      let replyTarget: NodeMessageRow | null = null;
      let autoAckTarget = false;
      const decisionValue =
        typeof (input.payload as Record<string, unknown>).decision === "string"
          ? String((input.payload as Record<string, unknown>).decision)
          : null;

      if (input.kind === "ASSIGN") {
        if (principal.kind === "node" && fromRole !== "planner") {
          return { status: 403, body: { error: "KIND_NOT_ALLOWED_FOR_SENDER" } };
        }
      }

      if (input.kind === "APPROVAL_REQ") {
        if (principal.kind === "operator") {
          return { status: 403, body: { error: "KIND_NOT_ALLOWED_FOR_SENDER" } };
        }
        if (toNode !== OPERATOR_MAILBOX) {
          return { status: 422, body: { error: "APPROVAL_REQ_MUST_TARGET_OPERATOR" } };
        }
      }

      if (input.kind === "DECISION") {
        if (!input.reply_to_id) {
          return { status: 400, body: { error: "VALIDATION_ERROR", details: { reply_to_id: "required" } } };
        }
        const target = this.sql
          .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, input.reply_to_id)
          .toArray()[0];
        if (!target) {
          return { status: 404, body: { error: "REPLY_TARGET_NOT_FOUND" } };
        }
        if (target.project_id !== input.project_id) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
        if (target.state === "revoked") {
          return { status: 409, body: { error: "MESSAGE_REVOKED" } };
        }
        if (target.kind !== "APPROVAL_REQ" && target.kind !== "QUESTION") {
          return { status: 422, body: { error: "DECISION_TARGET_INVALID" } };
        }
        if (target.state === "acked") {
          return { status: 409, body: { error: "ALREADY_DECIDED" } };
        }
        if (target.kind === "APPROVAL_REQ") {
          if (principal.kind !== "operator") {
            return { status: 403, body: { error: "OPERATOR_AUTH_REQUIRED" } };
          }
          if (decisionValue !== "approve" && decisionValue !== "reject") {
            return { status: 422, body: { error: "DECISION_INVALID_FOR_TARGET" } };
          }
        } else {
          if (principal.kind === "node" && target.to_node !== principal.nodeId) {
            return { status: 403, body: { error: "KIND_NOT_ALLOWED_FOR_SENDER" } };
          }
          if (decisionValue !== "answer") {
            return { status: 422, body: { error: "DECISION_INVALID_FOR_TARGET" } };
          }
        }
        if (input.to_node && input.to_node !== target.from_node) {
          return { status: 422, body: { error: "RECIPIENT_MISMATCH" } };
        }
        toNode = target.from_node;
        if (input.thread_id && input.thread_id !== target.thread_id) {
          return { status: 422, body: { error: "THREAD_MISMATCH" } };
        }
        threadId = target.thread_id;
        replyTarget = target;
        if (target.kind === "APPROVAL_REQ" && target.approval_id !== null) {
          const decision = decisionValue as "approve" | "reject";
          const payloadObj = input.payload as Record<string, unknown>;
          const note = typeof payloadObj.note === "string" ? payloadObj.note : undefined;
          const result = this.decideApprovalSync(
            target.approval_id,
            principal.kind === "operator" ? principal.operatorId : "",
            decision,
            note,
            nowIso,
            { idempotencyKey: input.idempotency_key, sha256: contentSha, summary: input.summary }
          );
          if (result.status !== 200) {
            return { status: result.status, body: result.body };
          }
          const appBody = result.body as {
            approval_id: string;
            status: string;
            task_id: string;
            task_status: string;
          };
          return {
            status: 201,
            body: {
              message: result.decisionMessage ?? null,
              thread_id: target.thread_id,
              wake: {
                to_node: result.decisionToNode ?? target.from_node,
                bumped: Boolean(result.decisionBumped),
              },
              approval: {
                approval_id: appBody.approval_id,
                status: appBody.status,
                task_id: appBody.task_id,
                task_status: appBody.task_status,
              },
            },
          };
        }
        autoAckTarget = true;
      } else if (input.reply_to_id) {
        const target = this.sql
          .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, input.reply_to_id)
          .toArray()[0];
        if (!target) {
          return { status: 404, body: { error: "REPLY_TARGET_NOT_FOUND" } };
        }
        if (target.project_id !== input.project_id) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
        if (target.state === "revoked") {
          return { status: 409, body: { error: "MESSAGE_REVOKED" } };
        }
        if (input.thread_id && input.thread_id !== target.thread_id) {
          return { status: 422, body: { error: "THREAD_MISMATCH" } };
        }
        threadId = target.thread_id;
        replyTarget = target;
      }

      if (!toNode) {
        return { status: 400, body: { error: "VALIDATION_ERROR", details: { to_node: "required" } } };
      }
      if (toNode === fromNode) {
        return { status: 422, body: { error: "SELF_MESSAGE_NOT_ALLOWED" } };
      }
      if (toNode !== OPERATOR_MAILBOX) {
        const recipient = this.sql
          .exec<{ id: string }>(
            `SELECT n.id FROM nodes n
             JOIN project_nodes pn ON pn.node_id = n.id
             WHERE n.id = ? AND pn.project_id = ? LIMIT 1`,
            toNode,
            input.project_id
          )
          .toArray()[0];
        if (!recipient) {
          return { status: 404, body: { error: "RECIPIENT_NOT_FOUND" } };
        }
      }

      if (input.mission_id) {
        const mission = this.sql
          .exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM missions WHERE id = ? LIMIT 1`, input.mission_id)
          .toArray()[0];
        if (!mission) {
          return { status: 404, body: { error: "MISSION_NOT_FOUND" } };
        }
        if (mission.project_id !== input.project_id) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
      }

      if (input.task_id) {
        const task = this.sql
          .exec<{ id: string; project_id: string }>(`SELECT id, project_id FROM tasks WHERE id = ? LIMIT 1`, input.task_id)
          .toArray()[0];
        if (!task) {
          return { status: 404, body: { error: "TASK_NOT_FOUND" } };
        }
        if (task.project_id !== input.project_id) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
      }

      if (!threadId) {
        threadId = uid("thr");
      } else if (!replyTarget) {
        const threadRows = this.sql
          .exec<{ project_id: string }>(`SELECT DISTINCT project_id FROM node_messages WHERE thread_id = ?`, threadId)
          .toArray();
        if (threadRows.length === 0) {
          return { status: 404, body: { error: "THREAD_NOT_FOUND" } };
        }
        if (threadRows.some((r) => r.project_id !== input.project_id)) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
      }
      const resolvedThreadId = threadId;

      if (input.kind === "QUESTION" || input.kind === "APPROVAL_REQ") {
        const lastOpRow = this.sql
          .exec<{ last_seq: number }>(
            `SELECT COALESCE((SELECT MAX(seq) FROM node_messages WHERE thread_id = ? AND from_role = 'operator'), 0) AS last_seq`,
            resolvedThreadId
          )
          .toArray()[0];
        const lastOpSeq = lastOpRow?.last_seq ?? 0;
        const cntRow = this.sql
          .exec<{ cnt: number }>(
            `SELECT COUNT(*) AS cnt FROM node_messages
             WHERE thread_id = ? AND seq > ? AND kind IN ('QUESTION','APPROVAL_REQ') AND state != 'revoked'`,
            resolvedThreadId,
            lastOpSeq
          )
          .toArray()[0];
        const cnt = cntRow?.cnt ?? 0;
        if (cnt >= NODE_MESSAGE_MAX_AUTO_TURNS) {
          return {
            status: 409,
            body: {
              error: "MAX_AUTO_TURNS_EXCEEDED",
              max_auto_turns: NODE_MESSAGE_MAX_AUTO_TURNS,
              escalate_to: "GAYUH",
            },
          };
        }
      }

      const nextSeqRow = this.sql
        .exec<{ next_seq: number }>(
          `SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM node_messages WHERE thread_id = ?`,
          resolvedThreadId
        )
        .toArray()[0];
      const seq = nextSeqRow?.next_seq ?? 1;
      const id = uid("nmsg");

      const bumped = this.insertNodeMessageSync({
        id,
        threadId: resolvedThreadId,
        seq,
        projectId: input.project_id,
        workstreamId,
        missionId: input.mission_id ?? null,
        taskId: input.task_id ?? null,
        approvalId: null,
        replyToId: input.reply_to_id ?? null,
        fromNode,
        fromRole,
        toNode,
        kind: input.kind,
        idempotencyKey: input.idempotency_key,
        summary: input.summary,
        payload: input.payload,
        artifactRefs: input.artifact_refs,
        sha256: contentSha,
        createdAt: nowIso,
      });

      if (autoAckTarget && replyTarget) {
        this.sql.exec(
          `UPDATE node_messages SET state = 'acked', acked_at = ?, acked_by = ? WHERE id = ? AND state = 'pending'`,
          nowIso,
          actorId,
          replyTarget.id
        );
      }

      const row = this.sql
        .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, id)
        .toArray()[0]!;
      return {
        status: 201,
        body: {
          message: this.projectNodeMessage(row),
          thread_id: resolvedThreadId,
          wake: { to_node: toNode, bumped },
        },
      };
    });
  }

  async getNodeInbox(
    principal: AuthPrincipal,
    query: { state?: string; kind?: string; limit?: number; cursor?: string; node_id?: string } = {}
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      let targetNodeId: string;
      if (principal.kind === "node") {
        if (query.node_id && query.node_id !== principal.nodeId) {
          return { status: 403, body: { error: "NODE_ID_MISMATCH" } };
        }
        targetNodeId = principal.nodeId;
        this.sql.exec(`UPDATE nodes SET last_inbox_poll_at = ? WHERE id = ?`, nowIso, principal.nodeId);
      } else {
        targetNodeId = query.node_id ?? OPERATOR_MAILBOX;
        if (targetNodeId !== OPERATOR_MAILBOX) {
          const exists = this.sql
            .exec<{ id: string }>(`SELECT id FROM nodes WHERE id = ? LIMIT 1`, targetNodeId)
            .toArray()[0];
          if (!exists) {
            return { status: 404, body: { error: "NODE_NOT_FOUND" } };
          }
        }
      }

      const cur = query.cursor ? decodeCursor(query.cursor) : null;
      if (query.cursor && !cur) {
        return { status: 400, body: { error: "INVALID_CURSOR" } };
      }

      const safeLimit = Math.min(Math.max(1, query.limit ?? 50), 100);
      const conditions: string[] = ["to_node = ?"];
      const args: unknown[] = [targetNodeId];
      if (query.state) {
        conditions.push("state = ?");
        args.push(query.state);
      }
      if (query.kind) {
        conditions.push("kind = ?");
        args.push(query.kind);
      }
      if (principal.kind === "node") {
        conditions.push(
          "EXISTS (SELECT 1 FROM project_nodes pn WHERE pn.project_id = node_messages.project_id AND pn.node_id = ?)"
        );
        args.push(principal.nodeId);
      }
      if (cur) {
        conditions.push("(created_at > ? OR (created_at = ? AND id > ?))");
        args.push(cur.createdAt, cur.createdAt, cur.id);
      }
      args.push(safeLimit + 1);
      const rows = this.sql
        .exec<NodeMessageRow>(
          `SELECT * FROM node_messages WHERE ${conditions.join(" AND ")} ORDER BY created_at ASC, id ASC LIMIT ?`,
          ...args
        )
        .toArray();
      const hasMore = rows.length > safeLimit;
      const items = rows.slice(0, safeLimit).map((row) => this.projectNodeMessage(row));
      const last = rows.slice(0, safeLimit)[safeLimit - 1];

      const pendingConditions: string[] = ["to_node = ?", "state = 'pending'"];
      const pendingArgs: unknown[] = [targetNodeId];
      if (principal.kind === "node") {
        pendingConditions.push(
          "EXISTS (SELECT 1 FROM project_nodes pn WHERE pn.project_id = node_messages.project_id AND pn.node_id = ?)"
        );
        pendingArgs.push(principal.nodeId);
      }
      const pendingRow = this.sql
        .exec<{ count: number }>(
          `SELECT COUNT(*) AS count FROM node_messages WHERE ${pendingConditions.join(" AND ")}`,
          ...pendingArgs
        )
        .toArray()[0];
      const pendingCount = pendingRow?.count ?? 0;

      return {
        status: 200,
        body: {
          items,
          next_cursor: hasMore && last ? encodeCursor(last.created_at, last.id) : null,
          pending_count: pendingCount,
        },
      };
    });
  }

  async ackNodeMessage(principal: AuthPrincipal, messageId: string): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const row = this.sql
        .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, messageId)
        .toArray()[0];
      if (!row) {
        return { status: 404, body: { error: "MESSAGE_NOT_FOUND" } };
      }
      if (!this.assertProjectMemberSync(principal, row.project_id)) {
        return { status: 404, body: { error: "MESSAGE_NOT_FOUND" } };
      }
      if (principal.kind === "operator") {
        if (row.to_node !== OPERATOR_MAILBOX) {
          return { status: 403, body: { error: "NOT_RECIPIENT" } };
        }
      } else if (row.to_node !== principal.nodeId) {
        return { status: 404, body: { error: "MESSAGE_NOT_FOUND" } };
      }
      if (row.state === "revoked") {
        return { status: 409, body: { error: "MESSAGE_REVOKED" } };
      }
      if (row.state === "acked") {
        return { status: 200, body: { message: this.projectNodeMessage(row), already_acked: true } };
      }
      if (row.kind === "APPROVAL_REQ") {
        return { status: 409, body: { error: "APPROVAL_REQ_REQUIRES_DECISION" } };
      }
      const actorId = principal.kind === "operator" ? principal.operatorId : principal.nodeId;
      this.sql.exec(
        `UPDATE node_messages SET state = 'acked', acked_at = ?, acked_by = ? WHERE id = ?`,
        nowIso,
        actorId,
        messageId
      );
      const updated = this.sql
        .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, messageId)
        .toArray()[0]!;
      return { status: 200, body: { message: this.projectNodeMessage(updated) } };
    });
  }

  async revokeNodeMessage(
    principal: AuthPrincipal,
    messageId: string,
    reason: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const row = this.sql
        .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, messageId)
        .toArray()[0];
      if (!row) {
        return { status: 404, body: { error: "MESSAGE_NOT_FOUND" } };
      }
      if (!this.assertProjectMemberSync(principal, row.project_id)) {
        return { status: 404, body: { error: "MESSAGE_NOT_FOUND" } };
      }
      if (principal.kind === "node" && row.from_node !== principal.nodeId) {
        if (row.to_node === principal.nodeId) {
          return { status: 403, body: { error: "NOT_SENDER" } };
        }
        return { status: 404, body: { error: "MESSAGE_NOT_FOUND" } };
      }
      if (row.state === "revoked") {
        return { status: 200, body: { message: this.projectNodeMessage(row), already_revoked: true } };
      }
      if (row.state === "acked") {
        return { status: 409, body: { error: "MESSAGE_ALREADY_ACKED" } };
      }
      if (row.approval_id) {
        const app = this.sql
          .exec<{ status: string }>(`SELECT status FROM approvals WHERE id = ? LIMIT 1`, row.approval_id)
          .toArray()[0];
        if (app && app.status === "pending") {
          return { status: 409, body: { error: "APPROVAL_GATE_PENDING" } };
        }
      }
      const actorId = principal.kind === "operator" ? principal.operatorId : principal.nodeId;
      this.sql.exec(
        `UPDATE node_messages SET state = 'revoked', revoked_at = ?, revoked_by = ?, revoke_reason = ? WHERE id = ?`,
        nowIso,
        actorId,
        reason,
        messageId
      );
      const updated = this.sql
        .exec<NodeMessageRow>(`SELECT * FROM node_messages WHERE id = ? LIMIT 1`, messageId)
        .toArray()[0]!;
      return { status: 200, body: { message: this.projectNodeMessage(updated) } };
    });
  }

  // ==================== GLOBAL VECTOR MEMORY v1.2 ====================

  private resolveDefaultProjectIdSync(principal: AuthPrincipal): string | null {
    if (principal.kind === "node") {
      const row = this.sql
        .exec<{ project_id: string }>(
          `SELECT project_id FROM project_nodes WHERE node_id = ? ORDER BY project_id ASC LIMIT 1`,
          principal.nodeId
        )
        .toArray()[0];
      return row?.project_id ?? null;
    }
    const row = this.sql
      .exec<{ id: string }>(`SELECT id FROM projects ORDER BY created_at ASC LIMIT 1`)
      .toArray()[0];
    return row?.id ?? null;
  }

  private normalizeValidUntilSync(
    raw?: string | null
  ): { ok: true; value: string | null } | { ok: false; error: string } {
    if (raw === undefined || raw === null) return { ok: true, value: null };
    const trimmed = raw.trim();
    if (!trimmed) return { ok: true, value: null };
    if (/^\d{4}-\d{2}-\d{2}$/.test(trimmed)) {
      const iso = `${trimmed}T23:59:59.999Z`;
      if (Number.isNaN(Date.parse(iso))) return { ok: false, error: "Format valid_until tidak valid" };
      return { ok: true, value: iso };
    }
    const ms = Date.parse(trimmed);
    if (Number.isNaN(ms)) {
      return { ok: false, error: "Gunakan format YYYY-MM-DD atau ISO-8601 UTC" };
    }
    return { ok: true, value: new Date(ms).toISOString() };
  }

  async proposeMemory(
    principal: AuthPrincipal,
    input: {
      project_id?: string | null;
      run_id?: string | null;
      workstream: string;
      scope: "project" | "shared_skill";
      memory_type: string;
      title: string;
      summary_compact: string;
      content: string;
      source_task_id?: string | null;
      source_artifact_id?: string | null;
      confidence: number;
      mission_type?: string;
      tool_used?: string;
      sop_locked?: boolean;
      quality_score?: number;
      valid_until?: string | null;
      revalidate_at?: string | null;
    },
    contentHash: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      let targetProjectId = input.scope === "shared_skill" ? null : input.project_id ?? null;
      if (input.scope === "project" && !targetProjectId) {
        targetProjectId = this.resolveDefaultProjectIdSync(principal);
      }

      if (input.scope === "project" && !targetProjectId) {
        return { status: 400, body: { error: "PROJECT_ID_REQUIRED" } };
      }

      const normValid = this.normalizeValidUntilSync(input.valid_until);
      if (!normValid.ok) {
        return { status: 400, body: { error: "INVALID_VALID_UNTIL", detail: normValid.error } };
      }
      if (targetProjectId && !this.assertProjectMemberSync(principal, targetProjectId)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }

      // Referensi sumber wajib ada dan seproject dengan target. Untuk
      // shared_skill, node wajib anggota project asal source_task agar
      // kandidat generik tidak bisa dipalsukan lintas scope.
      let srcTask: { project_id: string; run_id: string | null } | undefined;
      if (input.source_task_id) {
        srcTask = this.sql
          .exec<{ project_id: string; run_id: string | null }>(
            `SELECT project_id, run_id FROM tasks WHERE id = ? LIMIT 1`, input.source_task_id
          )
          .toArray()[0];
        if (!srcTask) return { status: 404, body: { error: "SOURCE_TASK_NOT_FOUND" } };
        if (targetProjectId && !this.assertSameProjectSync(targetProjectId, srcTask.project_id)) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
        if (!targetProjectId && !this.assertProjectMemberSync(principal, srcTask.project_id)) {
          return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
        }
        if (input.run_id && srcTask.run_id && input.run_id !== srcTask.run_id) {
          return { status: 422, body: { error: "RUN_ID_MISMATCH" } };
        }
      }
      if (input.source_artifact_id) {
        const srcArt = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM artifacts WHERE id = ? LIMIT 1`, input.source_artifact_id)
          .toArray()[0];
        if (!srcArt) return { status: 404, body: { error: "SOURCE_ARTIFACT_NOT_FOUND" } };
        const expectedProjectId = targetProjectId ?? srcTask?.project_id ?? null;
        if (expectedProjectId && !this.assertSameProjectSync(expectedProjectId, srcArt.project_id)) {
          return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
        }
        if (!expectedProjectId && !this.assertProjectMemberSync(principal, srcArt.project_id)) {
          return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
        }
      }
      const effectiveMemRunId = input.run_id ?? srcTask?.run_id ?? null;

      // Dedup sadar workstream/run: konten sama di scope lain bukan duplikat
      // dan tidak boleh mengembalikan memory_id lintas workstream.
      const dup = targetProjectId
        ? this.sql
            .exec<{ id: string; status: string }>(
              `SELECT id, status FROM memory_entries
               WHERE project_id = ? AND scope = ? AND workstream = ?
                 AND COALESCE(run_id, '') = COALESCE(?, '')
                 AND content_hash = ? AND status IN ('candidate', 'active') LIMIT 1`,
              targetProjectId,
              input.scope,
              input.workstream,
              effectiveMemRunId,
              contentHash
            )
            .toArray()[0]
        : this.sql
            .exec<{ id: string; status: string }>(
              `SELECT id, status FROM memory_entries
               WHERE project_id IS NULL AND scope = 'shared_skill' AND workstream = ?
                 AND COALESCE(run_id, '') = COALESCE(?, '')
                 AND content_hash = ? AND status IN ('candidate', 'active') LIMIT 1`,
              input.workstream,
              effectiveMemRunId,
              contentHash
            )
            .toArray()[0];

      if (dup) {
        return {
          status: 200,
          body: {
            memory_id: dup.id,
            status: dup.status,
            resolution_hint: "duplicate",
            related_active: [],
          },
        };
      }

      const relatedActive = targetProjectId
        ? this.sql
            .exec<{ id: string; title: string; summary_compact: string }>(
              `SELECT id, title, summary_compact FROM memory_entries
               WHERE project_id = ? AND workstream = ? AND status = 'active'
               ORDER BY updated_at DESC LIMIT 5`,
              targetProjectId,
              input.workstream
            )
            .toArray()
        : [];

      const memId = uid("mem");
      const candExp = addSecondsRfc3339(nowIso, 7 * 86400);

      this.sql.exec(
        `INSERT INTO memory_entries (
           id, project_id, run_id, workstream, scope, memory_type, title, summary_compact,
           content, content_hash, source_task_id, source_artifact_id, author_node_id,
           confidence, mission_type, tool_used, sop_locked, quality_score,
           status, valid_from, valid_until, revalidate_at, candidate_expires_at,
           index_status, created_at, updated_at
         ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'candidate', ?, ?, ?, ?, 'pending', ?, ?)`,
        memId, targetProjectId, effectiveMemRunId, input.workstream, input.scope, input.memory_type, input.title, input.summary_compact,
        input.content, contentHash, input.source_task_id ?? null, input.source_artifact_id ?? null,
        principal.kind === "node" ? principal.nodeId : null, input.confidence,
        input.mission_type ?? "general", input.tool_used ?? "native", input.sop_locked ? 1 : 0, input.quality_score ?? 85.0,
        nowIso, normValid.value, input.revalidate_at ?? null, candExp, nowIso, nowIso
      );

      this.sql.exec(
        `INSERT INTO memory_audit_log (id, memory_id, actor_type, actor_id, action, detail_json, created_at)
         VALUES (?, ?, ?, ?, 'proposed', ?, ?)`,
        uid("maud"),
        memId,
        principal.kind,
        principal.kind === "node" ? principal.nodeId : principal.operatorId,
        JSON.stringify({ scope: input.scope, workstream: input.workstream, title: input.title }),
        nowIso
      );
      this.recomputeNextAlarmSync();

      const hint = relatedActive.length > 0 ? "supersede" : "new";
      return {
        status: 201,
        body: {
          memory_id: memId,
          status: "candidate",
          scope: input.scope,
          project_id: targetProjectId,
          workstream: input.workstream,
          valid_until: normValid.value,
          candidate_expires_at: candExp,
          resolution_hint: hint,
          related_active: relatedActive,
          governance_reminder: "Status masih CANDIDATE (belum aktif). Wajib minta ACC GAYUH via WA sebelum promote/supersede/revoke.",
        },
      };
    });
  }

  async promoteMemory(
    memoryId: string,
    principal: AuthPrincipal,
    input: {
      scope?: "project" | "shared_skill";
      valid_until?: string | null;
      revalidate_at?: string | null;
      sop_locked?: boolean;
      quality_score?: number;
      approval_note?: string;
    }
  ): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "planner") {
      return { status: 403, body: { error: "PLANNER_OR_OPERATOR_REQUIRED" } };
    }
    const approvalNote = input.approval_note?.trim() ?? "";
    if (principal.kind === "node" && !approvalNote) {
      return {
        status: 400,
        body: {
          error: "APPROVAL_NOTE_REQUIRED",
          governance_reminder: "Wajib isi approval_note (contoh: 'ACC GAYUH WA YYYY-MM-DD') setelah mendapat izin eksplisit GAYUH via WA.",
        },
      };
    }

    const res = this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const normValid = this.normalizeValidUntilSync(input.valid_until);
      if (!normValid.ok) {
        return { status: 400, body: { error: "INVALID_VALID_UNTIL", detail: normValid.error } };
      }
      const row = this.sql
        .exec<{
          id: string;
          project_id: string | null;
          workstream: string;
          scope: "project" | "shared_skill";
          memory_type: string;
          title: string;
          summary_compact: string;
          content: string;
          status: string;
        }>(`SELECT id, project_id, workstream, scope, memory_type, title, summary_compact, content, status FROM memory_entries WHERE id = ? LIMIT 1`, memoryId)
        .toArray()[0];

      if (!row) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
      if (row.project_id && !this.assertProjectMemberSync(principal, row.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (row.status !== "candidate") {
        return { status: 409, body: { error: "MEMORY_NOT_CANDIDATE", status: row.status } };
      }

      const targetScope = input.scope ?? row.scope;
      let targetProjectId = row.project_id;
      if (targetScope === "project" && !targetProjectId) {
        targetProjectId = this.resolveDefaultProjectIdSync(principal);
      }

      if (targetScope === "shared_skill") {
        const projNames = this.sql
          .exec<{ name: string }>(`SELECT name FROM projects`)
          .toArray()
          .map((p) => p.name);
        const nodeIds = this.sql
          .exec<{ id: string }>(`SELECT id FROM nodes`)
          .toArray()
          .map((n) => n.id);
        const combined = `${row.title}\n${row.summary_compact}\n${row.content}`;
        const check = validateSharedSkillSanitization(combined, projNames, nodeIds);
        if (!check.ok) {
          return { status: 422, body: { error: "SHARED_SKILL_NOT_GENERIC", reason: check.reason } };
        }
        targetProjectId = null;
      }

      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      this.sql.exec(
        `UPDATE memory_entries
         SET scope = ?,
             project_id = ?,
             status = 'active',
             promoted_by = ?,
             valid_until = COALESCE(?, valid_until),
             revalidate_at = COALESCE(?, revalidate_at),
             sop_locked = COALESCE(?, sop_locked),
             quality_score = COALESCE(?, quality_score),
             candidate_expires_at = NULL,
             embedding_model = '@cf/baai/bge-m3',
             embedding_version = 'v1',
             embedding_dims = 1024,
             index_status = 'pending',
             updated_at = ?
         WHERE id = ? AND status = 'candidate'`,
        targetScope,
        targetProjectId,
        actorId,
        normValid.value,
        input.revalidate_at ?? null,
        input.sop_locked !== undefined ? (input.sop_locked ? 1 : 0) : null,
        input.quality_score ?? null,
        nowIso,
        memoryId
      );

      this.sql.exec(`DELETE FROM memory_fts WHERE memory_id = ?`, memoryId);
      this.sql.exec(
        `INSERT INTO memory_fts (memory_id, memory_type, title, workstream, summary_compact, content)
         VALUES (?, ?, ?, ?, ?, ?)`,
        memoryId,
        row.memory_type,
        row.title,
        row.workstream,
        row.summary_compact,
        row.content
      );

      this.sql.exec(
        `INSERT INTO vector_sync_outbox (id, memory_id, operation, status, attempt_count, next_retry_at, created_at, updated_at)
         VALUES (?, ?, 'upsert', 'pending', 0, ?, ?, ?)`,
        uid("out"),
        memoryId,
        nowIso,
        nowIso,
        nowIso
      );

      this.sql.exec(
        `INSERT INTO memory_audit_log (id, memory_id, actor_type, actor_id, action, detail_json, created_at)
         VALUES (?, ?, ?, ?, 'promoted', ?, ?)`,
        uid("maud"),
        memoryId,
        principal.kind,
        actorId,
        JSON.stringify({
          approval_note: approvalNote,
          scope: targetScope,
          workstream: row.workstream,
          title: row.title,
        }),
        nowIso
      );
      this.recomputeNextAlarmSync();

      return {
        status: 200,
        body: {
          memory_id: memoryId,
          status: "active",
          scope: targetScope,
          project_id: targetProjectId,
          approval_note: approvalNote,
          governance_reminder: "Aktivasi memori tercatat di memory_audit_log. Pastikan sudah mendapat ACC eksplisit GAYUH via WA.",
        },
      };
    });

    if (res.status === 200) {
      await this.processVectorOutboxOnce();
    }
    return res;
  }

  async supersedeMemory(
    oldMemoryId: string,
    newMemoryId: string,
    principal: AuthPrincipal,
    reason?: string,
    approvalNoteRaw?: string
  ): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "planner") {
      return { status: 403, body: { error: "PLANNER_OR_OPERATOR_REQUIRED" } };
    }
    const approvalNote = approvalNoteRaw?.trim() ?? "";
    if (principal.kind === "node" && !approvalNote) {
      return {
        status: 400,
        body: {
          error: "APPROVAL_NOTE_REQUIRED",
          governance_reminder: "Wajib isi approval_note (contoh: 'ACC GAYUH WA YYYY-MM-DD') sebelum mengganti memori aktif.",
        },
      };
    }
    const res = this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const oldRow = this.sql.exec<{ id: string; status: string; project_id: string | null; scope: string; workstream: string; title: string }>(`SELECT id, status, project_id, scope, workstream, title FROM memory_entries WHERE id = ?`, oldMemoryId).toArray()[0];
      const newRow = this.sql.exec<{ id: string; project_id: string | null; scope: string }>(`SELECT id, project_id, scope FROM memory_entries WHERE id = ?`, newMemoryId).toArray()[0];
      if (!oldRow || !newRow) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
      if (oldRow.scope !== newRow.scope || (oldRow.project_id ?? null) !== (newRow.project_id ?? null)) {
        return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
      }
      if (oldRow.project_id && !this.assertProjectMemberSync(principal, oldRow.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }

      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      this.sql.exec(
        `UPDATE memory_entries SET status = 'superseded', superseded_by_id = ?, index_status = 'delete_pending', updated_at = ? WHERE id = ?`,
        newMemoryId,
        nowIso,
        oldMemoryId
      );
      this.sql.exec(`DELETE FROM memory_fts WHERE memory_id = ?`, oldMemoryId);
      this.sql.exec(
        `INSERT OR IGNORE INTO memory_relations (id, from_memory_id, to_memory_id, relation_type, created_by, created_at)
         VALUES (?, ?, ?, 'supersedes', ?, ?)`,
        uid("rel"),
        newMemoryId,
        oldMemoryId,
        actorId,
        nowIso
      );
      this.sql.exec(
        `INSERT INTO vector_sync_outbox (id, memory_id, operation, status, attempt_count, next_retry_at, created_at, updated_at)
         VALUES (?, ?, 'delete', 'pending', 0, ?, ?, ?)`,
        uid("out"),
        oldMemoryId,
        nowIso,
        nowIso,
        nowIso
      );
      this.sql.exec(
        `INSERT INTO memory_audit_log (id, memory_id, actor_type, actor_id, action, detail_json, created_at)
         VALUES (?, ?, ?, ?, 'superseded', ?, ?)`,
        uid("maud"),
        oldMemoryId,
        principal.kind,
        actorId,
        JSON.stringify({
          superseded_by_id: newMemoryId,
          reason: reason ?? "",
          approval_note: approvalNote,
          scope: oldRow.scope,
          workstream: oldRow.workstream,
          title: oldRow.title,
        }),
        nowIso
      );
      this.recomputeNextAlarmSync();
      return {
        status: 200,
        body: {
          memory_id: oldMemoryId,
          status: "superseded",
          superseded_by_id: newMemoryId,
          approval_note: approvalNote,
          governance_reminder: "Penggantian memori tercatat di memory_audit_log. Pastikan sudah mendapat ACC eksplisit GAYUH via WA.",
        },
      };
    });

    if (res.status === 200) await this.processVectorOutboxOnce();
    return res;
  }

  async revokeMemory(
    memoryId: string,
    principal: AuthPrincipal,
    input?: { approval_note?: string; reason?: string }
  ): Promise<DoHttpResult> {
    if (principal.kind === "node" && principal.role !== "planner") {
      return { status: 403, body: { error: "PLANNER_OR_OPERATOR_REQUIRED" } };
    }
    const approvalNote = input?.approval_note?.trim() ?? "";
    if (principal.kind === "node" && !approvalNote) {
      return {
        status: 400,
        body: {
          error: "APPROVAL_NOTE_REQUIRED",
          governance_reminder: "Wajib isi approval_note (contoh: 'ACC GAYUH WA YYYY-MM-DD') sebelum mencabut memori.",
        },
      };
    }

    const res = this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const row = this.sql
        .exec<{ id: string; project_id: string | null; scope: string; workstream: string; title: string }>(
          `SELECT id, project_id, scope, workstream, title FROM memory_entries WHERE id = ? LIMIT 1`,
          memoryId
        )
        .toArray()[0];
      if (!row) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
      if (row.project_id && !this.assertProjectMemberSync(principal, row.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }

      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      this.sql.exec(
        `UPDATE memory_entries SET status = 'revoked', index_status = 'delete_pending', updated_at = ? WHERE id = ?`,
        nowIso,
        memoryId
      );
      this.sql.exec(`DELETE FROM memory_fts WHERE memory_id = ?`, memoryId);
      this.sql.exec(
        `INSERT INTO vector_sync_outbox (id, memory_id, operation, status, attempt_count, next_retry_at, created_at, updated_at)
         VALUES (?, ?, 'delete', 'pending', 0, ?, ?, ?)`,
        uid("out"),
        memoryId,
        nowIso,
        nowIso,
        nowIso
      );
      this.sql.exec(
        `INSERT INTO memory_audit_log (id, memory_id, actor_type, actor_id, action, detail_json, created_at)
         VALUES (?, ?, ?, ?, 'revoked', ?, ?)`,
        uid("maud"),
        memoryId,
        principal.kind,
        actorId,
        JSON.stringify({
          approval_note: approvalNote,
          reason: input?.reason ?? "",
          scope: row.scope,
          workstream: row.workstream,
          title: row.title,
        }),
        nowIso
      );
      this.recomputeNextAlarmSync();
      return {
        status: 200,
        body: {
          memory_id: memoryId,
          status: "revoked",
          approval_note: approvalNote,
          governance_reminder: "Pencabutan memori tercatat di memory_audit_log. Pastikan sudah mendapat ACC eksplisit GAYUH via WA.",
        },
      };
    });

    if (res.status === 200) await this.processVectorOutboxOnce();
    return res;
  }

  async feedbackMemory(
    memoryId: string,
    principal: AuthPrincipal,
    taskId: string,
    outcome: "helped_task" | "unused" | "rejected_qa" | "caused_error",
    note: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const mem = this.sql.exec<{ id: string; project_id: string | null; scope: string; status: string }>(
        `SELECT id, project_id, scope, status FROM memory_entries WHERE id = ? LIMIT 1`, memoryId
      ).toArray()[0];
      if (!mem) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
      if (mem.project_id && !this.assertProjectMemberSync(principal, mem.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      if (mem.status !== "active") {
        return { status: 409, body: { error: "MEMORY_NOT_ACTIVE", status: mem.status } };
      }
      const refTask = this.sql
        .exec<{ project_id: string }>(`SELECT project_id FROM tasks WHERE id = ? LIMIT 1`, taskId)
        .toArray()[0];
      if (!refTask) return { status: 404, body: { error: "TASK_NOT_FOUND" } };
      if (mem.project_id && !this.assertSameProjectSync(mem.project_id, refTask.project_id)) {
        return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
      }
      if (!mem.project_id && !this.assertProjectMemberSync(principal, refTask.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      const delta =
        outcome === "helped_task" ? 0.25 : outcome === "unused" ? 0.0 : outcome === "rejected_qa" ? -0.25 : -0.5;

      this.sql.exec(
        `INSERT INTO memory_feedback (id, memory_id, task_id, actor_id, outcome, note, created_at)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
        uid("fb"),
        memoryId,
        taskId,
        actorId,
        outcome,
        note,
        nowIso
      );
      this.sql.exec(
        `UPDATE memory_entries SET usefulness_score = usefulness_score + ?, usage_count = usage_count + 1, updated_at = ? WHERE id = ?`,
        delta,
        nowIso,
        memoryId
      );
      this.sql.exec(
        `INSERT INTO memory_audit_log (id, memory_id, actor_type, actor_id, action, detail_json, created_at)
         VALUES (?, ?, ?, ?, 'feedback_recorded', ?, ?)`,
        uid("maud"),
        memoryId,
        principal.kind,
        actorId,
        JSON.stringify({ outcome, delta }),
        nowIso
      );
      return { status: 200, body: { memory_id: memoryId, outcome, delta } };
    });
  }

  async createMemoryRelation(
    principal: AuthPrincipal,
    fromMemoryId: string,
    toMemoryId: string,
    relationType: string
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const fromRow = this.sql.exec<{ id: string; project_id: string | null; scope: string }>(
        `SELECT id, project_id, scope FROM memory_entries WHERE id = ? LIMIT 1`, fromMemoryId
      ).toArray()[0];
      const toRow = this.sql.exec<{ id: string; project_id: string | null; scope: string }>(
        `SELECT id, project_id, scope FROM memory_entries WHERE id = ? LIMIT 1`, toMemoryId
      ).toArray()[0];
      if (!fromRow || !toRow) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
      if (fromRow.scope !== toRow.scope || (fromRow.project_id ?? null) !== (toRow.project_id ?? null)) {
        return { status: 422, body: { error: "CROSS_PROJECT_REFERENCE" } };
      }
      if (fromRow.scope === "shared_skill" && principal.kind !== "operator") {
        return { status: 403, body: { error: "OPERATOR_ONLY_SHARED_SKILL" } };
      }
      if (fromRow.project_id && !this.assertProjectMemberSync(principal, fromRow.project_id)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }
      const nowIso = nowRfc3339();
      const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
      const id = uid("rel");
      this.sql.exec(
        `INSERT OR IGNORE INTO memory_relations (id, from_memory_id, to_memory_id, relation_type, created_by, created_at)
         VALUES (?, ?, ?, ?, ?, ?)`,
        id,
        fromMemoryId,
        toMemoryId,
        relationType,
        actorId,
        nowIso
      );
      return { status: 201, body: { id, from_memory_id: fromMemoryId, to_memory_id: toMemoryId, relation_type: relationType } };
    });
  }

  async getMemoryById(memoryId: string, principal: AuthPrincipal): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const row = this.sql
        .exec<Record<string, SqlStorageValue>>(
          `SELECT id, project_id, run_id, workstream, scope, memory_type, title, summary_compact,
                  content, source_task_id, source_artifact_id, author_node_id, confidence,
                  mission_type, tool_used, sop_locked, quality_score, usefulness_score, usage_count,
                  status, valid_from, valid_until, revalidate_at, candidate_expires_at,
                  superseded_by_id, promoted_by, index_status, created_at, updated_at
           FROM memory_entries WHERE id = ? LIMIT 1`, memoryId
        )
        .toArray()[0];
      if (!row) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
      if (principal.kind === "node") {
        const isPlanner = principal.role === "planner";
        if (row.scope === "shared_skill") {
          const canSeeShared = isPlanner || (row.status === "candidate" && row.author_node_id === principal.nodeId);
          if (row.status !== "active" && !canSeeShared) return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
        } else {
          if (!this.assertProjectMemberSync(principal, row.project_id as string | null)) {
            return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
          }
          const canSeeNonActive =
            isPlanner ||
            (row.status === "candidate" && row.author_node_id === principal.nodeId);
          if (row.status !== "active" && !canSeeNonActive) {
            return { status: 404, body: { error: "MEMORY_NOT_FOUND" } };
          }
        }
      }
      return { status: 200, body: row };
    });
  }

  async listMemories(
    principal: AuthPrincipal,
    input: {
      status?: string;
      scope?: string;
      workstream?: string;
      project_id?: string;
      limit?: number;
      include_expired?: boolean;
    }
  ): Promise<DoHttpResult> {
    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const status = (input.status ?? "active").trim();
      const allowedStatuses = new Set(["candidate", "active", "superseded", "expired", "revoked", "all"]);
      if (!allowedStatuses.has(status)) {
        return { status: 400, body: { error: "INVALID_STATUS_FILTER" } };
      }
      const scope = input.scope?.trim();
      if (scope && scope !== "project" && scope !== "shared_skill") {
        return { status: 400, body: { error: "INVALID_SCOPE_FILTER" } };
      }

      const isCurator = principal.kind === "operator" || principal.role === "planner";
      if (!isCurator && status !== "active" && status !== "candidate") {
        return { status: 403, body: { error: "PLANNER_OR_OPERATOR_REQUIRED" } };
      }

      const requestedProjectId = input.project_id?.trim() || undefined;
      if (requestedProjectId && principal.kind === "node" && !this.assertProjectMemberSync(principal, requestedProjectId)) {
        return { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } };
      }

      let memberProjectIds: string[] = [];
      if (principal.kind === "node") {
        memberProjectIds = requestedProjectId
          ? [requestedProjectId]
          : this.sql
              .exec<{ project_id: string }>(`SELECT project_id FROM project_nodes WHERE node_id = ? ORDER BY project_id ASC`, principal.nodeId)
              .toArray()
              .map((r) => r.project_id);
      }

      const clauses: string[] = [];
      const args: any[] = [];

      if (status !== "all") {
        clauses.push(`m.status = ?`);
        args.push(status);
      }
      if (scope) {
        clauses.push(`m.scope = ?`);
        args.push(scope);
      }
      if (input.workstream?.trim()) {
        clauses.push(`m.workstream = ?`);
        args.push(input.workstream.trim());
      }
      if (principal.kind === "operator") {
        if (requestedProjectId) {
          clauses.push(`((m.scope = 'project' AND m.project_id = ?) OR m.scope = 'shared_skill')`);
          args.push(requestedProjectId);
        }
      } else {
        const projPart =
          memberProjectIds.length > 0
            ? `(m.scope = 'project' AND m.project_id IN (${memberProjectIds.map(() => "?").join(",")}))`
            : `(1 = 0)`;
        clauses.push(`(${projPart} OR m.scope = 'shared_skill')`);
        args.push(...memberProjectIds);
        if (!isCurator && status === "candidate") {
          clauses.push(`m.author_node_id = ?`);
          args.push(principal.nodeId);
        }
      }

      const includeExpired = input.include_expired ?? isCurator;
      if (!includeExpired) {
        clauses.push(`(m.valid_until IS NULL OR m.valid_until > ?)`);
        args.push(nowIso);
      }

      const whereSql = clauses.length > 0 ? `WHERE ${clauses.join(" AND ")}` : "";
      const limit = Math.max(1, Math.min(200, input.limit ?? 50));

      type ListRow = {
        id: string;
        project_id: string | null;
        workstream: string;
        scope: string;
        memory_type: string;
        title: string;
        summary_compact: string;
        author_node_id: string | null;
        proposed_by_audit: string | null;
        promoted_by: string | null;
        confidence: number;
        sop_locked: number;
        status: string;
        superseded_by_id: string | null;
        valid_from: string;
        valid_until: string | null;
        revalidate_at: string | null;
        candidate_expires_at: string | null;
        created_at: string;
        updated_at: string;
      };

      const rows = this.sql
        .exec<ListRow>(
          `SELECT m.id, m.project_id, m.workstream, m.scope, m.memory_type, m.title, m.summary_compact,
                  m.author_node_id,
                  (SELECT a.actor_id FROM memory_audit_log a WHERE a.memory_id = m.id AND a.action = 'proposed' ORDER BY a.created_at ASC LIMIT 1) AS proposed_by_audit,
                  m.promoted_by, m.confidence, m.sop_locked, m.status, m.superseded_by_id,
                  m.valid_from, m.valid_until, m.revalidate_at, m.candidate_expires_at,
                  m.created_at, m.updated_at
           FROM memory_entries m
           ${whereSql}
           ORDER BY m.created_at DESC
           LIMIT ?`,
          ...args,
          limit
        )
        .toArray();

      const items = rows.map((r) => ({
        id: r.id,
        status: r.status,
        scope: r.scope,
        project_id: r.project_id,
        workstream: r.workstream,
        memory_type: r.memory_type,
        title: r.title,
        summary_compact: r.summary_compact,
        author_node_id: r.author_node_id,
        proposed_by: r.author_node_id ?? r.proposed_by_audit ?? "operator",
        promoted_by: r.promoted_by,
        confidence: r.confidence,
        sop_locked: Boolean(r.sop_locked),
        superseded_by_id: r.superseded_by_id,
        valid_from: r.valid_from,
        valid_until: r.valid_until,
        revalidate_at: r.revalidate_at,
        candidate_expires_at: r.candidate_expires_at,
        is_expired: Boolean(r.valid_until && r.valid_until <= nowIso),
        created_at: r.created_at,
        updated_at: r.updated_at,
      }));

      return { status: 200, body: { count: items.length, now: nowIso, items } };
    });
  }

  async searchMemory(
    principal: AuthPrincipal,
    input: {
      project_id?: string;
      query: string;
      workstream?: string;
      include_shared_skill?: boolean;
      top_k: number;
      detail_level: "compact" | "full";
      filters?: { run_id?: string; mission_type?: string; tool_used?: string; status?: string; sop_locked?: boolean; min_quality_score?: number };
    }
  ): Promise<DoHttpResult> {
    const scopeCheck = this.ctx.storage.transactionSync(() => {
      if (input.project_id) {
        if (principal.kind === "node") {
          const mem = this.sql.exec<{ node_id: string }>(`SELECT node_id FROM project_nodes WHERE project_id = ? AND node_id = ?`, input.project_id, principal.nodeId).toArray()[0];
          if (!mem) return { error: { status: 403, body: { error: "PROJECT_ACCESS_DENIED" } } as DoHttpResult, projectIds: [] as string[] };
        }
        return { error: null as DoHttpResult | null, projectIds: [input.project_id] };
      }
      if (principal.kind === "node") {
        const ids = this.sql
          .exec<{ project_id: string }>(`SELECT project_id FROM project_nodes WHERE node_id = ? ORDER BY project_id ASC`, principal.nodeId)
          .toArray()
          .map((r) => r.project_id);
        return { error: null as DoHttpResult | null, projectIds: ids };
      }
      const ids = this.sql
        .exec<{ id: string }>(`SELECT id FROM projects ORDER BY created_at ASC`)
        .toArray()
        .map((r) => r.id);
      return { error: null as DoHttpResult | null, projectIds: ids };
    });
    if (scopeCheck.error) return scopeCheck.error;
    const scopedProjectIds = scopeCheck.projectIds;

    const filterWorkstream = input.workstream?.trim() || undefined;
    const filterRunId = input.filters?.run_id?.trim() || undefined;
    // shared_skill opt-in eksplisit: filter aktif + field absen = tidak ikut.
    const includeSharedSkill =
      input.include_shared_skill ?? !(filterWorkstream || filterRunId);

    const vecScores = new Map<string, number>();
    const searchMode = this.env.MEMORY_SEARCH_MODE ?? "fts5";
    const indexReady = this.env.VECTORIZE_INDEX_READY === "true";

    const vecProjectIds = includeSharedSkill ? [...scopedProjectIds, "__shared__"] : [...scopedProjectIds];
    if (searchMode === "vectorize" && indexReady && this.env.AI && this.env.MEMORY_VECTORIZE && vecProjectIds.length > 0) {
      try {
        const aiRes = (await this.env.AI.run("@cf/baai/bge-m3", { text: [input.query] })) as { data?: number[][] };
        const vec = aiRes.data?.[0];
        if (vec && vec.length > 0) {
          const vecFilter: Record<string, any> = {
            project_id: vecProjectIds.length === 1 ? vecProjectIds[0] : { $in: vecProjectIds },
            status: input.filters?.status ?? "active",
          };
          if (filterWorkstream) vecFilter.workstream = filterWorkstream;
          if (filterRunId) vecFilter.run_id = filterRunId;
          if (input.filters?.mission_type) vecFilter.mission_type = input.filters.mission_type;
          if (input.filters?.tool_used) vecFilter.tool_used = input.filters.tool_used;
          if (input.filters?.sop_locked !== undefined) vecFilter.sop_locked = input.filters.sop_locked;
          if (input.filters?.min_quality_score !== undefined) vecFilter.quality_score = { $gte: input.filters.min_quality_score };
          const matches = await this.env.MEMORY_VECTORIZE.query(vec, {
            topK: input.top_k * 3,
            filter: vecFilter,
          });
          for (const m of matches.matches) vecScores.set(m.id, m.score);
        }
      } catch {
        // Fallback smoothly to FTS5 BM25
      }
    }

    return this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      const nowMs = parseRfc3339Ms(nowIso);
      const ftsQ = ftsEscapeQuery(input.query);
      const ftsScores = new Map<string, number>();

      if (ftsQ) {
        const ftsRows = this.sql.exec<{ memory_id: string; rank_score: number }>(`SELECT memory_id, -bm25(memory_fts) AS rank_score FROM memory_fts WHERE memory_fts MATCH ? LIMIT ?`, ftsQ, input.top_k * 4).toArray();
        for (const r of ftsRows) ftsScores.set(r.memory_id, Math.max(0.1, r.rank_score));
      }

      const candidateIds = Array.from(new Set([...ftsScores.keys(), ...vecScores.keys()]));
      type MemRow = {
        id: string; project_id: string | null; workstream: string; scope: string; memory_type: string;
        title: string; summary_compact: string; content: string; confidence: number; usefulness_score: number;
        mission_type: string; tool_used: string; sop_locked: number; quality_score: number; revalidate_at: string | null; updated_at: string;
      };
      let activeRows: MemRow[] = [];

      const filterClauses: string[] = [];
      const filterArgs: any[] = [];
      if (filterRunId) { filterClauses.push(`AND run_id = ?`); filterArgs.push(filterRunId); }
      if (filterWorkstream) { filterClauses.push(`AND workstream = ?`); filterArgs.push(filterWorkstream); }
      if (input.filters?.mission_type) { filterClauses.push(`AND mission_type = ?`); filterArgs.push(input.filters.mission_type); }
      if (input.filters?.tool_used) { filterClauses.push(`AND tool_used = ?`); filterArgs.push(input.filters.tool_used); }
      if (input.filters?.sop_locked !== undefined) { filterClauses.push(`AND sop_locked = ?`); filterArgs.push(input.filters.sop_locked ? 1 : 0); }
      if (input.filters?.min_quality_score !== undefined) { filterClauses.push(`AND quality_score >= ?`); filterArgs.push(input.filters.min_quality_score); }
      const extraSql = filterClauses.join(" ");

      const projScopeClause =
        scopedProjectIds.length > 0
          ? `(scope = 'project' AND project_id IN (${scopedProjectIds.map(() => "?").join(",")}))`
          : `(1 = 0)`;

      if (candidateIds.length > 0) {
        const placeholders = candidateIds.map(() => "?").join(",");
        activeRows = this.sql
          .exec<MemRow>(
            `SELECT id, project_id, workstream, scope, memory_type, title, summary_compact, content, confidence, usefulness_score, mission_type, tool_used, sop_locked, quality_score, revalidate_at, updated_at
             FROM memory_entries WHERE id IN (${placeholders}) AND status = 'active' AND (valid_until IS NULL OR valid_until > ?)
               AND (${projScopeClause} OR (? = 1 AND scope = 'shared_skill' AND project_id IS NULL)) ${extraSql}`,
            ...candidateIds, nowIso, ...scopedProjectIds, includeSharedSkill ? 1 : 0, ...filterArgs
          )
          .toArray();
      }

      if (activeRows.length === 0) {
        const likeEscaped = input.query.trim().slice(0, 40).replace(/[\\%_]/g, (ch) => `\\${ch}`);
        const likePat = `%${likeEscaped}%`;
        activeRows = this.sql
          .exec<MemRow>(
            `SELECT id, project_id, workstream, scope, memory_type, title, summary_compact, content, confidence, usefulness_score, mission_type, tool_used, sop_locked, quality_score, revalidate_at, updated_at
             FROM memory_entries WHERE status = 'active' AND (valid_until IS NULL OR valid_until > ?)
               AND (${projScopeClause} OR (? = 1 AND scope = 'shared_skill' AND project_id IS NULL)) ${extraSql}
               AND (title LIKE ? ESCAPE '\\' OR summary_compact LIKE ? ESCAPE '\\' OR content LIKE ? ESCAPE '\\') ORDER BY updated_at DESC LIMIT ?`,
            nowIso, ...scopedProjectIds, includeSharedSkill ? 1 : 0, ...filterArgs, likePat, likePat, likePat, input.top_k
          )
          .toArray();
      }

      const scored = activeRows
        .map((r) => {
          const v = vecScores.get(r.id) ?? 0;
          const f = ftsScores.get(r.id) ?? 0.2;
          const needsReval = r.revalidate_at ? parseRfc3339Ms(r.revalidate_at) <= nowMs : false;
          const score = v * 1.5 + f + r.confidence * 0.4 + r.usefulness_score * 0.3 + (input.workstream && r.workstream === input.workstream ? 0.2 : 0) + (needsReval ? -0.25 : 0);
          const conflictRel = this.sql.exec<{ cnt: number }>(`SELECT COUNT(*) AS cnt FROM memory_relations WHERE (from_memory_id = ? OR to_memory_id = ?) AND relation_type = 'contradicts'`, r.id, r.id).one().cnt;
          return {
            id: r.id, scope: r.scope, workstream: r.workstream, memory_type: r.memory_type, title: r.title, summary_compact: r.summary_compact,
            mission_type: r.mission_type, tool_used: r.tool_used, sop_locked: Boolean(r.sop_locked), quality_score: r.quality_score,
            ...(input.detail_level === "full" ? { content: r.content } : {}),
            score: Number(score.toFixed(4)), advisory_only: true, needs_revalidation: needsReval, conflict_warning: conflictRel > 0, is_negative_warning: r.memory_type === "failure",
          };
        })
        .sort((a, b) => b.score - a.score)
        .slice(0, input.top_k);

      return { status: 200, body: { advisory_only: true, search_mode: searchMode, items: scored } };
    });
  }

  async processVectorOutboxOnce(): Promise<{ processed: number }> {
    const dueRows = this.ctx.storage.transactionSync(() => {
      const nowIso = nowRfc3339();
      return this.sql.exec<{ id: string; memory_id: string; operation: "upsert" | "delete"; attempt_count: number }>(
        `SELECT id, memory_id, operation, attempt_count FROM vector_sync_outbox WHERE status = 'pending' AND next_retry_at <= ? ORDER BY next_retry_at ASC LIMIT 10`, nowIso
      ).toArray();
    });
    if (dueRows.length === 0) return { processed: 0 };

    const searchMode = this.env.MEMORY_SEARCH_MODE ?? "fts5";
    const indexReady = this.env.VECTORIZE_INDEX_READY === "true";

    for (const row of dueRows) {
      if (row.operation === "upsert" && searchMode === "vectorize" && !indexReady) {
        this.ctx.storage.transactionSync(() => {
          const nowIso = nowRfc3339();
          this.sql.exec(`UPDATE vector_sync_outbox SET status = 'failed', last_error = 'VECTORIZE_METADATA_INDEX_NOT_READY', updated_at = ? WHERE id = ?`, nowIso, row.id);
          this.sql.exec(`UPDATE memory_entries SET index_status = 'failed', updated_at = ? WHERE id = ?`, nowIso, row.memory_id);
        });
        continue;
      }

      if (searchMode !== "vectorize" || !this.env.MEMORY_VECTORIZE || !this.env.AI) {
        this.ctx.storage.transactionSync(() => {
          const nowIso = nowRfc3339();
          const mem = this.sql.exec<{ status: string }>(`SELECT status FROM memory_entries WHERE id = ?`, row.memory_id).toArray()[0];
          const finalIndexStatus = mem?.status === "active" && row.operation === "upsert" ? "indexed" : "deleted";
          this.sql.exec(`UPDATE vector_sync_outbox SET status = 'completed', updated_at = ? WHERE id = ?`, nowIso, row.id);
          this.sql.exec(`UPDATE memory_entries SET index_status = ?, updated_at = ? WHERE id = ?`, finalIndexStatus, nowIso, row.memory_id);
        });
        continue;
      }

      try {
        if (row.operation === "delete") {
          await this.env.MEMORY_VECTORIZE.deleteByIds([row.memory_id]);
          this.ctx.storage.transactionSync(() => {
            const nowIso = nowRfc3339();
            this.sql.exec(`UPDATE vector_sync_outbox SET status = 'completed', updated_at = ? WHERE id = ?`, nowIso, row.id);
            this.sql.exec(`UPDATE memory_entries SET index_status = 'deleted', updated_at = ? WHERE id = ?`, nowIso, row.memory_id);
          });
        } else {
          const memData = this.ctx.storage.transactionSync(() => {
            return this.sql.exec<{ project_id: string | null; run_id: string | null; workstream: string; scope: string; status: string; title: string; summary_compact: string; mission_type: string; tool_used: string; sop_locked: number; quality_score: number }>(
              `SELECT project_id, run_id, workstream, scope, status, title, summary_compact, mission_type, tool_used, sop_locked, quality_score FROM memory_entries WHERE id = ? LIMIT 1`, row.memory_id
            ).toArray()[0];
          });

          if (!memData || memData.status !== "active") {
            await this.env.MEMORY_VECTORIZE.deleteByIds([row.memory_id]);
            this.ctx.storage.transactionSync(() => {
              const nowIso = nowRfc3339();
              this.sql.exec(`UPDATE vector_sync_outbox SET status = 'completed', updated_at = ? WHERE id = ?`, nowIso, row.id);
              this.sql.exec(`UPDATE memory_entries SET index_status = 'deleted', updated_at = ? WHERE id = ?`, nowIso, row.memory_id);
            });
            continue;
          }

          const aiRes = (await this.env.AI.run("@cf/baai/bge-m3", { text: [`${memData.title}\n${memData.summary_compact}`] })) as { data?: number[][] };
          const vec = aiRes.data?.[0];
          if (!vec) throw new Error("EMPTY_EMBEDDING");

          await this.env.MEMORY_VECTORIZE.upsert([{
            id: row.memory_id,
            values: vec,
            metadata: {
              project_id: memData.project_id ?? "__shared__",
              run_id: memData.run_id ?? "",
              workstream: memData.workstream || "general",
              scope: memData.scope,
              status: memData.status,
              mission_type: memData.mission_type || "general",
              tool_used: memData.tool_used || "native",
              sop_locked: Boolean(memData.sop_locked),
              quality_score: Number(memData.quality_score ?? 85.0),
            },
          }]);

          let needsDelete = false;
          this.ctx.storage.transactionSync(() => {
            const nowIso = nowRfc3339();
            const latest = this.sql.exec<{ status: string }>(`SELECT status FROM memory_entries WHERE id = ?`, row.memory_id).toArray()[0];
            if (!latest || latest.status !== "active") {
              needsDelete = true;
              this.sql.exec(`UPDATE vector_sync_outbox SET operation = 'delete', status = 'pending', next_retry_at = ?, updated_at = ? WHERE id = ?`, nowIso, nowIso, row.id);
            } else {
              this.sql.exec(`UPDATE vector_sync_outbox SET status = 'completed', updated_at = ? WHERE id = ?`, nowIso, row.id);
              this.sql.exec(`UPDATE memory_entries SET index_status = 'indexed', updated_at = ? WHERE id = ?`, nowIso, row.memory_id);
            }
          });
          if (needsDelete) {
            await this.env.MEMORY_VECTORIZE.deleteByIds([row.memory_id]);
            this.ctx.storage.transactionSync(() => {
              const nowIso = nowRfc3339();
              this.sql.exec(`UPDATE vector_sync_outbox SET status = 'completed', updated_at = ? WHERE id = ?`, nowIso, row.id);
              this.sql.exec(`UPDATE memory_entries SET index_status = 'deleted', updated_at = ? WHERE id = ?`, nowIso, row.memory_id);
            });
          }
        }
      } catch (err) {
        this.ctx.storage.transactionSync(() => {
          const nowIso = nowRfc3339();
          const nextAttempt = row.attempt_count + 1;
          const retryIso = addSecondsRfc3339(nowIso, Math.min(300, 5 * 2 ** nextAttempt));
          this.sql.exec(`UPDATE vector_sync_outbox SET attempt_count = ?, next_retry_at = ?, last_error = ?, updated_at = ? WHERE id = ?`, nextAttempt, retryIso, String(err).slice(0, 300), nowIso, row.id);
          this.recomputeNextAlarmSync();
        });
      }
    }
    // Outbox bisa saja sudah dikuras (pending -> completed/failed). Hitung ulang
    // alarm agar alarm sisa antrean yang sudah kosong tidak tertinggal dan
    // terpicu setelah tidak ada pekerjaan nyata.
    this.ctx.storage.transactionSync(() => {
      this.recomputeNextAlarmSync();
    });
    return { processed: dueRows.length };
  }

  async backfillVectorizeV2(operatorId: string, options: { batch_size?: number; cursor?: string | null } = {}): Promise<DoHttpResult> {
    const batchSize = Math.min(Math.max(1, options.batch_size ?? 25), 50);
    const afterId = options.cursor ?? "";
    const rows = this.ctx.storage.transactionSync(() => {
      return this.sql.exec<{ id: string; project_id: string | null; run_id: string | null; workstream: string | null; scope: string; status: string; title: string; summary_compact: string; mission_type: string | null; tool_used: string | null; sop_locked: number | null; quality_score: number | null }>(
        `SELECT id, project_id, run_id, workstream, scope, status, title, summary_compact, mission_type, tool_used, sop_locked, quality_score FROM memory_entries WHERE status = 'active' AND id > ? ORDER BY id ASC LIMIT ?`,
        afterId, batchSize
      ).toArray();
    });
    if (rows.length === 0) return { status: 200, body: { processed: 0, upserted: 0, next_cursor: null, done: true } };

    const nowIso = nowRfc3339();
    const upsertedIds: string[] = [];
    if (this.env.AI && this.env.MEMORY_VECTORIZE && this.env.VECTORIZE_INDEX_READY === "true") {
      const aiRes = (await this.env.AI.run("@cf/baai/bge-m3", { text: rows.map((r) => `${r.title}\n${r.summary_compact}`) })) as { data?: number[][] };
      const vectors = aiRes.data ?? [];
      const items: VectorizeVector[] = [];
      for (let i = 0; i < rows.length; i++) {
        const r = rows[i]!;
        const vec = vectors[i];
        if (!vec) continue;
        items.push({
          id: r.id, values: vec,
          metadata: {
            project_id: r.project_id ?? "__shared__", run_id: r.run_id ?? "",
            workstream: r.workstream || "general", scope: r.scope, status: r.status,
            mission_type: r.mission_type || "general", tool_used: r.tool_used || "legacy_v1",
            sop_locked: Boolean(r.sop_locked ?? 0), quality_score: Number(r.quality_score ?? 85.0),
          },
        });
      }
      if (items.length > 0) {
        await this.env.MEMORY_VECTORIZE.upsert(items);
        upsertedIds.push(...items.map((item) => item.id));
      }
    }
    const upserted = upsertedIds.length;

    // Hanya baris yang benar-benar ter-upsert dan masih active sesudah await
    // yang ditandai indexed. Index belum siap / upserted 0 tidak menandai apa pun.
    const revokedIds: string[] = [];
    this.ctx.storage.transactionSync(() => {
      for (const id of upsertedIds) {
        const current = this.sql
          .exec<{ status: string }>(`SELECT status FROM memory_entries WHERE id = ? LIMIT 1`, id)
          .toArray()[0];
        if (!current || current.status !== "active") {
          revokedIds.push(id);
          continue;
        }
        this.sql.exec(
          `UPDATE memory_entries SET mission_type = COALESCE(NULLIF(mission_type, ''), 'general'), tool_used = COALESCE(NULLIF(tool_used, ''), 'legacy_v1'), sop_locked = COALESCE(sop_locked, 0), quality_score = COALESCE(quality_score, 85.0), embedding_version = 'v2', index_status = 'indexed', updated_at = ? WHERE id = ? AND status = 'active'`,
          nowIso, id
        );
      }
      this.sql.exec(
        `INSERT INTO admin_audit_log (id, actor_id, action, target_id, detail_json, created_at) VALUES (?, ?, 'vectorize_v2_backfill', 'musehub-memory-v2', ?, ?)`,
        uid("aud"), operatorId, JSON.stringify({ batch_count: rows.length, upserted }), nowIso
      );
    });
    if (revokedIds.length > 0 && this.env.MEMORY_VECTORIZE) {
      await this.env.MEMORY_VECTORIZE.deleteByIds(revokedIds);
      this.ctx.storage.transactionSync(() => {
        for (const id of revokedIds) {
          this.sql.exec(
            `UPDATE memory_entries SET index_status = 'deleted', updated_at = ? WHERE id = ? AND status != 'active'`,
            nowIso, id
          );
        }
      });
    }

    const nextCursor = rows.length === batchSize ? rows[rows.length - 1]!.id : null;
    return { status: 200, body: { processed: rows.length, upserted, next_cursor: nextCursor, done: nextCursor === null } };
  }

}
