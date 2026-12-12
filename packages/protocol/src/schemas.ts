import { z } from "zod";
import {
  MEMORY_FEEDBACK_OUTCOMES,
  MEMORY_RELATION_TYPES,
  MEMORY_SCOPES,
  MEMORY_TYPES,
  NODE_ID_REGEX,
  ROLE_SLUG_REGEX,
  SIDE_EFFECT_RISKS,
} from "./enums.js";

export const CreateTaskSchema = z.object({
  project_id: z.string().min(1).max(128),
  parent_task_id: z.string().min(1).max(128).nullable().optional(),
  idempotency_key: z.string().min(1).max(128).optional(),
  target_role: z.string().regex(ROLE_SLUG_REGEX, 'Role must match ^[a-z0-9][a-z0-9_-]{1,31}$'),
  objective: z.string().min(1).max(16000),
  context: z.record(z.unknown()).optional().default({}),
  acceptance: z.array(z.string()).optional().default([]),
  constraints: z.array(z.string()).optional().default([]),
  output_limit_words: z.number().int().min(50).max(8000).optional().default(800),
  token_budget: z.number().int().min(0).max(500000).optional().default(0),
  lease_duration_secs: z.number().int().min(30).max(3600).optional().default(900),
  max_runtime_secs: z.number().int().min(60).max(86400).optional().default(3600),
  side_effect_risk: z.enum(SIDE_EFFECT_RISKS).optional().default("none"),
  priority: z.number().int().min(0).max(100).optional().default(50),
  allow_cache: z.boolean().optional().default(false),
  cache_ttl_secs: z.number().int().min(60).max(604800).optional().default(3600),
  available_at: z.string().optional(),
  deadline_at: z.string().optional(),
});

export const HeartbeatSchema = z.object({
  lease_token: z.string().min(1).optional(),
  fencing_token: z.number().int().positive(),
  extend_secs: z.number().int().min(30).max(3600).optional().default(900),
  progress_note: z.string().max(500).optional(),
});

export const CompleteTaskSchema = z.object({
  lease_token: z.string().min(1).optional(),
  fencing_token: z.number().int().positive(),
  actual_token_used: z.number().int().min(0).max(500000).optional().default(0),
  result: z.record(z.unknown()),
});

export const FailTaskSchema = z.object({
  lease_token: z.string().min(1).optional(),
  fencing_token: z.number().int().positive(),
  reason: z.string().min(1).max(2000),
  quota_cooldown: z.boolean().optional().default(false),
  cooldown_secs: z.number().int().min(10).max(86400).optional().default(1800),
  actual_token_used: z.number().int().min(0).max(500000).optional().default(0),
});

export const DecideApprovalSchema = z.object({
  decision: z.enum(["approve", "reject"]),
  note: z.string().max(1000).optional(),
});

export const RotateNodeKeySchema = z.object({
  release_active_lease: z.boolean().optional().default(false),
  skill_version: z.string().max(64).optional(),
  protocol_version: z.number().int().min(1).max(10).optional(),
});

export const CreateArtifactSchema = z.object({
  project_id: z.string().min(1),
  task_id: z.string().min(1),
  kind: z.string().min(1).max(64),
  title: z.string().min(1).max(256),
  version: z.number().int().min(1).max(1000).optional().default(1),
  mime_type: z.string().min(1).max(128),
  content_base64: z.string().min(1),
  summary: z.string().max(1000).optional().default(""),
  expires_at: z.string().optional(),
});

export const MemoryProposeSchema = z.object({
  project_id: z.string().min(1).nullable().optional(),
  workstream: z.string().min(1).max(128),
  scope: z.enum(MEMORY_SCOPES),
  memory_type: z.enum(MEMORY_TYPES),
  title: z.string().min(1).max(256),
  summary_compact: z.string().min(1).max(500),
  content: z.string().min(1).max(16000),
  source_task_id: z.string().min(1).nullable().optional(),
  source_artifact_id: z.string().min(1).nullable().optional(),
  confidence: z.number().min(0).max(1).optional().default(0.75),
  valid_until: z.string().nullable().optional(),
  revalidate_at: z.string().nullable().optional(),
});

export const MemoryPromoteSchema = z.object({
  scope: z.enum(MEMORY_SCOPES).optional(),
  valid_until: z.string().nullable().optional(),
  revalidate_at: z.string().nullable().optional(),
});

export const MemorySupersedeSchema = z.object({
  new_memory_id: z.string().min(1),
  reason: z.string().max(500).optional(),
});

export const MemoryFeedbackSchema = z.object({
  task_id: z.string().min(1),
  outcome: z.enum(MEMORY_FEEDBACK_OUTCOMES),
  note: z.string().max(500).optional().default(""),
});

export const MemoryRelationSchema = z.object({
  from_memory_id: z.string().min(1),
  to_memory_id: z.string().min(1),
  relation_type: z.enum(MEMORY_RELATION_TYPES),
});

export const MemorySearchSchema = z.object({
  project_id: z.string().min(1),
  query: z.string().min(1).max(1000),
  workstream: z.string().max(128).optional(),
  include_shared_skill: z.boolean().optional().default(true),
  top_k: z.number().int().min(1).max(20).optional().default(5),
  detail_level: z.enum(["compact", "full"]).optional().default("compact"),
});

export const CreateNodeSchema = z.object({
  node_id: z.string().regex(NODE_ID_REGEX, "node_id must match ^[A-Za-z0-9_-]{2,32}$"),
  role: z.string().regex(ROLE_SLUG_REGEX, "role must match ^[a-z0-9][a-z0-9_-]{1,31}$"),
  label: z.string().min(1).max(64).optional(),
  project_ids: z.array(z.string().min(1).max(128)).min(1).optional(),
  status: z.enum(["active", "online", "idle", "offline", "disabled"]).optional().default("active"),
});

export const UpdateNodeSchema = z
  .object({
    role: z.string().regex(ROLE_SLUG_REGEX, "role must match ^[a-z0-9][a-z0-9_-]{1,31}$").optional(),
    label: z.string().min(1).max(64).optional(),
    status: z.enum(["active", "online", "offline", "disabled", "cooldown"]).optional(),
    project_ids: z.array(z.string().min(1).max(128)).min(1).optional(),
  })
  .refine(
    (d) =>
      d.role !== undefined ||
      d.label !== undefined ||
      d.status !== undefined ||
      d.project_ids !== undefined,
    { message: "At least one field must be provided" }
  );

export const NodeHeartbeatSchema = z.object({
  protocol_version: z.number().int().min(1).max(10).optional(),
  skill_version: z.string().min(1).max(32).optional(),
  quota_state: z.enum(["ok", "low", "cooldown"]).optional(),
}).optional().default({});
