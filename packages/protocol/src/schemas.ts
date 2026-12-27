import { z } from "zod";
import {
  EXECUTION_METHODS,
  MEMORY_FEEDBACK_OUTCOMES,
  MEMORY_RELATION_TYPES,
  MEMORY_SCOPES,
  MEMORY_TYPES,
  NODE_ID_REGEX,
  NODE_MESSAGE_KINDS,
  NODE_MESSAGE_STATES,
  NODE_DECISION_VALUES,
  PROPOSAL_TYPES,
  QA_DECISIONS,
  ROLE_SLUG_REGEX,
  SIDE_EFFECT_RISKS,
  WORKLOAD_MODES,
  WAKE_MODES,
} from "./enums.js";

export const IdSlug = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$/, "Must match ^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$");

export const CreateTaskSchema = z.object({
  project_id: z.string().min(1).max(128),
  mission_id: z.string().min(1).max(128).nullable().optional(),
  run_id: IdSlug.nullable().optional(),
  parent_task_id: z.string().min(1).max(128).nullable().optional(),
  idempotency_key: z.string().min(1).max(128).optional(),
  target_role: z.string().regex(ROLE_SLUG_REGEX, 'Role must match ^[a-z0-9][a-z0-9_-]{1,31}$'),
  objective: z.string().min(1).max(16000),
  context: z.record(z.unknown()).optional().default({}),
  acceptance: z.array(z.string()).optional().default([]),
  constraints: z.array(z.string()).optional().default([]),
  output_limit_words: z.number().int().min(50).max(8000).optional().default(800),
  token_budget: z.number().int().min(0).max(500000).optional().default(0),
  max_token_budget: z.number().int().min(0).max(500000).optional(),
  lease_duration_secs: z.number().int().min(30).max(3600).optional().default(900),
  max_runtime_secs: z.number().int().min(60).max(86400).optional().default(3600),
  timeout_secs: z.number().int().min(1).max(86400).optional(),
  max_revisions: z.number().int().min(0).max(20).optional().default(3),
  side_effect_risk: z.enum(SIDE_EFFECT_RISKS).optional().default("none"),
  priority: z.number().int().min(0).max(100).optional().default(50),
  allow_cache: z.boolean().optional().default(false),
  cache_ttl_secs: z.number().int().min(60).max(604800).optional().default(3600),
  available_at: z.string().optional(),
  deadline_at: z.string().optional(),
  depends_on: z.array(
    z.union([
      z.string().min(1).max(128),
      z.object({
        task_id: z.string().min(1).max(128),
        condition: z.enum(["completed", "approved"]).optional(),
        require_qa_approval: z.boolean().optional(),
      }),
    ])
  ).max(50).optional().default([]),
  required_skills: z.array(z.string().min(1).max(64)).max(32).optional().default([]),
  execution_method: z.enum(EXECUTION_METHODS).optional().default("NATIVE"),
  fallback_method: z.enum(EXECUTION_METHODS).nullable().optional(),
  fallback_config: z.record(z.unknown()).optional().default({}),
  is_pilot: z.boolean().optional().default(false),
});

export const HeartbeatSchema = z.object({
  lease_token: z.string().min(1).optional(),
  fencing_token: z.number().int().positive(),
  extend_secs: z.number().int().min(30).max(3600).optional().default(900),
  progress_note: z.string().max(500).optional(),
  phase: z.enum(["in_progress", "rendering", "uploading_r2", "verifying_sha256", "finalizing"]).optional(),
  progress_pct: z.number().int().min(0).max(100).optional(),
});

export const CompleteTaskSchema = z.object({
  lease_token: z.string().min(1).optional(),
  fencing_token: z.number().int().positive(),
  actual_token_used: z.number().int().min(0).max(500000).optional().default(0),
  result: z.record(z.unknown()),
});

export const QaResultSchema = z.object({
  decision: z.enum(QA_DECISIONS),
  quality_score: z.number().min(0).max(100),
  min_quality_threshold: z.number().min(0).max(100).optional(),
  reviewed_task_id: z.string().min(1).max(128).optional(),
  target_task_id: z.string().min(1).max(128).optional(),
  rubric: z.record(z.unknown()).optional(),
  notes: z.string().max(2000).optional(),
  summary: z.string().max(2000).optional(),
  sample_artifact_id: z.string().min(1).max(128).nullable().optional(),
}).passthrough();

export const FailTaskSchema = z.object({
  lease_token: z.string().min(1).optional(),
  fencing_token: z.number().int().positive(),
  reason: z.string().min(1).max(2000),
  quota_cooldown: z.boolean().optional().default(false),
  cooldown_secs: z.number().int().min(10).max(86400).optional().default(1800),
  actual_token_used: z.number().int().min(0).max(500000).optional().default(0),
});

export const QaReviewTaskSchema = z.object({
  decision: z.enum(QA_DECISIONS),
  quality_score: z.number().min(0).max(100),
  min_quality_threshold: z.number().min(0).max(100).optional().default(80.0),
  rubric: z.record(z.unknown()).optional().default({}),
  notes: z.string().max(2000).optional().default(""),
  sample_artifact_id: z.string().min(1).max(128).nullable().optional(),
});

export const CancelTaskSchema = z.object({
  reason: z.string().max(1000).optional().default("Cancelled by operator"),
  release_node_lease: z.boolean().optional().default(true),
  status: z.enum(["cancelled", "superseded"]).optional().default("cancelled"),
  superseded_by_task_id: z.string().min(1).max(128).nullable().optional(),
});

export const BatchTaskStatusSchema = z.object({
  task_ids: z.array(z.string().min(1).max(128)).min(1).max(50),
  run_id: IdSlug.optional(),
  include_artifacts: z.boolean().optional().default(false),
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
  run_id: IdSlug.nullable().optional(),
  kind: z.string().min(1).max(64),
  title: z.string().min(1).max(256),
  version: z.number().int().min(1).max(1000).optional().default(1),
  mime_type: z.string().min(1).max(128),
  content_base64: z.string().min(1),
  sha256: z.string().regex(/^[a-fA-F0-9]{64}$/, "sha256 must be 64 hex chars").optional(),
  size_bytes: z.number().int().min(0).max(524288000).optional(),
  summary: z.string().max(1000).optional().default(""),
  expires_at: z.string().optional(),
});

export const ArtifactUploadUrlSchema = z.object({
  project_id: z.string().min(1).max(128),
  task_id: z.string().min(1).max(128).nullable().optional(),
  mission_id: z.string().min(1).max(128).nullable().optional(),
  run_id: IdSlug.nullable().optional(),
  target_type: z.enum(["artifact", "input"]).optional().default("artifact"),
  kind: z.string().min(1).max(64).optional().default("report"),
  title: z.string().min(1).max(256),
  version: z.number().int().min(1).max(1000).optional().default(1),
  mime_type: z.string().min(1).max(128),
  size_bytes: z.number().int().positive().max(524288000).optional(),
  summary: z.string().max(1000).optional().default(""),
  expires_at: z.string().optional(),
});

export const ArtifactConfirmSchema = z.object({
  artifact_id: z.string().min(1).max(128).optional(),
  input_id: z.string().min(1).max(128).optional(),
  sha256: z.string().regex(/^[a-f0-9]{64}$/i, "sha256 must be 64 hex chars"),
  size_bytes: z.number().int().min(0).max(524288000).optional(),
}).refine((d) => Boolean(d.artifact_id || d.input_id), {
  message: "Either artifact_id or input_id is required",
});

export const CreateMissionSchema = z.object({
  project_id: z.string().min(1).max(128),
  run_id: IdSlug.nullable().optional(),
  title: z.string().min(1).max(256),
  objective: z.string().min(1).max(16000),
  mission_type: z.string().min(1).max(64).optional().default("general"),
  token_budget_total: z.number().int().min(0).max(5000000).optional().default(0),
});

export const CreateMissionInputSchema = z.object({
  task_id: z.string().min(1).max(128).nullable().optional(),
  source_type: z.enum(["DIRECT_UPLOAD", "GOOGLE_DRIVE"]),
  kind: z.enum(["pdf", "image", "video", "document", "gdrive_file", "gdrive_folder"]),
  title: z.string().min(1).max(256),
  mime_type: z.string().min(1).max(128).optional().default("application/octet-stream"),
  content_base64: z.string().min(1).optional(),
  sha256: z.string().regex(/^[a-fA-F0-9]{64}$/, "sha256 must be 64 hex chars").optional(),
  size_bytes: z.number().int().min(0).max(524288000).optional(),
  drive_url: z.string().url().max(2048).optional(),
  drive_file_id: z.string().max(256).optional(),
  extraction_metadata: z.record(z.unknown()).optional().default({}),
});

export const UpdateInputExtractionSchema = z.object({
  extraction_status: z.enum(["pending", "ready", "failed"]),
  extraction_metadata: z.record(z.unknown()).optional().default({}),
});

export const UpdateClusterWorkloadSchema = z.object({
  workload_mode: z.enum(WORKLOAD_MODES),
  heartbeat_ttl_secs: z.number().int().min(60).max(3600).optional(),
  stale_ttl_secs: z.number().int().min(120).max(7200).optional(),
  elastic_scale_down: z.boolean().optional(),
  heavy_queue_threshold: z.number().int().min(1).max(100).optional(),
  reason: z.string().max(500).optional().default(""),
});

export const CreateOptimizationProposalSchema = z.object({
  project_id: z.string().min(1).max(128),
  mission_id: z.string().min(1).max(128).nullable().optional(),
  proposal_type: z.enum(PROPOSAL_TYPES),
  title: z.string().min(1).max(256),
  sop_target_key: z.string().min(1).max(128),
  summary: z.string().min(1).max(4000),
  efficiency_delta: z.object({
    token_saved: z.number().int().optional(),
    token_saved_pct: z.number().optional(),
    time_saved_secs: z.number().int().optional(),
    steps_removed: z.number().int().optional(),
  }).passthrough().optional().default({}),
  quality_delta: z.number().min(-100).max(100),
  quality_notes: z.string().max(2000).optional().default(""),
  before_artifact_id: z.string().min(1).max(128),
  after_artifact_id: z.string().min(1).max(128),
});

export const QaVerifyProposalSchema = z.object({
  qa_verification_status: z.enum(["VERIFIED_NO_REGRESSION", "QA_REJECTED"]),
  before_score: z.number().min(0).max(100).optional(),
  after_score: z.number().min(0).max(100).optional(),
  notes: z.string().max(2000).optional().default(""),
});

export const DecideOptimizationProposalSchema = z.object({
  decision: z.enum(["APPROVE", "REJECT", "REQUEST_REVISION"]),
  note: z.string().max(1000).optional().default(""),
});

export const MemoryProposeSchema = z.object({
  project_id: z.string().min(1).nullable().optional(),
  run_id: IdSlug.nullable().optional(),
  workstream: z.string().min(1).max(128),
  scope: z.enum(MEMORY_SCOPES),
  memory_type: z.enum(MEMORY_TYPES),
  title: z.string().min(1).max(256),
  summary_compact: z.string().min(1).max(500),
  content: z.string().min(1).max(16000),
  source_task_id: z.string().min(1).nullable().optional(),
  source_artifact_id: z.string().min(1).nullable().optional(),
  confidence: z.number().min(0).max(1).optional().default(0.75),
  mission_type: z.string().min(1).max(64).optional().default("general"),
  tool_used: z.string().min(1).max(64).optional().default("native"),
  sop_locked: z.boolean().optional().default(false),
  quality_score: z.number().min(0).max(100).optional().default(85.0),
  valid_until: z.string().nullable().optional(),
  revalidate_at: z.string().nullable().optional(),
});

export const MemoryPromoteSchema = z.object({
  scope: z.enum(MEMORY_SCOPES).optional(),
  valid_until: z.string().nullable().optional(),
  revalidate_at: z.string().nullable().optional(),
  sop_locked: z.boolean().optional(),
  quality_score: z.number().min(0).max(100).optional(),
  approval_note: z.string().min(1).max(500).optional(),
});

export const MemorySupersedeSchema = z.object({
  new_memory_id: z.string().min(1),
  reason: z.string().max(500).optional(),
  approval_note: z.string().min(1).max(500).optional(),
});

export const MemoryRevokeSchema = z.object({
  approval_note: z.string().min(1).max(500).optional(),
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

export const MemorySearchFiltersSchema = z.object({
  run_id: IdSlug.optional(),
  mission_type: z.string().min(1).max(64).optional(),
  tool_used: z.string().min(1).max(64).optional(),
  status: z.string().min(1).max(32).optional(),
  sop_locked: z.boolean().optional(),
  min_quality_score: z.number().min(0).max(100).optional(),
}).strict();

export const MemorySearchSchema = z.object({
  project_id: z.string().min(1).optional(),
  query: z.string().min(1).max(1000),
  workstream: z.string().max(128).optional(),
  // Tanpa default di schema: server memutuskan fail-closed. Bila filter
  // workstream/run_id aktif dan field ini absen, shared_skill TIDAK ikut.
  // Helper v5.7.0 selalu mengirim field ini eksplisit, jadi kompatibel mundur.
  include_shared_skill: z.boolean().optional(),
  top_k: z.number().int().min(1).max(20).optional().default(5),
  detail_level: z.enum(["compact", "full"]).optional().default("compact"),
  filters: MemorySearchFiltersSchema.optional(),
}).strict();

export const CreateNodeSchema = z.object({
  node_id: z.string().regex(NODE_ID_REGEX, "node_id must match ^[A-Za-z0-9_-]{2,32}$"),
  role: z.string().regex(ROLE_SLUG_REGEX, "role must match ^[a-z0-9][a-z0-9_-]{1,31}$"),
  label: z.string().min(1).max(64).optional(),
  project_ids: z.array(z.string().min(1).max(128)).min(1).optional(),
  status: z.enum(["active", "online", "idle", "offline", "disabled"]).optional().default("active"),
  skills: z.array(z.string().min(1).max(64)).max(32).optional().default([]),
  capabilities: z.record(z.unknown()).optional().default({}),
  elastic_only: z.boolean().optional().default(false),
});

export const UpdateNodeSchema = z
  .object({
    role: z.string().regex(ROLE_SLUG_REGEX, "role must match ^[a-z0-9][a-z0-9_-]{1,31}$").optional(),
    label: z.string().min(1).max(64).optional(),
    status: z.enum(["active", "online", "offline", "disabled", "cooldown"]).optional(),
    project_ids: z.array(z.string().min(1).max(128)).min(1).optional(),
    skills: z.array(z.string().min(1).max(64)).max(32).optional(),
    capabilities: z.record(z.unknown()).optional(),
    elastic_only: z.boolean().optional(),
  })
  .refine(
    (d) =>
      d.role !== undefined ||
      d.label !== undefined ||
      d.status !== undefined ||
      d.project_ids !== undefined ||
      d.skills !== undefined ||
      d.capabilities !== undefined ||
      d.elastic_only !== undefined,
    { message: "At least one field must be provided" }
  );

export const NodeHeartbeatSchema = z.object({
  protocol_version: z.number().int().min(1).max(10).optional(),
  skill_version: z.string().min(1).max(32).optional(),
  quota_state: z.enum(["ok", "low", "cooldown"]).optional(),
  skills: z.array(z.string().min(1).max(64)).max(32).optional(),
  capabilities: z.record(z.unknown()).optional(),
  helper_version: z.string().min(1).max(64).optional(),
  helper_sha256: z.string().regex(/^[a-f0-9]{64}$/i).optional(),
}).optional().default({});

export const SeedMvpSchema = z.object({
  project_token_budget: z.number().int().min(0).max(100_000_000).optional(),
}).strict();

const NodeMailboxId = z.string().regex(/^(@operator|[A-Za-z0-9_-]{2,32})$/, "to_node must be @operator or a node id");

export const SendNodeMessageSchema = z
  .object({
    project_id: z.string().min(1).max(128),
    workstream_id: z.string().min(1).max(128).optional(),
    to_node: NodeMailboxId.optional(),
    kind: z.enum(NODE_MESSAGE_KINDS),
    thread_id: IdSlug.optional(),
    reply_to_id: IdSlug.optional(),
    mission_id: z.string().min(1).max(128).nullable().optional(),
    task_id: z.string().min(1).max(128).nullable().optional(),
    idempotency_key: IdSlug,
    summary: z.string().min(1).max(500),
    payload: z.record(z.unknown()).optional().default({}),
    artifact_refs: z
      .array(
        z
          .object({
            artifact_id: z.string().min(1).max(128),
            sha256: z.string().regex(/^[a-fA-F0-9]{64}$/, "sha256 must be 64 hex chars"),
          })
          .strict()
      )
      .max(10)
      .optional()
      .default([]),
  })
  .strict()
  .superRefine((d, ctx) => {
    if (d.kind === "DECISION") {
      if (!d.reply_to_id) {
        ctx.addIssue({ code: z.ZodIssueCode.custom, path: ["reply_to_id"], message: "reply_to_id wajib untuk DECISION" });
      }
      const dec = (d.payload as Record<string, unknown>).decision;
      if (typeof dec !== "string" || !(NODE_DECISION_VALUES as readonly string[]).includes(dec)) {
        ctx.addIssue({ code: z.ZodIssueCode.custom, path: ["payload", "decision"], message: "payload.decision wajib: approve | reject | answer" });
      }
    } else if (!d.to_node) {
      ctx.addIssue({ code: z.ZodIssueCode.custom, path: ["to_node"], message: "to_node wajib" });
    }
  });
export type SendNodeMessageInput = z.infer<typeof SendNodeMessageSchema>;

export const AckNodeMessageSchema = z.object({}).strict();

export const RevokeNodeMessageSchema = z
  .object({ reason: z.string().min(1).max(500) })
  .strict();

export const NodeInboxQuerySchema = z
  .object({
    state: z.enum(NODE_MESSAGE_STATES).optional(),
    kind: z.enum(NODE_MESSAGE_KINDS).optional(),
    limit: z.coerce.number().int().min(1).max(100).optional().default(50),
    cursor: z.string().min(1).max(256).optional(),
    node_id: NodeMailboxId.optional(),
  })
  .strict();

export const WakeProbeQuerySchema = z
  .object({
    wake_mode: z.enum(WAKE_MODES).optional(),
    origin_surface: z.string().regex(/^[a-z0-9][a-z0-9_.-]{0,31}$/).optional(),
    scope: z.enum(["node", "role"]).optional(),
  })
  .strict();

export const ClaimTaskSchema = z
  .object({
    task_id: z.string().min(1).max(128),
    expected_context_hash: z.string().regex(/^[a-fA-F0-9]{64}$/, "expected_context_hash must be 64 hex chars"),
  })
  .strict();
