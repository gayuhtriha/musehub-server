export const TASK_EVENT_TYPES = [
  "created",
  "claim_hit",
  "approval_decided",
  "completed",
  "failed",
  "timeout",
  "quota_cooldown",
  "lease_expired",
  "failover",
  "dead_letter",
  "waiting_approval",
  "approval_expired",
  "policy_blocked",
  "budget_exceeded",
  "qa_reviewed",
  "dag_unblocked",
  "cancelled",
  "superseded",
] as const;

export type TaskEventType = (typeof TASK_EVENT_TYPES)[number];

const ACTIONABLE_SET = new Set<TaskEventType>([
  "waiting_approval",
  "approval_decided",
  "approval_expired",
  "failed",
  "timeout",
  "quota_cooldown",
  "lease_expired",
  "failover",
  "dead_letter",
  "policy_blocked",
  "budget_exceeded",
  "completed",
  "qa_reviewed",
  "dag_unblocked",
  "cancelled",
  "superseded",
]);

export function isActionableTaskEvent(type: string): type is TaskEventType {
  return ACTIONABLE_SET.has(type as TaskEventType);
}

export const NODE_ROLES = [
  "planner",
  "research",
  "architecture",
  "qa",
  "failover",
] as const;
export type NodeRole = string;
export const ROLE_SLUG_REGEX = /^[a-z0-9][a-z0-9_-]{1,31}$/;
export const NODE_ID_REGEX = /^[A-Za-z0-9_-]{2,32}$/;

export const NODE_STATUSES = [
  "online",
  "idle",
  "busy",
  "cooldown",
  "offline",
  "disabled",
] as const;
export type NodeStatus = (typeof NODE_STATUSES)[number];

export const TASK_STATUSES = [
  "blocked",
  "queued",
  "accepted",
  "running",
  "waiting_approval",
  "completed",
  "approved",
  "failed",
  "timeout",
  "quota_cooldown",
  "dead_letter",
  "cancelled",
  "superseded",
] as const;
export type TaskStatus = (typeof TASK_STATUSES)[number];

export const EXECUTION_METHODS = [
  "NATIVE",
  "EXTERNAL_API",
  "BROWSER_AUTOMATION",
  "LOCAL_RENDER",
] as const;
export type ExecutionMethod = (typeof EXECUTION_METHODS)[number];

export const WORKLOAD_MODES = ["HEAVY_DISCOVERY", "LIGHT_ROUTINE"] as const;
export type WorkloadMode = (typeof WORKLOAD_MODES)[number];

export const QA_DECISIONS = ["APPROVED", "REJECTED", "REVISION_REQUESTED"] as const;
export type QaDecision = (typeof QA_DECISIONS)[number];

export const PROPOSAL_TYPES = [
  "EFFICIENCY_GAIN",
  "QUALITY_UPGRADE",
  "HYBRID_OPTIMIZATION",
] as const;
export type ProposalType = (typeof PROPOSAL_TYPES)[number];

export const QA_VERIFICATION_STATUSES = [
  "PENDING_QA",
  "VERIFIED_NO_REGRESSION",
  "QA_REJECTED",
] as const;
export type QaVerificationStatus = (typeof QA_VERIFICATION_STATUSES)[number];

export const SIDE_EFFECT_RISKS = [
  "none",
  "external_read",
  "external_write",
  "irreversible",
] as const;
export type SideEffectRisk = (typeof SIDE_EFFECT_RISKS)[number];

export const MEMORY_SCOPES = ["project", "shared_skill"] as const;
export type MemoryScope = (typeof MEMORY_SCOPES)[number];

export const MEMORY_TYPES = [
  "decision",
  "fact",
  "lesson_learned",
  "skill",
  "preference",
  "constraint",
  "failure",
  "open_question",
] as const;
export type MemoryType = (typeof MEMORY_TYPES)[number];

export const MEMORY_STATUSES = [
  "candidate",
  "active",
  "superseded",
  "expired",
  "revoked",
] as const;
export type MemoryStatus = (typeof MEMORY_STATUSES)[number];

export const MEMORY_RELATION_TYPES = [
  "supports",
  "contradicts",
  "supersedes",
  "derived_from",
  "applies_to",
] as const;
export type MemoryRelationType = (typeof MEMORY_RELATION_TYPES)[number];

export const MEMORY_FEEDBACK_OUTCOMES = [
  "helped_task",
  "unused",
  "rejected_qa",
  "caused_error",
] as const;
export type MemoryFeedbackOutcome = (typeof MEMORY_FEEDBACK_OUTCOMES)[number];

export const NODE_MESSAGE_KINDS = [
  "PROGRESS",
  "ASSIGN",
  "APPROVAL_REQ",
  "QUESTION",
  "DECISION",
  "HANDOFF_DONE",
  "FAILED",
] as const;
export type NodeMessageKind = (typeof NODE_MESSAGE_KINDS)[number];

export const NODE_MESSAGE_STATES = ["pending", "acked", "revoked"] as const;
export type NodeMessageState = (typeof NODE_MESSAGE_STATES)[number];

export const NODE_DECISION_VALUES = ["approve", "reject", "answer"] as const;
export type NodeDecisionValue = (typeof NODE_DECISION_VALUES)[number];

export const WAKE_MODES = ["hook", "cron", "manual"] as const;
export type WakeMode = (typeof WAKE_MODES)[number];

export const OPERATOR_MAILBOX = "@operator";
export const NODE_MESSAGE_MAX_PAYLOAD_BYTES = 4096;
export const NODE_MESSAGE_MAX_AUTO_TURNS = 3;
export const NODE_MESSAGE_ACKED_TTL_SECS = 14 * 86400;
