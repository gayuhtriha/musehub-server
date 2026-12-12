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
  "queued",
  "accepted",
  "running",
  "waiting_approval",
  "completed",
  "failed",
  "timeout",
  "quota_cooldown",
  "dead_letter",
  "cancelled",
] as const;
export type TaskStatus = (typeof TASK_STATUSES)[number];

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
