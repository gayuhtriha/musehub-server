import type { NodeRole } from "@musehub/protocol";

export interface Env {
  CONTROL_PLANE: DurableObjectNamespace;
  ARTIFACTS_R2?: R2Bucket;
  MEMORY_VECTORIZE?: VectorizeIndex;
  AI?: Ai;
  ARTIFACT_STORAGE_MODE?: string;
  MEMORY_SEARCH_MODE?: string;
  VECTORIZE_INDEX_READY?: string;
  MUSEHUB_BOOTSTRAP_TOKEN?: string;
  MUSEHUB_ARTIFACT_SIGNING_SECRET?: string;
  MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV?: string;
  GIT_COMMIT?: string;
  BUILD_ID?: string;
  COMPATIBILITY_DATE?: string;
}

export type AuthPrincipal =
  | {
      kind: "node";
      nodeId: string;
      role: NodeRole;
      prefix: string;
      disabled?: boolean;
    }
  | {
      kind: "operator";
      operatorId: string;
      prefix: string;
    };

export interface RoutineMetricDelta {
  claim_empty: number;
  claim_busy: number;
  claim_hit: number;
  heartbeat: number;
}
