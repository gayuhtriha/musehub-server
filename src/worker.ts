import { Hono, type Context } from "hono";
import type { ZodTypeAny, z } from "zod";
import {
  ArtifactConfirmSchema,
  ArtifactUploadUrlSchema,
  BatchTaskStatusSchema,
  CancelTaskSchema,
  CompleteTaskSchema,
  CreateArtifactSchema,
  CreateMissionInputSchema,
  CreateMissionSchema,
  CreateNodeSchema,
  CreateOptimizationProposalSchema,
  CreateTaskSchema,
  DecideApprovalSchema,
  DecideOptimizationProposalSchema,
  FailTaskSchema,
  HeartbeatSchema,
  NodeHeartbeatSchema,
  MemoryFeedbackSchema,
  MemoryPromoteSchema,
  MemoryProposeSchema,
  MemoryRelationSchema,
  MemorySearchSchema,
  MemorySupersedeSchema,
  MemoryRevokeSchema,
  QaReviewTaskSchema,
  SeedMvpSchema,
  QaVerifyProposalSchema,
  RotateNodeKeySchema,
  UpdateClusterWorkloadSchema,
  UpdateInputExtractionSchema,
  UpdateNodeSchema,
  AckNodeMessageSchema,
  NodeInboxQuerySchema,
  RevokeNodeMessageSchema,
  SendNodeMessageSchema,
  WakeProbeQuerySchema,
  ClaimTaskSchema,
  NODE_MESSAGE_MAX_PAYLOAD_BYTES,
  canonicalContextHash,
  canonicalResultHash,
  guardSecretFields,
  inspectPayloadForSecrets,
  sha256Hex,
  signArtifactHmac,
  verifyArtifactHmac,
} from "../packages/protocol/src/index.js";
import { ControlPlaneDO } from "./do/ControlPlaneDO.js";
import { uid } from "./do/dbHelpers.js";
import { base64ToUint8Array, constantTimeEqual } from "./crypto.js";
import { SERVER_VERSION } from "./version.js";
import type { AuthPrincipal, Env } from "./types.js";

const PHASE0_MAX_ARTIFACT_BYTES = 2 * 1024 * 1024; // 2 MB
const R2_MAX_ARTIFACT_BYTES = 10 * 1024 * 1024; // 10 MB

const PHASE0_ALLOWED_MIMES = new Set([
  "text/markdown",
  "text/plain",
  "application/json",
  "text/csv",
]);

const R2_ALLOWED_MIMES = new Set([
  ...PHASE0_ALLOWED_MIMES,
  "application/pdf",
  "image/png",
  "image/jpeg",
  "image/webp",
  "video/mp4",
  "video/webm",
  "application/octet-stream",
]);

const FORBIDDEN_QUERY_PARAMS = new Set([
  "lease_token",
  "api_key",
  "token",
  "authorization",
]);

const DEFAULT_MAX_BODY_BYTES = 128 * 1024; // 128 KB
const ARTIFACT_MAX_RAW_JSON_BYTES = 15 * 1024 * 1024; // 15 MB for 10 MB base64 + JSON overhead

// In-memory failed-auth rate limiter (per isolate, resets after 60s)
const RATE_LIMIT_WINDOW_MS = 60_000;
const RATE_LIMIT_MAX_FAILURES = 10;
const failedAuthBuckets = new Map<string, { count: number; resetAt: number }>();

function checkRateLimit(keys: string[]): { limited: boolean; retryAfterSecs: number } {
  const now = Date.now();
  for (const key of keys) {
    const entry = failedAuthBuckets.get(key);
    if (!entry) continue;
    if (now >= entry.resetAt) {
      failedAuthBuckets.delete(key);
      continue;
    }
    if (entry.count >= RATE_LIMIT_MAX_FAILURES) {
      const retryAfterSecs = Math.max(1, Math.ceil((entry.resetAt - now) / 1000));
      return { limited: true, retryAfterSecs };
    }
  }
  return { limited: false, retryAfterSecs: 0 };
}

function recordAuthFailure(keys: string[]): void {
  const now = Date.now();
  for (const key of keys) {
    const existing = failedAuthBuckets.get(key);
    if (!existing || now >= existing.resetAt) {
      failedAuthBuckets.set(key, { count: 1, resetAt: now + RATE_LIMIT_WINDOW_MS });
    } else {
      existing.count += 1;
    }
  }
}

export function clearRateLimitBucketsForTest(): void {
  failedAuthBuckets.clear();
  seedFailureBuckets.clear();
}

// Rate limit khusus kegagalan bootstrap seed-mvp (per IP, jendela 60 detik).
const SEED_RATE_LIMIT_MAX_FAILURES = 10;
const seedFailureBuckets = new Map<string, { count: number; resetAt: number }>();

function checkSeedRateLimit(ip: string): { limited: boolean; retryAfterSecs: number } {
  const entry = seedFailureBuckets.get(ip);
  if (!entry) return { limited: false, retryAfterSecs: 0 };
  const now = Date.now();
  if (now >= entry.resetAt) {
    seedFailureBuckets.delete(ip);
    return { limited: false, retryAfterSecs: 0 };
  }
  if (entry.count >= SEED_RATE_LIMIT_MAX_FAILURES) {
    return { limited: true, retryAfterSecs: Math.max(1, Math.ceil((entry.resetAt - now) / 1000)) };
  }
  return { limited: false, retryAfterSecs: 0 };
}

function recordSeedFailure(ip: string): void {
  const now = Date.now();
  const existing = seedFailureBuckets.get(ip);
  if (!existing || now >= existing.resetAt) {
    seedFailureBuckets.set(ip, { count: 1, resetAt: now + RATE_LIMIT_WINDOW_MS });
  } else {
    existing.count += 1;
  }
}

function getClientIp(c: Context<{ Bindings: Env; Variables: AppVariables }>): string {
  return (
    c.req.header("cf-connecting-ip") ??
    c.req.header("x-forwarded-for")?.split(",")[0]?.trim() ??
    "127.0.0.1"
  );
}

function extractApiKey(c: Context<{ Bindings: Env; Variables: AppVariables }>): string | null {
  const auth = c.req.header("authorization");
  if (auth) {
    const match = /^Bearer\s+(.+)$/i.exec(auth.trim());
    if (match && match[1]) return match[1].trim();
  }
  const xApiKey = c.req.header("x-api-key");
  if (xApiKey && xApiKey.trim().length > 0) return xApiKey.trim();
  return null;
}

function extractApiKeyPrefix(apiKey: string | null): string | null {
  if (!apiKey) return null;
  if (apiKey.startsWith("mh_n_") || apiKey.startsWith("mh_op_")) {
    return apiKey.slice(0, 14);
  }
  return null;
}

function getControlPlaneStub(env: Env): ControlPlaneDO {
  const id = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
  return env.CONTROL_PLANE.get(id) as unknown as ControlPlaneDO;
}

function getCapabilities(env: Env) {
  const artifactMode = env.ARTIFACT_STORAGE_MODE === "r2" ? "r2" : "phase0_do";
  const memoryMode = env.MEMORY_SEARCH_MODE === "vectorize" ? "vectorize" : "fts5";
  const vectorizeReady = env.VECTORIZE_INDEX_READY === "true";
  const maxBytes = artifactMode === "r2" ? R2_MAX_ARTIFACT_BYTES : PHASE0_MAX_ARTIFACT_BYTES;
  const allowedMimes =
    artifactMode === "r2"
      ? Array.from(R2_ALLOWED_MIMES)
      : Array.from(PHASE0_ALLOWED_MIMES);
  return {
    artifact_storage_mode: artifactMode,
    memory_search_mode: memoryMode,
    vectorize_index_ready: vectorizeReady,
    max_artifact_bytes: maxBytes,
    allowed_artifact_mimes: allowedMimes,
  };
}

function extractLeaseToken(
  c: Context<{ Bindings: Env; Variables: AppVariables }>,
  bodyLeaseToken?: string
): string | null {
  const headerToken = c.req.header("x-lease-token");
  if (headerToken && headerToken.trim().length > 0) {
    return headerToken.trim();
  }
  if (bodyLeaseToken && bodyLeaseToken.trim().length > 0) {
    return bodyLeaseToken.trim();
  }
  return null;
}

type AppVariables = {
  principal: AuthPrincipal;
  rawBody: string;
};

const app = new Hono<{ Bindings: Env; Variables: AppVariables }>();

app.onError((err, c) => {
  // Detail internal hanya ke log server, tidak pernah ke respons klien.
  console.error("INTERNAL_ERROR", err instanceof Error ? err.stack ?? err.message : String(err));
  return c.json({ error: "INTERNAL_ERROR", message: "Terjadi kesalahan internal." }, 500);
});

// 1. Query-string secret guard
app.use("*", async (c, next) => {
  const url = new URL(c.req.url);
  for (const key of url.searchParams.keys()) {
    if (FORBIDDEN_QUERY_PARAMS.has(key.toLowerCase())) {
      return c.json({ error: "SECRET_IN_QUERY_STRING", param: key }, 400);
    }
  }
  await next();
});

// 2. Request body size guard
app.use("*", async (c, next) => {
  const method = c.req.method.toUpperCase();
  if (method === "POST" || method === "PUT" || method === "PATCH") {
    const path = new URL(c.req.url).pathname;
    if (
      method === "PUT" &&
      (/^\/v1\/artifacts\/[^/]+\/upload$/.test(path) || /^\/v1\/inputs\/[^/]+\/upload$/.test(path))
    ) {
      const clHeader = c.req.header("content-length");
      if (clHeader) {
        const cl = Number(clHeader);
        if (Number.isFinite(cl) && cl > R2_MAX_ARTIFACT_BYTES) {
          return c.json({ error: "PAYLOAD_TOO_LARGE", max_bytes: R2_MAX_ARTIFACT_BYTES }, 413);
        }
      }
      await next();
      return;
    }
    const isLargeJson =
      path === "/v1/artifacts" || /^\/v1\/missions\/[^/]+\/inputs$/.test(path);
    const maxBytes = isLargeJson ? ARTIFACT_MAX_RAW_JSON_BYTES : DEFAULT_MAX_BODY_BYTES;

    const clHeader = c.req.header("content-length");
    if (clHeader) {
      const cl = Number(clHeader);
      if (Number.isFinite(cl) && cl > maxBytes) {
        return c.json({ error: "PAYLOAD_TOO_LARGE", max_bytes: maxBytes }, 413);
      }
    }

    const raw = await c.req.text();
    const byteLen = new TextEncoder().encode(raw).length;
    if (byteLen > maxBytes) {
      return c.json({ error: "PAYLOAD_TOO_LARGE", max_bytes: maxBytes }, 413);
    }
    c.set("rawBody", raw);
  }
  await next();
});

function parseJsonBody<S extends ZodTypeAny>(
  c: Context<{ Bindings: Env; Variables: AppVariables }>,
  schema: S,
  allowEmpty = false
): { ok: true; data: z.infer<S> } | { ok: false; response: Response } {
  const raw = c.get("rawBody") ?? "";
  if (raw.trim().length === 0) {
    if (allowEmpty) {
      const parsed = schema.safeParse({});
      if (parsed.success) return { ok: true, data: parsed.data };
    }
    return {
      ok: false,
      response: c.json({ error: "INVALID_JSON", message: "Empty request body" }, 400),
    };
  }
  let json: unknown;
  try {
    json = JSON.parse(raw);
  } catch {
    return {
      ok: false,
      response: c.json({ error: "INVALID_JSON" }, 400),
    };
  }
  const parsed = schema.safeParse(json);
  if (!parsed.success) {
    return {
      ok: false,
      response: c.json({ error: "VALIDATION_ERROR", details: parsed.error.flatten() }, 400),
    };
  }
  return { ok: true, data: parsed.data };
}

function requireAuth(mode: "operator" | "node" | "any") {
  return async (c: Context<{ Bindings: Env; Variables: AppVariables }>, next: () => Promise<void>) => {
    const ip = getClientIp(c);
    const apiKey = extractApiKey(c);
    const prefix = extractApiKeyPrefix(apiKey);
    const rateKeys = prefix ? [`ip:${ip}`, `prefix:${prefix}`] : [`ip:${ip}`];

    const rl = checkRateLimit(rateKeys);
    if (rl.limited) {
      c.header("Retry-After", String(rl.retryAfterSecs));
      return c.json({ error: "RATE_LIMIT_EXCEEDED" }, 429);
    }

    if (!apiKey) {
      recordAuthFailure(rateKeys);
      return c.json({ error: "UNAUTHORIZED" }, 401);
    }

    const keyHash = await sha256Hex(apiKey);
    const stub = getControlPlaneStub(c.env);
    const principal = await stub.authenticateKey(keyHash);
    if (!principal) {
      recordAuthFailure(rateKeys);
      return c.json({ error: "UNAUTHORIZED" }, 401);
    }

    if (mode === "operator" && principal.kind !== "operator") {
      return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
    }
    if (mode === "node" && principal.kind !== "node") {
      return c.json({ error: "NODE_AUTH_REQUIRED" }, 403);
    }
    if (principal.kind === "node" && principal.disabled) {
      return c.json({ error: "NODE_DISABLED" }, 403);
    }

    c.set("principal", principal);
    await next();
  };
}

// Health check (public)
app.get("/v1/health", (c) => {
  return c.json({
    ok: true,
    version: SERVER_VERSION,
    capabilities: getCapabilities(c.env),
  });
});

// Build identity & provenance (public)
app.get("/v1/version", (c) => {
  return c.json({
    version: SERVER_VERSION,
    git_commit: c.env.GIT_COMMIT ?? "local-dev",
    build_id: c.env.BUILD_ID ?? "local-build",
    compatibility_date: c.env.COMPATIBILITY_DATE ?? "2024-11-18",
  });
});

// Admin bootstrap seed
app.post("/v1/admin/seed-mvp", async (c) => {
  const ip = getClientIp(c);
  const bootstrapToken = c.env.MUSEHUB_BOOTSTRAP_TOKEN;
  if (!bootstrapToken) {
    return c.json({ error: "BOOTSTRAP_NOT_CONFIGURED" }, 500);
  }
  // Rate limit dicek SEBELUM token dibaca/dibandingkan: IP yang sudah
  // melewati batas kegagalan tetap ditolak 429 walau tokennya benar.
  const seedRl = checkSeedRateLimit(ip);
  if (seedRl.limited) {
    c.header("Retry-After", String(seedRl.retryAfterSecs));
    return c.json({ error: "RATE_LIMIT_EXCEEDED" }, 429);
  }

  const auth = c.req.header("authorization");
  const headerToken =
    auth && /^Bearer\s+(.+)$/i.test(auth.trim())
      ? auth.trim().replace(/^Bearer\s+/i, "")
      : c.req.header("x-bootstrap-token") ?? "";

  if (!headerToken || !constantTimeEqual(headerToken, bootstrapToken)) {
    recordSeedFailure(ip);
    return c.json({ error: "UNAUTHORIZED" }, 401);
  }
  seedFailureBuckets.delete(ip);

  let options: { project_token_budget?: number } | undefined;
  const raw = c.get("rawBody") ?? "";
  if (raw.trim().length > 0) {
    let json: unknown;
    try {
      json = JSON.parse(raw);
    } catch {
      return c.json({ error: "INVALID_JSON" }, 400);
    }
    const parsedSeed = SeedMvpSchema.safeParse(json);
    if (!parsedSeed.success) {
      return c.json({ error: "VALIDATION_ERROR", details: parsedSeed.error.flatten() }, 400);
    }
    options = parsedSeed.data;
  }

  const res = await getControlPlaneStub(c.env).seedMvp(options);
  return new Response(JSON.stringify(res.body), { status: res.status, headers: { "Content-Type": "application/json; charset=UTF-8" } });
});


// Read-only node status list (Planner & Operator)
app.get("/v1/nodes", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const res = await getControlPlaneStub(c.env).listNodes(principal);
  return c.json(res.body, res.status as 200);
});

// Create dynamic node (Operator only)
app.post("/v1/admin/nodes", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const parsed = parseJsonBody(c, CreateNodeSchema);
  if (!parsed.ok) return parsed.response;

  const res = await getControlPlaneStub(c.env).createNode(principal.operatorId, parsed.data);
  return c.json(res.body, res.status as 201);
});

// Update dynamic node (Operator only)
app.patch("/v1/admin/nodes/:nodeId", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const parsed = parseJsonBody(c, UpdateNodeSchema);
  if (!parsed.ok) return parsed.response;

  const nodeId = (c.req.param("nodeId") ?? "");
  const res = await getControlPlaneStub(c.env).updateNode(nodeId, principal.operatorId, parsed.data);
  return c.json(res.body, res.status as 200);
});

// Rotate node key (Operator only)
app.post("/v1/admin/nodes/:nodeId/rotate-key", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const parsed = parseJsonBody(c, RotateNodeKeySchema, true);
  if (!parsed.ok) return parsed.response;

  const nodeId = (c.req.param("nodeId") ?? "");
  const res = await getControlPlaneStub(c.env).rotateNodeKey(
    nodeId,
    principal.operatorId,
    parsed.data
  );
  return c.json(res.body, res.status as 200);
});

// Export DB snapshot (Operator only)
app.get("/v1/admin/export", requireAuth("operator"), async (c) => {
  const snapshot = await getControlPlaneStub(c.env).exportSnapshot();
  return c.json(snapshot, 200);
});

// Wake epoch polling with ETag (node, @operator, or legacy role mode)
app.get("/v1/wake/:id", requireAuth("any"), async (c) => {
  const id = c.req.param("id") ?? "";
  const parsed = WakeProbeQuerySchema.safeParse(c.req.query());
  if (!parsed.success) {
    return c.json({ error: "VALIDATION_ERROR", details: parsed.error.flatten() }, 400);
  }
  const principal = c.get("principal");
  const res = await getControlPlaneStub(c.env).getWake(
    principal,
    id,
    parsed.data,
    c.req.header("if-none-match") ?? null
  );
  if (res.status === 304) {
    return c.body(null, 304, res.headers ?? {});
  }
  if (res.headers) {
    for (const [key, value] of Object.entries(res.headers)) {
      c.header(key, value);
    }
  }
  return c.json(res.body, res.status as 200);
});

// Node messages mailbox
app.post("/v1/node-messages", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, SendNodeMessageSchema, false);
  if (!parsed.ok) return parsed.response;

  const payloadBytes = new TextEncoder().encode(JSON.stringify(parsed.data.payload ?? {})).byteLength;
  if (payloadBytes > NODE_MESSAGE_MAX_PAYLOAD_BYTES) {
    return c.json(
      { error: "PAYLOAD_TOO_LARGE", max_bytes: NODE_MESSAGE_MAX_PAYLOAD_BYTES, field: "payload" },
      413
    );
  }

  const autoIdempotencyKeyPattern = /^msg-[A-Za-z0-9._-]{1,20}-\d{13}-[0-9a-f]{8}$/;
  const idempotencyKeyForSecretGuard =
    typeof parsed.data.idempotency_key === "string" &&
    autoIdempotencyKeyPattern.test(parsed.data.idempotency_key)
      ? parsed.data.idempotency_key.toLowerCase()
      : parsed.data.idempotency_key;
  const secretHit = guardSecretFields({
    summary: parsed.data.summary,
    payload: parsed.data.payload,
    idempotency_key: idempotencyKeyForSecretGuard,
    artifact_refs: parsed.data.artifact_refs,
    workstream_id: parsed.data.workstream_id,
  });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const res = await getControlPlaneStub(c.env).sendNodeMessage(principal, parsed.data);
  return c.json(res.body, res.status as 201);
});

app.get("/v1/node-messages/inbox", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = NodeInboxQuerySchema.safeParse(c.req.query());
  if (!parsed.success) {
    return c.json({ error: "VALIDATION_ERROR", details: parsed.error.flatten() }, 400);
  }
  const res = await getControlPlaneStub(c.env).getNodeInbox(principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/node-messages/:messageId/ack", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, AckNodeMessageSchema, true);
  if (!parsed.ok) return parsed.response;
  const messageId = c.req.param("messageId") ?? "";
  const res = await getControlPlaneStub(c.env).ackNodeMessage(principal, messageId);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/node-messages/:messageId/revoke", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, RevokeNodeMessageSchema, false);
  if (!parsed.ok) return parsed.response;

  const secretHit = guardSecretFields({ reason: parsed.data.reason });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const messageId = c.req.param("messageId") ?? "";
  const res = await getControlPlaneStub(c.env).revokeNodeMessage(
    principal,
    messageId,
    parsed.data.reason
  );
  return c.json(res.body, res.status as 200);
});

// Create task (Operator or planner node)
app.post("/v1/tasks", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind === "node" && principal.role !== "planner") {
    return c.json({ error: "PLANNER_ROLE_REQUIRED" }, 403);
  }

  const parsed = parseJsonBody(c, CreateTaskSchema);
  if (!parsed.ok) return parsed.response;

  const secretHit = inspectPayloadForSecrets({
    objective: parsed.data.objective,
    context: JSON.stringify(parsed.data.context),
    acceptance: JSON.stringify(parsed.data.acceptance),
    constraints: JSON.stringify(parsed.data.constraints),
  });

  const stub = getControlPlaneStub(c.env);
  if (!secretHit.ok) {
    const fieldName = secretHit.field ?? "unknown";
    await stub.recordPolicyBlocked(parsed.data.project_id, principal, fieldName);
    return c.json(
      { error: "SECRET_DETECTED", field: fieldName },
      422
    );
  }

  const contextHash = await canonicalContextHash(parsed.data);
  const res = await stub.createTask(principal, parsed.data, contextHash);
  return c.json(res.body, res.status as 200);
});

// Get task by ID
app.get("/v1/tasks/:taskId", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const taskId = (c.req.param("taskId") ?? "");
  const res = await getControlPlaneStub(c.env).getTaskById(taskId, principal);
  return c.json(res.body, res.status as 200);
});

// Atomic claim task (Node only)
app.post("/v1/nodes/:nodeId/heartbeat", requireAuth("node"), async (c) => {
  const principal = c.get("principal");
  const nodeId = c.req.param("nodeId");
  if (principal.kind !== "node" || principal.nodeId !== nodeId) {
    return c.json({ error: "NODE_IDENTITY_MISMATCH" }, 403);
  }
  const rawText = (c.get("rawBody") ?? "").trim();
  let body: Record<string, any> = {};
  if (rawText.length > 0 && rawText !== "null") {
    const parsed = parseJsonBody(c, NodeHeartbeatSchema, true);
    if (!parsed.ok) return parsed.response;
    body = parsed.data ?? {};
  }
  const res = await getControlPlaneStub(c.env).heartbeatNode(nodeId, body);
  return c.json(res.body, res.status as any);
});

app.post("/v1/nodes/:nodeId/claim", requireAuth("node"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "node") return c.json({ error: "NODE_AUTH_REQUIRED" }, 403);

  const nodeId = (c.req.param("nodeId") ?? "");
  if (nodeId !== principal.nodeId) {
    return c.json({ error: "NODE_ID_MISMATCH" }, 403);
  }

  const raw = (c.get("rawBody") ?? "").trim();
  let strict: { task_id: string; expected_context_hash: string } | undefined;
  if (raw !== "" && raw !== "null" && raw !== "{}") {
    const parsed = parseJsonBody(c, ClaimTaskSchema, false);
    if (!parsed.ok) return parsed.response;
    strict = parsed.data;
  }

  const res = await getControlPlaneStub(c.env).claimTask(nodeId, principal.role, strict);
  if (res.status === 204) {
    return new Response(null, { status: 204, headers: res.headers ?? {} });
  }
  return c.json(res.body, res.status as 200, res.headers);
});

// Read-only dry-run claim eligibility check (no DB mutation)
app.get("/v1/nodes/:nodeId/claim-eligibility", requireAuth("any"), async (c) => {
  const nodeId = c.req.param("nodeId") ?? "";
  const taskId = c.req.query("task_id") || null;
  const res = await getControlPlaneStub(c.env).checkClaimEligibility(nodeId, taskId);
  return c.json(res.body, res.status as 200, res.headers);
});

// Heartbeat task (Node only)
app.post("/v1/tasks/:taskId/heartbeat", requireAuth("node"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "node") return c.json({ error: "NODE_AUTH_REQUIRED" }, 403);

  const parsed = parseJsonBody(c, HeartbeatSchema);
  if (!parsed.ok) return parsed.response;

  const leaseToken = extractLeaseToken(c, parsed.data.lease_token);
  if (!leaseToken) {
    return c.json({ error: "MISSING_LEASE_TOKEN" }, 400);
  }

  const leaseTokenHash = await sha256Hex(leaseToken);
  const taskId = (c.req.param("taskId") ?? "");
  const res = await getControlPlaneStub(c.env).heartbeatTask(
    taskId,
    principal.nodeId,
    parsed.data.fencing_token,
    leaseTokenHash,
    parsed.data.extend_secs,
    parsed.data.progress_note,
    parsed.data.phase,
    parsed.data.progress_pct
  );
  return c.json(res.body, res.status as 200);
});

// Complete task (Node only)
app.post("/v1/tasks/:taskId/complete", requireAuth("node"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "node") return c.json({ error: "NODE_AUTH_REQUIRED" }, 403);

  const parsed = parseJsonBody(c, CompleteTaskSchema);
  if (!parsed.ok) return parsed.response;

  const leaseToken = extractLeaseToken(c, parsed.data.lease_token);
  if (!leaseToken) {
    return c.json({ error: "MISSING_LEASE_TOKEN" }, 400);
  }

  const resultJson = JSON.stringify(parsed.data.result);
  const secretHit = inspectPayloadForSecrets({ result: resultJson });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field ?? "result" }, 422);
  }

  const [leaseTokenHash, resultHash] = await Promise.all([
    sha256Hex(leaseToken),
    canonicalResultHash(parsed.data.result),
  ]);
  const taskId = (c.req.param("taskId") ?? "");

  const res = await getControlPlaneStub(c.env).completeTask(
    taskId,
    principal.nodeId,
    principal.role,
    parsed.data.fencing_token,
    leaseTokenHash,
    parsed.data.actual_token_used,
    resultJson,
    resultHash
  );
  return c.json(res.body, res.status as 200);
});

// Fail task (Node only)
app.post("/v1/tasks/:taskId/fail", requireAuth("node"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "node") return c.json({ error: "NODE_AUTH_REQUIRED" }, 403);

  const parsed = parseJsonBody(c, FailTaskSchema);
  if (!parsed.ok) return parsed.response;

  const leaseToken = extractLeaseToken(c, parsed.data.lease_token);
  if (!leaseToken) {
    return c.json({ error: "MISSING_LEASE_TOKEN" }, 400);
  }

  const secretHit = inspectPayloadForSecrets({ reason: parsed.data.reason });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field ?? "reason" }, 422);
  }

  const leaseTokenHash = await sha256Hex(leaseToken);
  const taskId = (c.req.param("taskId") ?? "");
  const res = await getControlPlaneStub(c.env).failTask(
    taskId,
    principal.nodeId,
    parsed.data.fencing_token,
    leaseTokenHash,
    parsed.data.reason,
    parsed.data.quota_cooldown,
    parsed.data.cooldown_secs,
    parsed.data.actual_token_used
  );
  return c.json(res.body, res.status as 200);
});

// Decide approval (Operator only)
app.post("/v1/approvals/:approvalId/decide", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);

  const parsed = parseJsonBody(c, DecideApprovalSchema);
  if (!parsed.ok) return parsed.response;

  const secretHit = guardSecretFields({ note: parsed.data.note });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const approvalId = (c.req.param("approvalId") ?? "");
  const res = await getControlPlaneStub(c.env).decideApproval(
    approvalId,
    principal.operatorId,
    parsed.data.decision,
    parsed.data.note
  );
  return c.json(res.body, res.status as 200);
});

// Upload artifact (Phase 0 DO BLOB or Production R2)
app.post("/v1/artifacts", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, CreateArtifactSchema);
  if (!parsed.ok) return parsed.response;

  const mode = c.env.ARTIFACT_STORAGE_MODE === "r2" ? "r2" : "phase0_do";
  let decodedBytes: Uint8Array;
  try {
    decodedBytes = base64ToUint8Array(parsed.data.content_base64);
  } catch {
    return c.json({ error: "INVALID_BASE64" }, 400);
  }

  if (mode === "phase0_do") {
    if (decodedBytes.byteLength > PHASE0_MAX_ARTIFACT_BYTES) {
      return c.json(
        { error: "ARTIFACT_TOO_LARGE_PHASE0", max_bytes: PHASE0_MAX_ARTIFACT_BYTES },
        413
      );
    }
    if (!PHASE0_ALLOWED_MIMES.has(parsed.data.mime_type)) {
      return c.json(
        { error: "UNSUPPORTED_MEDIA_TYPE_PHASE0", mime_type: parsed.data.mime_type },
        415
      );
    }
  } else {
    if (decodedBytes.byteLength > R2_MAX_ARTIFACT_BYTES) {
      return c.json(
        { error: "ARTIFACT_TOO_LARGE", max_bytes: R2_MAX_ARTIFACT_BYTES },
        413
      );
    }
    if (!R2_ALLOWED_MIMES.has(parsed.data.mime_type)) {
      return c.json(
        { error: "UNSUPPORTED_MEDIA_TYPE", mime_type: parsed.data.mime_type },
        415
      );
    }
  }

  const leaseToken = extractLeaseToken(c);
  const leaseTokenHash = leaseToken ? await sha256Hex(leaseToken) : null;
  const stub = getControlPlaneStub(c.env);
  const elig = await stub.checkArtifactUploadEligibility(
    principal,
    parsed.data.project_id,
    parsed.data.task_id,
    decodedBytes.byteLength,
    undefined,
    parsed.data.run_id ?? null,
    leaseTokenHash
  );
  if (!elig.ok) {
    return c.json({ error: elig.error ?? "UPLOAD_NOT_ELIGIBLE" }, (elig.status ?? 403) as 403);
  }

  if (parsed.data.size_bytes !== undefined && parsed.data.size_bytes !== decodedBytes.byteLength) {
    return c.json(
      { error: "ARTIFACT_SIZE_MISMATCH", expected: parsed.data.size_bytes, actual: decodedBytes.byteLength },
      422
    );
  }
  const digestBuf = await crypto.subtle.digest("SHA-256", decodedBytes);
  const sha256 = Array.from(new Uint8Array(digestBuf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
  if (parsed.data.sha256 !== undefined && parsed.data.sha256.toLowerCase() !== sha256) {
    return c.json(
      { error: "ARTIFACT_SHA256_MISMATCH", expected: parsed.data.sha256.toLowerCase(), actual: sha256 },
      422
    );
  }

  const artifactId = uid("art");
  const nodeId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
  const effectiveRunId = parsed.data.run_id ?? elig.runId ?? null;
  const storageBackend: "do_blob" | "r2" = mode === "r2" && c.env.ARTIFACTS_R2 ? "r2" : "do_blob";
  const storageKey =
    storageBackend === "r2"
      ? effectiveRunId
        ? `projects/${parsed.data.project_id}/runs/${effectiveRunId}/artifacts/${artifactId}`
        : `projects/${parsed.data.project_id}/artifacts/${artifactId}`
      : `do_blob:${artifactId}`;

  if (storageBackend === "r2" && c.env.ARTIFACTS_R2) {
    await c.env.ARTIFACTS_R2.put(storageKey, decodedBytes, {
      httpMetadata: { contentType: parsed.data.mime_type },
      customMetadata: { sha256, project_id: parsed.data.project_id },
    });
  }

  try {
    const res = await stub.saveArtifactMetadataSync({
      artifactId,
      projectId: parsed.data.project_id,
      taskId: parsed.data.task_id,
      runId: effectiveRunId,
      nodeId,
      kind: parsed.data.kind,
      title: parsed.data.title,
      version: parsed.data.version,
      mimeType: parsed.data.mime_type,
      storageBackend,
      storageKey,
      sha256,
      sizeBytes: decodedBytes.byteLength,
      summary: parsed.data.summary,
      expiresAt: parsed.data.expires_at,
      blobBytes: storageBackend === "do_blob" ? decodedBytes : undefined,
    });
    if (res.status >= 400 && storageBackend === "r2" && c.env.ARTIFACTS_R2) {
      await c.env.ARTIFACTS_R2.delete(storageKey);
    }
    return c.json(res.body, res.status as 201);
  } catch (err) {
    if (storageBackend === "r2" && c.env.ARTIFACTS_R2) {
      await c.env.ARTIFACTS_R2.delete(storageKey);
    }
    throw err;
  }
});

// Get artifact metadata + HMAC signed download URL
app.get("/v1/artifacts/:artifactId", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const artifactId = (c.req.param("artifactId") ?? "");
  const scopeProjectId = c.req.query("project_id") ?? null;
  const scopeRunId = c.req.query("run_id") ?? null;
  const res = await getControlPlaneStub(c.env).getArtifactMeta(artifactId, principal, {
    projectId: scopeProjectId,
    runId: scopeRunId,
  });
  if (res.status !== 200) {
    return c.json(res.body, res.status as 404);
  }

  const secret = c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET;
  if (!secret) {
    return c.json({ error: "SIGNING_SECRET_NOT_CONFIGURED" }, 500);
  }

  const ttlSecs = 300;
  const expEpoch = Math.floor(Date.now() / 1000) + ttlSecs;
  const expIso = new Date(expEpoch * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
  const projectId = String((res.body as { project_id: string }).project_id);
  const sig = await signArtifactHmac(secret, artifactId, projectId, expEpoch);

  return c.json(
    {
      ...res.body,
      download_url: `/v1/artifacts/${artifactId}/download?exp=${expEpoch}&sig=${sig}`,
      download_expires_at: expIso,
    },
    200
  );
});

// Download artifact via HMAC signed URL (no API key header required)
app.get("/v1/artifacts/:artifactId/download", async (c) => {
  const artifactId = (c.req.param("artifactId") ?? "");
  const expStr = c.req.query("exp");
  const sig = c.req.query("sig");
  if (!expStr || !sig) {
    return c.json({ error: "MISSING_SIGNATURE" }, 401);
  }
  const expEpoch = Number(expStr);
  if (!Number.isFinite(expEpoch) || expEpoch < Math.floor(Date.now() / 1000)) {
    return c.json({ error: "DOWNLOAD_LINK_EXPIRED" }, 403);
  }

  const art = await getControlPlaneStub(c.env).getArtifactForDownload(artifactId);
  if (!art) {
    return c.json({ error: "ARTIFACT_NOT_FOUND" }, 404);
  }

  const secrets: string[] = [];
  if (c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET) secrets.push(c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET);
  if (c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV) {
    secrets.push(c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV);
  }

  const valid = await verifyArtifactHmac(secrets, artifactId, art.project_id, expEpoch, sig);
  if (!valid) {
    return c.json({ error: "INVALID_SIGNATURE" }, 403);
  }
  const qProjectId = c.req.query("project_id");
  if (qProjectId && qProjectId !== art.project_id) {
    return c.json({ error: "PROJECT_ACCESS_DENIED" }, 403);
  }
  const qRunId = c.req.query("run_id");
  if (qRunId && qRunId !== (art.run_id ?? null)) {
    return c.json({ error: "RUN_ID_MISMATCH" }, 403);
  }

  const safeFilename = art.title.replace(/[^\w.\- ]+/g, "_").trim() || artifactId;
  const headers = {
    "Content-Type": art.mime_type,
    "Content-Disposition": `attachment; filename="${safeFilename}"`,
    "X-Content-Type-Options": "nosniff",
  };

  if (art.storage_backend === "do_blob" && art.blob_b64) {
    const bytes = base64ToUint8Array(art.blob_b64);
    return new Response(bytes, { status: 200, headers });
  }

  if (art.storage_backend === "r2" && c.env.ARTIFACTS_R2) {
    const obj = await c.env.ARTIFACTS_R2.get(art.storage_key);
    if (!obj) {
      return c.json({ error: "ARTIFACT_BLOB_MISSING" }, 404);
    }
    return new Response(obj.body, { status: 200, headers });
  }

  return c.json({ error: "ARTIFACT_STORAGE_UNAVAILABLE" }, 500);
});

// Operator CP0 Lists & Dashboard
app.get("/v1/projects", requireAuth("operator"), async (c) => {
  const cursor = c.req.query("cursor") ?? null;
  const limit = Number(c.req.query("limit") ?? "20");
  const res = await getControlPlaneStub(c.env).listProjects(cursor, limit);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/approvals", requireAuth("operator"), async (c) => {
  const cursor = c.req.query("cursor") ?? null;
  const limit = Number(c.req.query("limit") ?? "20");
  const status = c.req.query("status") ?? "pending";
  const res = await getControlPlaneStub(c.env).listApprovals(cursor, limit, status);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/tasks", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const cursor = c.req.query("cursor") ?? null;
  const limit = Number(c.req.query("limit") ?? "20");
  const projectId = c.req.query("project_id") ?? null;
  const status = c.req.query("status") ?? null;
  const runId = c.req.query("run_id") ?? null;
  const missionId = c.req.query("mission_id") ?? null;
  const includeTerminal = c.req.query("include_terminal") === "true";
  const res = await getControlPlaneStub(c.env).listTasks(principal, cursor, limit, projectId, status, runId, missionId, includeTerminal);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/tasks/batch-status", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, BatchTaskStatusSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).batchTaskStatus(principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/artifacts", requireAuth("operator"), async (c) => {
  const cursor = c.req.query("cursor") ?? null;
  const limit = Number(c.req.query("limit") ?? "20");
  const projectId = c.req.query("project_id") ?? null;
  const taskId = c.req.query("task_id") ?? null;
  const res = await getControlPlaneStub(c.env).listArtifacts(cursor, limit, projectId, taskId);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/dashboard/summary", requireAuth("operator"), async (c) => {
  const summary = await getControlPlaneStub(c.env).getDashboardSummary();
  const ifNoneMatch = c.req.header("if-none-match");
  if (ifNoneMatch && ifNoneMatch === summary.etag) {
    return c.body(null, 304, { ETag: summary.etag });
  }
  c.header("ETag", summary.etag);
  return c.json(summary.payload, 200);
});

app.post("/v1/dashboard/flush-metrics", requireAuth("operator"), async (c) => {
  const res = await getControlPlaneStub(c.env).flushMetrics();
  return c.json(res.body, res.status as 200);
});

// Global Vector Memory v1.2
app.post("/v1/memory/propose", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemoryProposeSchema);
  if (!parsed.ok) return parsed.response;

  const secretHit = inspectPayloadForSecrets({
    title: parsed.data.title,
    summary_compact: parsed.data.summary_compact,
    content: parsed.data.content,
  });
  if (!secretHit.ok) {
    return c.json(
      { error: "SECRET_DETECTED", field: secretHit.field ?? "unknown" },
      422
    );
  }

  const strictSecretHit = guardSecretFields({
    title: parsed.data.title,
    summary_compact: parsed.data.summary_compact,
    content: parsed.data.content,
    workstream: parsed.data.workstream,
  });
  if (!strictSecretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: strictSecretHit.field }, 422);
  }

  const contentHash = await sha256Hex(parsed.data.content.trim());
  const res = await getControlPlaneStub(c.env).proposeMemory(
    principal,
    parsed.data,
    contentHash
  );
  return c.json(res.body, res.status as 201);
});

app.post("/v1/memory/:memoryId/promote", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemoryPromoteSchema, true);
  if (!parsed.ok) return parsed.response;

  const secretHit = guardSecretFields({ approval_note: parsed.data.approval_note });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const memoryId = (c.req.param("memoryId") ?? "");
  const res = await getControlPlaneStub(c.env).promoteMemory(
    memoryId,
    principal,
    parsed.data
  );
  return c.json(res.body, res.status as 200);
});

app.post("/v1/memory/:memoryId/supersede", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemorySupersedeSchema);
  if (!parsed.ok) return parsed.response;

  const secretHit = guardSecretFields({
    reason: parsed.data.reason,
    approval_note: parsed.data.approval_note,
  });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const memoryId = (c.req.param("memoryId") ?? "");
  const res = await getControlPlaneStub(c.env).supersedeMemory(
    memoryId,
    parsed.data.new_memory_id,
    principal,
    parsed.data.reason,
    parsed.data.approval_note
  );
  return c.json(res.body, res.status as 200);
});

app.post("/v1/memory/:memoryId/revoke", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemoryRevokeSchema, true);
  if (!parsed.ok) return parsed.response;

  const secretHit = guardSecretFields({
    reason: parsed.data.reason,
    approval_note: parsed.data.approval_note,
  });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const memoryId = (c.req.param("memoryId") ?? "");
  const res = await getControlPlaneStub(c.env).revokeMemory(
    memoryId,
    principal,
    parsed.data
  );
  return c.json(res.body, res.status as 200);
});

app.post("/v1/memory/:memoryId/feedback", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemoryFeedbackSchema);
  if (!parsed.ok) return parsed.response;

  const secretHit = guardSecretFields({ note: parsed.data.note });
  if (!secretHit.ok) {
    return c.json({ error: "SECRET_DETECTED", field: secretHit.field }, 422);
  }

  const memoryId = (c.req.param("memoryId") ?? "");
  const res = await getControlPlaneStub(c.env).feedbackMemory(
    memoryId,
    principal,
    parsed.data.task_id,
    parsed.data.outcome,
    parsed.data.note
  );
  return c.json(res.body, res.status as 200);
});

app.post("/v1/memory/relations", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemoryRelationSchema);
  if (!parsed.ok) return parsed.response;

  const res = await getControlPlaneStub(c.env).createMemoryRelation(
    principal,
    parsed.data.from_memory_id,
    parsed.data.to_memory_id,
    parsed.data.relation_type
  );
  return c.json(res.body, res.status as 201);
});

app.post("/v1/memory/search", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, MemorySearchSchema);
  if (!parsed.ok) return parsed.response;

  const res = await getControlPlaneStub(c.env).searchMemory(principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/memory", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const limitRaw = c.req.query("limit");
  const limit = limitRaw ? Number.parseInt(limitRaw, 10) : undefined;
  const includeExpiredRaw = c.req.query("include_expired");
  const includeExpired =
    includeExpiredRaw === undefined
      ? undefined
      : includeExpiredRaw === "true" || includeExpiredRaw === "1";
  const res = await getControlPlaneStub(c.env).listMemories(principal, {
    status: c.req.query("status") || undefined,
    scope: c.req.query("scope") || undefined,
    workstream: c.req.query("workstream") || undefined,
    project_id: c.req.query("project_id") || undefined,
    limit: Number.isFinite(limit) ? limit : undefined,
    include_expired: includeExpired,
  });
  return c.json(res.body, res.status as 200);
});

app.get("/v1/memory/:memoryId", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const memoryId = (c.req.param("memoryId") ?? "");
  const res = await getControlPlaneStub(c.env).getMemoryById(memoryId, principal);
  return c.json(res.body, res.status as 200);
});

export { ControlPlaneDO };

// ==================== WAVE 2A ROUTES ====================

app.post("/v1/tasks/:taskId/qa-review", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const taskId = c.req.param("taskId") ?? "";
  const parsed = parseJsonBody(c, QaReviewTaskSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).qaReviewTask(taskId, principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/tasks/:taskId/cancel", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const taskId = c.req.param("taskId") ?? "";
  const parsed = parseJsonBody(c, CancelTaskSchema, true);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).cancelTask(taskId, principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/cluster/workload", requireAuth("any"), async (c) => {
  const res = await getControlPlaneStub(c.env).getClusterWorkload();
  return c.json(res.body, res.status as 200);
});

app.post("/v1/cluster/workload", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const parsed = parseJsonBody(c, UpdateClusterWorkloadSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).updateClusterWorkload(principal.operatorId, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/artifacts/upload-url", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, ArtifactUploadUrlSchema);
  if (!parsed.ok) return parsed.response;
  const secret = c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET;
  if (!secret) return c.json({ error: "SIGNING_SECRET_NOT_CONFIGURED" }, 500);

  const leaseToken = extractLeaseToken(c);
  const leaseTokenHash = leaseToken ? await sha256Hex(leaseToken) : null;
  const stub = getControlPlaneStub(c.env);
  const res = await stub.initArtifactUploadUrl(principal, parsed.data, leaseTokenHash);
  if (res.status >= 400) return c.json(res.body, res.status as 400);

  const ttlSecs = 900;
  const expEpoch = Math.floor(Date.now() / 1000) + ttlSecs;
  const expIso = new Date(expEpoch * 1000).toISOString().replace(/\.\d{3}Z$/, "Z");
  const targetId = String(res.body.artifact_id ?? res.body.input_id);
  const projectId = String(res.body.project_id);
  const sig = await signArtifactHmac(secret, `upload:${targetId}`, projectId, expEpoch);
  const uploadPath =
    res.body.target_type === "input"
      ? `/v1/inputs/${targetId}/upload?exp=${expEpoch}&sig=${sig}`
      : `/v1/artifacts/${targetId}/upload?exp=${expEpoch}&sig=${sig}`;

  return c.json(
    { ...res.body, upload_url: uploadPath, upload_method: "PUT", confirm_url: "/v1/artifacts/confirm", upload_expires_at: expIso },
    201
  );
});

async function readBodyWithLimit(
  c: Context<{ Bindings: Env; Variables: AppVariables }>,
  maxBytes: number
): Promise<Uint8Array | null> {
  const body = c.req.raw.body;
  if (!body) return new Uint8Array(0);
  const reader = body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!value) continue;
    total += value.byteLength;
    if (total > maxBytes) {
      await reader.cancel().catch(() => undefined);
      return null;
    }
    chunks.push(value);
  }
  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}

async function handleSignedUpload(c: Context<{ Bindings: Env; Variables: AppVariables }>, targetType: "artifact" | "input", id: string) {
  const expStr = c.req.query("exp");
  const sig = c.req.query("sig");
  if (!expStr || !sig) return c.json({ error: "MISSING_SIGNATURE" }, 401);
  const expEpoch = Number(expStr);
  if (!Number.isFinite(expEpoch) || expEpoch < Math.floor(Date.now() / 1000)) return c.json({ error: "UPLOAD_LINK_EXPIRED" }, 403);

  const stub = getControlPlaneStub(c.env);
  const target = await stub.getArtifactUploadTarget(targetType, id);
  if (!target) return c.json({ error: targetType === "input" ? "INPUT_ARTIFACT_NOT_FOUND" : "ARTIFACT_NOT_FOUND" }, 404);

  const secrets: string[] = [];
  if (c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET) secrets.push(c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET);
  if (c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV) secrets.push(c.env.MUSEHUB_ARTIFACT_SIGNING_SECRET_PREV);

  const valid = await verifyArtifactHmac(secrets, `upload:${id}`, target.project_id, expEpoch, sig);
  if (!valid) return c.json({ error: "INVALID_SIGNATURE" }, 403);

  // MIME seketat POST /v1/artifacts mode R2: target dan header harus di allowlist
  // dan saling cocok.
  const headerMime = (c.req.header("content-type") ?? "").split(";")[0]!.trim().toLowerCase();
  if (!R2_ALLOWED_MIMES.has(target.mime_type) || (headerMime && headerMime !== target.mime_type)) {
    return c.json({ error: "UNSUPPORTED_MEDIA_TYPE", mime_type: headerMime || target.mime_type }, 415);
  }

  // Batas keras 10 MB sebelum membaca (content-length) dan saat membaca (streaming).
  const clHeader = c.req.header("content-length");
  if (clHeader) {
    const cl = Number(clHeader);
    if (Number.isFinite(cl) && cl > R2_MAX_ARTIFACT_BYTES) {
      return c.json({ error: "ARTIFACT_TOO_LARGE", max_bytes: R2_MAX_ARTIFACT_BYTES }, 413);
    }
  }
  const bytes = await readBodyWithLimit(c, R2_MAX_ARTIFACT_BYTES);
  if (!bytes) {
    return c.json({ error: "ARTIFACT_TOO_LARGE", max_bytes: R2_MAX_ARTIFACT_BYTES }, 413);
  }
  if (target.size_bytes > 0 && target.size_bytes !== bytes.byteLength) {
    return c.json(
      { error: "ARTIFACT_SIZE_MISMATCH", expected: target.size_bytes, actual: bytes.byteLength },
      422
    );
  }
  const digestBuf = await crypto.subtle.digest("SHA-256", bytes);
  const sha256 = Array.from(new Uint8Array(digestBuf)).map((b) => b.toString(16).padStart(2, "0")).join("");
  const hdrSha = c.req.header("x-artifact-sha256")?.trim().toLowerCase();
  if (!hdrSha) {
    return c.json({ error: "ARTIFACT_SHA256_REQUIRED" }, 400);
  }
  if (!/^[a-f0-9]{64}$/.test(hdrSha) || hdrSha !== sha256) {
    return c.json({ error: "ARTIFACT_SHA256_MISMATCH", expected: hdrSha, actual: sha256 }, 422);
  }

  if (target.storage_backend === "r2" && c.env.ARTIFACTS_R2) {
    await c.env.ARTIFACTS_R2.put(target.storage_key, bytes, { httpMetadata: { contentType: target.mime_type }, customMetadata: { sha256, project_id: target.project_id } });
    await stub.saveUploadedBlobSync(targetType, id, bytes, sha256, false);
  } else {
    await stub.saveUploadedBlobSync(targetType, id, bytes, sha256, true);
  }
  return c.json({ uploaded: true, target_type: targetType, id, size_bytes: bytes.byteLength, sha256 }, 200);
}

app.put("/v1/artifacts/:artifactId/upload", async (c) => handleSignedUpload(c, "artifact", c.req.param("artifactId") ?? ""));
app.put("/v1/inputs/:inputId/upload", async (c) => handleSignedUpload(c, "input", c.req.param("inputId") ?? ""));

app.post("/v1/artifacts/confirm", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, ArtifactConfirmSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).confirmArtifactUpload(principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.delete("/v1/artifacts/:artifactId", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const artifactId = c.req.param("artifactId") ?? "";
  const res = await getControlPlaneStub(c.env).deleteArtifact(artifactId, principal.operatorId);
  if (res.status === 200 && res.r2Key && c.env.ARTIFACTS_R2) await c.env.ARTIFACTS_R2.delete(res.r2Key);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/missions", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, CreateMissionSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).createMission(principal, parsed.data);
  return c.json(res.body, res.status as 201);
});

app.get("/v1/missions", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const projectId = c.req.query("project_id") ?? null;
  const limit = Number(c.req.query("limit") ?? "20") || 20;
  const res = await getControlPlaneStub(c.env).listMissions(principal, projectId, limit);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/missions/:missionId", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const missionId = c.req.param("missionId") ?? "";
  const res = await getControlPlaneStub(c.env).getMission(missionId, principal);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/missions/:missionId/inputs", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const missionId = c.req.param("missionId") ?? "";
  const parsed = parseJsonBody(c, CreateMissionInputSchema);
  if (!parsed.ok) return parsed.response;
  const stub = getControlPlaneStub(c.env);
  const access = await stub.checkMissionInputAccess(missionId, principal, parsed.data.task_id ?? null);
  if (!access.ok || !access.projectId) return c.json({ error: access.error ?? "ACCESS_DENIED" }, (access.status ?? 403) as 403);

  const inputId = uid("inp");
  const actorId = principal.kind === "node" ? principal.nodeId : principal.operatorId;
  if (parsed.data.source_type === "GOOGLE_DRIVE") {
    if (!parsed.data.drive_url && !parsed.data.drive_file_id) return c.json({ error: "DRIVE_URL_OR_FILE_ID_REQUIRED" }, 400);
    const driveUrl = parsed.data.drive_url ?? `https://drive.google.com/file/d/${parsed.data.drive_file_id}/view`;
    const fileMatch = /\/d\/([A-Za-z0-9_-]{10,})/.exec(driveUrl) ?? /\/folders\/([A-Za-z0-9_-]{10,})/.exec(driveUrl);
    const driveFileId = parsed.data.drive_file_id ?? fileMatch?.[1] ?? null;
    const res = await stub.addMissionInputMetadataSync({
      inputId, missionId, projectId: access.projectId, taskId: parsed.data.task_id ?? null,
      sourceType: "GOOGLE_DRIVE", kind: parsed.data.kind, title: parsed.data.title, mimeType: parsed.data.mime_type,
      storageBackend: "external_gdrive", storageKey: null, sha256: null, sizeBytes: 0,
      driveUrl, driveFileId, extractionMetadata: parsed.data.extraction_metadata, uploadedBy: actorId,
    });
    return c.json(res.body, res.status as 201);
  }

  if (!parsed.data.content_base64) return c.json({ error: "CONTENT_BASE64_REQUIRED_FOR_DIRECT_UPLOAD" }, 400);
  let bytes: Uint8Array;
  try { bytes = base64ToUint8Array(parsed.data.content_base64); } catch { return c.json({ error: "INVALID_BASE64" }, 400); }
  if (parsed.data.size_bytes !== undefined && parsed.data.size_bytes !== bytes.byteLength) {
    return c.json({ error: "ARTIFACT_SIZE_MISMATCH", expected: parsed.data.size_bytes, actual: bytes.byteLength }, 422);
  }
  const digestBuf = await crypto.subtle.digest("SHA-256", bytes);
  const sha256 = Array.from(new Uint8Array(digestBuf)).map((b) => b.toString(16).padStart(2, "0")).join("");
  if (parsed.data.sha256 !== undefined && parsed.data.sha256.toLowerCase() !== sha256) {
    return c.json({ error: "ARTIFACT_SHA256_MISMATCH", expected: parsed.data.sha256.toLowerCase(), actual: sha256 }, 422);
  }
  const storageKey = `projects/${access.projectId}/inputs/${inputId}`;
  if (c.env.ARTIFACTS_R2) {
    await c.env.ARTIFACTS_R2.put(storageKey, bytes, { httpMetadata: { contentType: parsed.data.mime_type }, customMetadata: { sha256, project_id: access.projectId } });
  }
  const res = await stub.addMissionInputMetadataSync({
    inputId, missionId, projectId: access.projectId, taskId: parsed.data.task_id ?? null,
    sourceType: "DIRECT_UPLOAD", kind: parsed.data.kind, title: parsed.data.title, mimeType: parsed.data.mime_type,
    storageBackend: "r2", storageKey, sha256, sizeBytes: bytes.byteLength,
    driveUrl: null, driveFileId: null, extractionMetadata: parsed.data.extraction_metadata, uploadedBy: actorId,
  });
  return c.json(res.body, res.status as 201);
});

app.patch("/v1/inputs/:inputId/extraction", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const inputId = c.req.param("inputId") ?? "";
  const parsed = parseJsonBody(c, UpdateInputExtractionSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).updateInputExtraction(inputId, principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/inputs/:inputId/download", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const inputId = c.req.param("inputId") ?? "";
  const scopeProjectId = c.req.query("project_id") ?? null;
  const dlRes = await getControlPlaneStub(c.env).getInputForDownload(inputId, principal, scopeProjectId);
  if (dlRes.status !== 200 || !dlRes.row) return c.json({ error: dlRes.error ?? "INPUT_ARTIFACT_NOT_FOUND" }, dlRes.status as 404);
  const inp = dlRes.row;
  if (inp.source_type === "GOOGLE_DRIVE") return c.json({ input_id: inp.id, source_type: inp.source_type, drive_url: inp.drive_url }, 200);
  if (inp.storage_key && c.env.ARTIFACTS_R2) {
    const obj = await c.env.ARTIFACTS_R2.get(inp.storage_key);
    if (!obj) return c.json({ error: "INPUT_BLOB_MISSING" }, 404);
    const safeFilename = inp.title.replace(/[^\w.\- ]+/g, "_").trim() || inputId;
    return new Response(obj.body, { status: 200, headers: { "Content-Type": inp.mime_type, "Content-Disposition": `attachment; filename="${safeFilename}"`, "X-Content-Type-Options": "nosniff" } });
  }
  return c.json({ error: "INPUT_STORAGE_UNAVAILABLE" }, 500);
});

app.post("/v1/optimization-proposals", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const parsed = parseJsonBody(c, CreateOptimizationProposalSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).createOptimizationProposal(principal, parsed.data);
  return c.json(res.body, res.status as 201);
});

app.post("/v1/optimization-proposals/:proposalId/qa-verify", requireAuth("any"), async (c) => {
  const principal = c.get("principal");
  const proposalId = c.req.param("proposalId") ?? "";
  const parsed = parseJsonBody(c, QaVerifyProposalSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).qaVerifyOptimizationProposal(proposalId, principal, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.post("/v1/optimization-proposals/:proposalId/decide", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const proposalId = c.req.param("proposalId") ?? "";
  const parsed = parseJsonBody(c, DecideOptimizationProposalSchema);
  if (!parsed.ok) return parsed.response;
  const res = await getControlPlaneStub(c.env).decideOptimizationProposal(proposalId, principal.operatorId, parsed.data);
  return c.json(res.body, res.status as 200);
});

app.get("/v1/operator/inbox", requireAuth("operator"), async (c) => {
  const res = await getControlPlaneStub(c.env).getOperatorInbox();
  return c.json(res.body, res.status as 200);
});

app.post("/v1/admin/memory/backfill-v2", requireAuth("operator"), async (c) => {
  const principal = c.get("principal");
  if (principal.kind !== "operator") return c.json({ error: "OPERATOR_AUTH_REQUIRED" }, 403);
  const raw = c.get("rawBody") ?? "";
  let body: { batch_size?: number; cursor?: string | null } = {};
  if (raw.trim().length > 0) {
    try { body = JSON.parse(raw); } catch { return c.json({ error: "INVALID_JSON" }, 400); }
  }
  const res = await getControlPlaneStub(c.env).backfillVectorizeV2(principal.operatorId, body);
  return c.json(res.body, res.status as 200);
});

export default app;
