import { describe, it, expect, beforeEach } from "vitest";
import { env, runInDurableObject, SELF } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import {
  TASK_EVENT_TYPES,
  canonicalContextHash,
  canonicalResultHash,
  redactSecrets,
  toRfc3339Utc,
  verifyArtifactHmac,
} from "../packages/protocol/src/index.js";
import goldenVectors from "../fixtures/cp0/golden_vectors.json" assert { type: "json" };
import { api, seedMvp } from "./helpers.js";

describe("01 - Health, Auth, Rate Limit, PolicyGate, Golden Vectors & Schema", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 1: GET /v1/health returns Phase 0 capabilities", async () => {
    const res = await SELF.fetch("https://example.com/v1/health");
    expect(res.status).toBe(200);
    const data = (await res.json()) as any;
    expect(data.ok).toBe(true);
    expect(data.version).toBe("5.6.0-hardening");
    expect(data.capabilities.artifact_storage_mode).toBe("phase0_do");
    expect(data.capabilities.memory_search_mode).toBe("fts5");
    expect(data.capabilities.vectorize_index_ready).toBe(false);
    expect(data.capabilities.max_artifact_bytes).toBe(2097152);
  });

  it("Test 2: POST /v1/admin/seed-mvp requires bootstrap token and is idempotent", async () => {
    const unauth = await SELF.fetch("https://example.com/v1/admin/seed-mvp", { method: "POST" });
    expect(unauth.status).toBe(401);

    const seeded = await seedMvp();
    expect(seeded.operatorKey.startsWith("mh_op_")).toBe(true);
    expect(seeded.researchKey.startsWith("mh_n_")).toBe(true);
    expect(seeded.projectId).toBe("prj_mvp_01");

    // Second call returns 200 idempotent
    const res2 = await SELF.fetch("https://example.com/v1/admin/seed-mvp", {
      method: "POST",
      headers: { "X-Bootstrap-Token": "test-bootstrap-token-32chars-minimum" },
    });
    expect(res2.status).toBe(409);
  });

  it("Test 3: Strict separation between operator and node keys (403 OPERATOR_AUTH_REQUIRED)", async () => {
    const { researchKey, operatorKey, projectId } = await seedMvp();

    const opRouteWithNode = await api("/v1/projects", { key: researchKey });
    expect(opRouteWithNode.status).toBe(403);
    expect((await opRouteWithNode.json() as any).error).toBe("OPERATOR_AUTH_REQUIRED");

    const exportWithNode = await api("/v1/admin/export", { key: researchKey });
    expect(exportWithNode.status).toBe(403);

    // Worker node cannot create task (planner or operator only)
    const workerCreateTask = await api("/v1/tasks", {
      method: "POST",
      key: researchKey,
      body: { project_id: projectId, target_role: "research", objective: "Should fail" },
    });
    expect(workerCreateTask.status).toBe(403);

    const opProjects = await api("/v1/projects", { key: operatorKey });
    expect(opProjects.status).toBe(200);
  });

  it("Test 4: Query-string guard blocks secret params with 400 SECRET_IN_QUERY_STRING", async () => {
    const { operatorKey, researchKey } = await seedMvp();
    for (const param of ["token", "api_key", "lease_token", "authorization"]) {
      const res = await api(`/v1/projects?${param}=leak123`, { key: operatorKey });
      expect(res.status).toBe(400);
      expect((await res.json() as any).error).toBe("SECRET_IN_QUERY_STRING");
    }
  });

  it("Test 5: Failed-auth rate limiter blocks after 10 failures with 429 + Retry-After", async () => {
    for (let i = 0; i < 10; i++) {
      const res = await api("/v1/projects", {
        key: "mh_n_deadbeef_invalidkeyvalue1234567890",
        headers: { "CF-Connecting-IP": "198.51.100.77" },
      });
      expect(res.status).toBe(401);
    }
    const blocked = await api("/v1/projects", {
      key: "mh_n_deadbeef_invalidkeyvalue1234567890",
      headers: { "CF-Connecting-IP": "198.51.100.77" },
    });
    expect(blocked.status).toBe(429);
    expect(Number(blocked.headers.get("Retry-After"))).toBeGreaterThanOrEqual(1);
    clearRateLimitBucketsForTest();
  });

  it("Test 6: Body size guard enforces 128 KB limit on JSON endpoints (413)", async () => {
    const { operatorKey, projectId } = await seedMvp();
    const bigString = "x".repeat(140 * 1024);
    const res = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: bigString },
    });
    expect(res.status).toBe(413);
  });

  it("Test 7: PolicyGate blocks secrets in tasks & memory with 422 SECRET_DETECTED", async () => {
    const { operatorKey, projectId } = await seedMvp();
    const taskRes = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        target_role: "research",
        objective: "Use key sk-proj-abc1234567890xyz123456 to fetch data",
      },
    });
    expect(taskRes.status).toBe(422);
    expect((await taskRes.json() as any).error).toBe("SECRET_DETECTED");

    const memRes = await api("/v1/memory/propose", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        workstream: "sec",
        scope: "project",
        memory_type: "lesson_learned",
        title: "Secret leak test",
        summary_compact: "Should fail",
        content: "Authorization: Bearer supersecretvalue123456",
        confidence: 0.9,
      },
    });
    expect(memRes.status).toBe(422);
    expect((await memRes.json() as any).error).toBe("SECRET_DETECTED");
  });

  it("Test 8: Golden vectors cross-check (canonical hashes, redactSecrets, events, RFC3339, HMAC)", async () => {
    const hA = await canonicalContextHash(goldenVectors.canonical_context.input_a);
    const hB = await canonicalContextHash(goldenVectors.canonical_context.input_b_reordered);
    expect(hA).toBe(goldenVectors.canonical_context.expected_sha256);
    expect(hB).toBe(hA);

    const rA = await canonicalResultHash(goldenVectors.canonical_result.input_a);
    const rB = await canonicalResultHash(goldenVectors.canonical_result.input_b_reordered);
    expect(rA).toBe(goldenVectors.canonical_result.expected_sha256);
    expect(rB).toBe(rA);

    for (const rc of goldenVectors.redact_secrets) {
      expect(redactSecrets(rc.input)).toBe(rc.expected);
    }

    expect(TASK_EVENT_TYPES).toEqual(goldenVectors.task_event_types);
    expect(toRfc3339Utc(goldenVectors.rfc3339_utc_boundary.epoch_ms)).toBe(
      goldenVectors.rfc3339_utc_boundary.expected_utc
    );

    const okActive = await verifyArtifactHmac(
      [goldenVectors.artifact_hmac.active_secret, goldenVectors.artifact_hmac.prev_secret],
      goldenVectors.artifact_hmac.artifact_id,
      goldenVectors.artifact_hmac.project_id,
      goldenVectors.artifact_hmac.exp_epoch,
      goldenVectors.artifact_hmac.sig_active
    );
    const okPrev = await verifyArtifactHmac(
      [goldenVectors.artifact_hmac.active_secret, goldenVectors.artifact_hmac.prev_secret],
      goldenVectors.artifact_hmac.artifact_id,
      goldenVectors.artifact_hmac.project_id,
      goldenVectors.artifact_hmac.exp_epoch,
      goldenVectors.artifact_hmac.sig_prev
    );
    expect(okActive).toBe(true);
    expect(okPrev).toBe(true);
  });

  it("Test 27: GET /v1/admin/export returns full snapshot for operator", async () => {
    const { operatorKey, researchKey } = await seedMvp();
    const res = await api("/v1/admin/export", { key: operatorKey });
    expect(res.status).toBe(200);
    const snap = (await res.json()) as any;
    expect(Array.isArray(snap.tables.projects)).toBe(true);
    expect(Array.isArray(snap.tables.nodes)).toBe(true);
    // Ensure api_key_hash is never leaked as plaintext mh_n_
    const serialized = JSON.stringify(snap);
    expect(serialized.includes(researchKey)).toBe(false);
    expect(serialized.includes(operatorKey)).toBe(false);
  });

  it("Test 31: SQLite schema has all 16 tables + memory_fts and RFC3339 UTC timestamps", async () => {
    await seedMvp();
    const id = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
    const stub = env.CONTROL_PLANE.get(id);
    await runInDurableObject(stub, async (_instance, state) => {
      const tables = state.storage.sql
        .exec<{ name: string }>(
          `SELECT name FROM sqlite_master WHERE type IN ('table', 'view')`
        )
        .toArray()
        .map((r) => r.name);

      const expected = [
        "operators",
        "projects",
        "nodes",
        "project_nodes",
        "tasks",
        "task_events",
        "approvals",
        "artifacts",
        "artifact_blobs",
        "memory_audit_log",
        "wake_epochs",
        "node_routine_metrics",
        "memory_entries",
        "memory_feedback",
        "memory_relations",
        "vector_sync_outbox",
        "memory_fts",
      ];
      for (const tbl of expected) {
        expect(tables).toContain(tbl);
      }

      const proj = state.storage.sql
        .exec<{ created_at: string }>(`SELECT created_at FROM projects LIMIT 1`)
        .toArray()[0];
      expect(proj?.created_at).toMatch(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z$/);
    });
  });
});
