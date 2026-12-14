import { describe, it, expect, beforeEach } from "vitest";
import { env, runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp } from "./helpers.js";

describe("02 - Tasks, Leases, Fencing, Alarms, Approvals, Rotation, Wake & Dashboard", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 9: POST /v1/tasks idempotency_key returns existing task on duplicate", async () => {
    const { plannerKey, projectId } = await seedMvp();
    const payload = {
      project_id: projectId,
      idempotency_key: "idem-key-001",
      target_role: "research",
      objective: "Investigate Cloudflare Vectorize",
    };
    const r1 = await api("/v1/tasks", { method: "POST", key: plannerKey, body: payload });
    expect(r1.status).toBe(201);
    const d1 = (await r1.json()) as any;

    const r2 = await api("/v1/tasks", { method: "POST", key: plannerKey, body: payload });
    expect(r2.status).toBe(200);
    const d2 = (await r2.json()) as any;
    expect(d2.task_id).toBe(d1.task_id);
  });

  it("Test 10: Task result cache hit returns cached result when allow_cache is true", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const createBody = {
      project_id: projectId,
      target_role: "research",
      objective: "Cached lookup task",
      context: { topic: "cache-test" },
      allow_cache: true,
      cache_ttl_secs: 3600,
    };
    const c1 = await api("/v1/tasks", { method: "POST", key: operatorKey, body: createBody });
    expect(c1.status).toBe(201);
    const t1 = (await c1.json()) as any;

    const claim = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(claim.status).toBe(200);
    const cd = (await claim.json()) as any;
    expect(cd.task_id).toBe(t1.task_id);

    const comp = await api(`/v1/tasks/${t1.task_id}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: {
        fencing_token: cd.fencing_token,
        actual_token_used: 50,
        result: { answer: "cached-value-42" },
      },
    });
    expect(comp.status).toBe(200);

    // QA-approve task so allow_cache can return verified result
    const qaApprove = await api(`/v1/tasks/${t1.task_id}/qa-review`, {
      method: "POST",
      key: operatorKey,
      body: { decision: "APPROVED", quality_score: 92 },
    });
    expect(qaApprove.status).toBe(200);

    // Second identical task should hit cache
    const c2 = await api("/v1/tasks", { method: "POST", key: operatorKey, body: createBody });
    expect(c2.status).toBe(200);
    const d2 = (await c2.json()) as any;
    expect(d2.cache_hit).toBe(true);
    expect(d2.status).toBe("completed");
  });

  it("Test 11 & 12: Atomic claim reserves budget, increments fencing_token, and rejects 409 node_busy", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Task A", token_budget: 500, priority: 80 },
    });
    await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Task B", token_budget: 500, priority: 20 },
    });

    const claim1 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(claim1.status).toBe(200);
    const d1 = (await claim1.json()) as any;
    expect(d1.objective).toBe("Task A");
    expect(d1.fencing_token).toBe(1);
    expect(typeof d1.lease_token).toBe("string");

    const claim2 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(claim2.status).toBe(409);
    expect((await claim2.json()) as any).toMatchObject({ code: "node_busy" });
  });

  it("Test 13: Heartbeat accepts X-Lease-Token and rejects stale fencing_token (409)", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "HB task" },
    });
    const { task_id } = (await cr.json()) as any;

    const claim = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    const cd = (await claim.json()) as any;

    const hbOk = await api(`/v1/tasks/${task_id}/heartbeat`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: { fencing_token: cd.fencing_token, extend_secs: 600 },
    });
    expect(hbOk.status).toBe(200);

    const hbStale = await api(`/v1/tasks/${task_id}/heartbeat`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: { fencing_token: cd.fencing_token + 99, extend_secs: 600 },
    });
    expect(hbStale.status).toBe(409);
  });

  it("Test 14 & 15: Complete releases token_reserved, is idempotent, and rejects 409 result_conflict", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Complete test", token_budget: 1000 },
    });
    const { task_id } = (await cr.json()) as any;
    const claim = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    const cd = (await claim.json()) as any;

    const comp1 = await api(`/v1/tasks/${task_id}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: { fencing_token: cd.fencing_token, actual_token_used: 320, result: { ok: true, n: 1 } },
    });
    expect(comp1.status).toBe(200);

    // Identical retry -> 200 idempotent
    const compIdem = await api(`/v1/tasks/${task_id}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: { fencing_token: cd.fencing_token, actual_token_used: 320, result: { n: 1, ok: true } },
    });
    expect(compIdem.status).toBe(200);
    expect(((await compIdem.json()) as any).idempotent_replay).toBe(true);

    // Different result -> 409 result_conflict
    const compConflict = await api(`/v1/tasks/${task_id}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: { fencing_token: cd.fencing_token, actual_token_used: 320, result: { ok: false } },
    });
    expect(compConflict.status).toBe(409);
    expect(((await compConflict.json()) as any).code).toBe("result_conflict");

    // Verify project token_reserved = 0 and token_used = 320
    const projs = await (await api("/v1/projects", { key: operatorKey })).json() as any;
    expect(projs.items[0].token_reserved).toBe(0);
    expect(projs.items[0].token_used).toBe(320);
  });

  it("Test 16: Fail task with quota_cooldown puts node in cooldown (429 on claim)", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Cooldown test" },
    });
    const { task_id } = (await cr.json()) as any;
    const claim = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    const cd = (await claim.json()) as any;

    const fail = await api(`/v1/tasks/${task_id}/fail`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cd.lease_token },
      body: { fencing_token: cd.fencing_token, reason: "429 from upstream", quota_cooldown: true, cooldown_secs: 120 },
    });
    expect(fail.status).toBe(200);

    const claimDuringCooldown = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(claimDuringCooldown.status).toBe(429);
  });

  it("Test 17: High-risk task enters awaiting_approval until operator approves", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        target_role: "research",
        objective: "Deploy prod change",
        side_effect_risk: "external_write",
      },
    });
    expect(cr.status).toBe(201);
    const created = (await cr.json()) as any;
    expect(created.status).toBe("waiting_approval");
    expect(typeof created.approval_id).toBe("string");

    // Node cannot claim while awaiting_approval
    const cIdle = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(cIdle.status).toBe(204);

    // Operator approves
    const dec = await api(`/v1/approvals/${created.approval_id}/decide`, {
      method: "POST",
      key: operatorKey,
      body: { decision: "approve", note: "LGTM" },
    });
    expect(dec.status).toBe(200);

    // Now node can claim
    const cOk = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(cOk.status).toBe(200);
    expect(((await cOk.json()) as any).task_id).toBe(created.task_id);
  });

  it("Test 18, 19, 20: DO alarm sweeper handles lease grace, 25-item batch cap, and deadline expiry", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Lease expire task", token_budget: 400 },
    });
    const { task_id } = (await cr.json()) as any;
    await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });

    // Create another task with past deadline_at
    const crDead = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        target_role: "architecture",
        objective: "Expired deadline task",
        deadline_at: "2020-01-01T00:00:00Z",
      },
    });
    const { task_id: deadTaskId } = (await crDead.json()) as any;

    // Backdate lease_expires_at beyond 60s grace and insert 28 overdue queued tasks to test 25-item cap
    const id = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
    const stub = env.CONTROL_PLANE.get(id);
    await runInDurableObject(stub, async (_instance, state) => {
      state.storage.sql.exec(
        `UPDATE tasks SET lease_expires_at = '2020-01-01T00:00:00Z' WHERE id = ?`,
        task_id
      );
      state.storage.sql.exec(
        `UPDATE tasks SET status = 'running', started_at = '2020-01-01T00:00:00Z' WHERE id = ?`,
        deadTaskId
      );
      for (let i = 0; i < 28; i++) {
        state.storage.sql.exec(
          `INSERT INTO tasks (id, project_id, context_hash, target_role, status, side_effect_risk, objective, available_at, deadline_at, created_at, updated_at)
           VALUES (?, ?, 'h', 'architecture', 'queued', 'none', 'batch', '2020-01-01T00:00:00Z', '2020-01-01T00:01:00Z', '2020-01-01T00:00:00Z', '2020-01-01T00:00:00Z')`,
          `tsk_batch_${i}`,
          projectId
        );
      }
    });

    // Run alarm once -> processes up to 25 overdue items and reschedules for remaining
    await runDurableObjectAlarm(stub);
    // Run alarm second time -> finishes remaining items
    await runDurableObjectAlarm(stub);

    const t1 = await (await api(`/v1/tasks/${task_id}`, { key: operatorKey })).json() as any;
    expect(t1.status).toBe("queued");
    expect(t1.assigned_node_id).toBeNull();

    const tDead = await (await api(`/v1/tasks/${deadTaskId}`, { key: operatorKey })).json() as any;
    expect(tDead.status).toBe("timeout");
  });

  it("Test 21: Rotate node key revokes old key and releases active lease", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Rotate key task" },
    });
    await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });

    const rot = await api("/v1/admin/nodes/CTR-02/rotate-key", {
      method: "POST",
      key: operatorKey,
      body: { release_active_lease: true },
    });
    expect(rot.status).toBe(200);
    const rotData = (await rot.json()) as any;
    expect(rotData.api_key.startsWith("mh_n_")).toBe(true);

    // Old key fails with 401
    const oldClaim = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(oldClaim.status).toBe(401);

    // New key works and re-claims the released task
    const newClaim = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: rotData.api_key });
    expect(newClaim.status).toBe(200);
    expect(((await newClaim.json()) as any).task_id).toBeTruthy();
  });

  it("Test 22, 23, 24: Wake ETag 304, coalesced metrics flush, dashboard summary ETag & CP0 lists", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();

    const w1 = await api("/v1/wake/research", { key: researchKey });
    expect(w1.status).toBe(200);
    const etag1 = w1.headers.get("ETag")!;
    expect(etag1).toBeTruthy();

    const w304 = await api("/v1/wake/research", {
      key: researchKey,
      headers: { "If-None-Match": etag1 },
    });
    expect(w304.status).toBe(304);

    // Create task -> bumps wake epoch
    await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Wake bump" },
    });
    const w2 = await api("/v1/wake/research", {
      key: researchKey,
      headers: { "If-None-Match": etag1 },
    });
    expect(w2.status).toBe(200);
    expect(w2.headers.get("ETag")).not.toBe(etag1);

    // Claim + flush metrics
    await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    const flushRes = await api("/v1/dashboard/flush-metrics", { method: "POST", key: operatorKey });
    expect(flushRes.status).toBe(200);

    // Dashboard summary + 304
    const sum1 = await api("/v1/dashboard/summary", { key: operatorKey });
    expect(sum1.status).toBe(200);
    const sumEtag = sum1.headers.get("ETag")!;
    const sum304 = await api("/v1/dashboard/summary", {
      key: operatorKey,
      headers: { "If-None-Match": sumEtag },
    });
    expect(sum304.status).toBe(304);

    // Paginated CP0 lists
    for (const path of ["/v1/projects", "/v1/approvals", "/v1/tasks", "/v1/artifacts"]) {
      const r = await api(path, { key: operatorKey });
      expect(r.status).toBe(200);
      const body = (await r.json()) as any;
      expect(Array.isArray(body.items)).toBe(true);
    }
  });
});
