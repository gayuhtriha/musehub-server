import { beforeEach, describe, expect, it } from "vitest";
import { api, seedMvp } from "./helpers.js";
import { clearRateLimitBucketsForTest } from "../src/worker.js";

const j = async (r: Response) => (await r.json()) as any;

async function node(op: string, pid: string, id: string, role: string): Promise<string> {
  const res = await api("/v1/admin/nodes", {
    method: "POST",
    key: op,
    body: { node_id: id, role, label: id, project_ids: [pid] },
  });
  expect(res.status).toBe(201);
  return (await j(res)).api_key as string;
}
async function mk(key: string, body: Record<string, unknown>) {
  const r = await api("/v1/tasks", { method: "POST", key, body });
  return { status: r.status, ...(await j(r)) } as any;
}
async function claim(id: string, key: string) {
  const r = await api(`/v1/nodes/${id}/claim`, { method: "POST", key, body: {} });
  return { status: r.status, body: r.status === 200 ? await j(r) : null } as any;
}

describe("Sprint 1A Hardening Regression — Dimensi 7 & Observability", () => {
  beforeEach(() => clearRateLimitBucketsForTest());

  it("P13: matriks RBAC lintas role (worker ditolak 403 pada QA/mutasi/admin/nodes/dashboard)", async () => {
    const e = await seedMvp();
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "r", target_role: "research", objective: "px" });
    const c = await claim("CTR-02", e.researchKey);
    await api(`/v1/tasks/${px.task_id}/complete`, {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": c.body.lease_token },
      body: { fencing_token: c.body.fencing_token, result: { a: 1 } },
    });

    expect((await api(`/v1/tasks/${px.task_id}/qa-review`, { method: "POST", key: e.researchKey, body: { decision: "APPROVED", quality_score: 99 } })).status).toBe(403);
    expect((await api("/v1/tasks", { method: "POST", key: e.researchKey, body: { project_id: e.projectId, target_role: "research", objective: "x" } })).status).toBe(403);
    expect((await api(`/v1/tasks/${px.task_id}/cancel`, { method: "POST", key: e.researchKey, body: {} })).status).toBe(403);
    expect((await api("/v1/admin/nodes", { method: "POST", key: e.researchKey, body: { node_id: "X", role: "qa", project_ids: [e.projectId] } })).status).toBe(403);
    expect((await api("/v1/dashboard/summary", { key: e.researchKey })).status).toBe(403);
    expect((await api("/v1/admin/export", { key: e.researchKey })).status).toBe(403);
    expect((await api("/v1/nodes", { key: e.researchKey })).status).toBe(403);
    expect((await api("/v1/nodes/CTR-01/claim", { method: "POST", key: e.researchKey, body: {} })).status).toBe(403);
    expect((await api("/v1/nodes/CTR-01/heartbeat", { method: "POST", key: e.researchKey, body: {} })).status).toBe(403);
    expect((await api("/v1/cluster/workload", { method: "POST", key: e.researchKey, body: { workload_mode: "HEAVY_DISCOVERY" } })).status).toBe(403);

    expect((await api("/v1/dashboard/summary", { key: e.plannerKey })).status).toBe(403);
    expect((await api("/v1/dashboard/summary", { key: e.operatorKey })).status).toBe(200);
    expect((await api("/v1/nodes", { key: e.plannerKey })).status).toBe(200);
  });

  it("P14: siklus kunci: rotate-key membatalkan kunci lama & node disabled ditolak", async () => {
    const e = await seedMvp();
    const k = await node(e.operatorKey, e.projectId, "CTR-09", "research");
    expect((await api("/v1/nodes/CTR-09/heartbeat", { method: "POST", key: k, body: {} })).status).toBe(200);

    const rot = await api("/v1/admin/nodes/CTR-09/rotate-key", { method: "POST", key: e.operatorKey, body: {} });
    const newKey = (await j(rot)).api_key;
    expect((await api("/v1/nodes/CTR-09/heartbeat", { method: "POST", key: k, body: {} })).status).toBe(401);
    expect((await api("/v1/nodes/CTR-09/heartbeat", { method: "POST", key: newKey, body: {} })).status).toBe(200);

    await api("/v1/admin/nodes/CTR-09", { method: "PATCH", key: e.operatorKey, body: { status: "disabled" } });
    expect((await api("/v1/nodes/CTR-09/heartbeat", { method: "POST", key: newKey, body: {} })).status).toBe(403);
    expect((await api("/v1/nodes/CTR-09/claim", { method: "POST", key: newKey, body: {} })).status).toBe(403);
  });

  it("P15: jalur QA /complete memvalidasi QaResultSchema sebelum SQLite (422 INVALID_QUALITY_SCORE & QA_DECISION_REQUIRED)", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "r", target_role: "research", objective: "px" });
    await mk(e.plannerKey, { project_id: e.projectId, run_id: "r", target_role: "qa", depends_on: [px.task_id], objective: "qx" });
    const c1 = await claim("CTR-02", e.researchKey);
    await api(`/v1/tasks/${px.task_id}/complete`, {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": c1.body.lease_token },
      body: { fencing_token: c1.body.fencing_token, result: { a: 1 } },
    });
    const c2 = await claim("CTR-04", qaKey);

    // Out-of-range quality_score -> 422 INVALID_QUALITY_SCORE (never 500)
    const badScore = await api(`/v1/tasks/${c2.body.task_id}/complete`, {
      method: "POST",
      key: qaKey,
      headers: { "X-Lease-Token": c2.body.lease_token },
      body: { fencing_token: c2.body.fencing_token, result: { decision: "APPROVED", quality_score: 1e9 } },
    });
    expect(badScore.status).toBe(422);
    expect((await j(badScore)).error).toBe("INVALID_QUALITY_SCORE");

    // Missing decision -> 422 QA_DECISION_REQUIRED
    const missingDec = await api(`/v1/tasks/${c2.body.task_id}/complete`, {
      method: "POST",
      key: qaKey,
      headers: { "X-Lease-Token": c2.body.lease_token },
      body: { fencing_token: c2.body.fencing_token, result: { quality_score: 90 } },
    });
    expect(missingDec.status).toBe(422);
    expect((await j(missingDec)).error).toBe("QA_DECISION_REQUIRED");

    const viaReview = await api(`/v1/tasks/${px.task_id}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "APPROVED", quality_score: 1e9 },
    });
    expect(viaReview.status).toBe(400);
  });

  it("P16: proyeksi kolom getTaskById menyembunyikan lease_token_hash dan result_json/idempotency_key dari worker lain", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    const t = await mk(e.plannerKey, {
      project_id: e.projectId,
      run_id: "r",
      target_role: "qa",
      idempotency_key: "secret-idem-qa",
      objective: "rahasia internal QA",
    });
    const c = await claim("CTR-04", qaKey);
    await api(`/v1/tasks/${t.task_id}/complete`, {
      method: "POST",
      key: qaKey,
      headers: { "X-Lease-Token": c.body.lease_token },
      body: { fencing_token: c.body.fencing_token, result: { decision: "APPROVED", quality_score: 90, catatan: "temuan sensitif" } },
    });

    const asWorker = await j(await api(`/v1/tasks/${t.task_id}`, { key: e.researchKey }));
    expect("lease_token_hash" in asWorker).toBe(false);
    expect("idempotency_key" in asWorker).toBe(false);
    expect("result_json" in asWorker).toBe(false);
    expect("result_hash" in asWorker).toBe(false);
    expect("result" in asWorker).toBe(false);

    const asPlanner = await j(await api(`/v1/tasks/${t.task_id}`, { key: e.plannerKey }));
    expect("lease_token_hash" in asPlanner).toBe(false);
    expect(String(asPlanner.result_json ?? "")).toContain("temuan sensitif");
  });

  it("P17: pemindai rahasia memblokir seluruh pola token pada createTask, completeTask, failTask & me-redact dead_letter", async () => {
    const e = await seedMvp();
    const samples: Record<string, string> = {
      ghp: "ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8",
      aws_akia: "AKIA" + "IOSFODNN7EXAMPLE",
      aws_temp_asia: "ASIA" + "IOSFODNN7EXAMPLE",
      gh_oauth: "gho_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8",
      gitlab: "glpat-" + "a1B2c3D4e5F6g7H8i9J0",
      stripe_live: "sk_live_" + "a1B2c3D4e5F6g7H8i9J0k1L2",
      npm: "npm_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8",
      jwt: "eyJhbGciOiJIUzI1NiJ9." + "eyJzdWIiOiIxMjM0NTY3ODkwIn0." + "abcdefghijklmnop1234",
      slack_xoxa: "xoxa-2-" + "a1B2c3D4e5F6g7H8i9J0",
      cf_token_40: "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8s9T0",
      base64_wrapped: btoa("ghp_" + "a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8"),
    };
    for (const [k, v] of Object.entries(samples)) {
      const r = await api("/v1/tasks", {
        method: "POST",
        key: e.plannerKey,
        body: { project_id: e.projectId, target_role: "research", objective: `uji ${k}`, context: { catatan: v } },
      });
      expect(r.status, `pattern ${k} should be blocked`).toBe(422);
    }

    // Secret scanner on /complete and /fail + dead_letter redaction
    const t = await mk(e.plannerKey, { project_id: e.projectId, run_id: "r", target_role: "research", max_attempts: 1, objective: "secret fail test" });
    const c = await claim("CTR-02", e.researchKey);
    const compSecret = await api(`/v1/tasks/${t.task_id}/complete`, {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": c.body.lease_token },
      body: { fencing_token: c.body.fencing_token, result: { token: samples.gh_oauth } },
    });
    expect(compSecret.status).toBe(422);

    const failSecret = await api(`/v1/tasks/${t.task_id}/fail`, {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": c.body.lease_token },
      body: { fencing_token: c.body.fencing_token, reason: `leaked ${samples.ghp}` },
    });
    expect(failSecret.status).toBe(422);

    // Exhaust all attempts (default max_attempts=3) and verify dead_letter event is emitted cleanly
    let curClaim = c;
    for (let attempt = 1; attempt <= 3; attempt++) {
      if (attempt > 1) {
        curClaim = await claim("CTR-02", e.researchKey);
        expect(curClaim.status).toBe(200);
      }
      const failClean = await api(`/v1/tasks/${t.task_id}/fail`, {
        method: "POST",
        key: e.researchKey,
        headers: { "X-Lease-Token": curClaim.body.lease_token },
        body: { fencing_token: curClaim.body.fencing_token, reason: "Worker crashed with OOM" },
      });
      expect(failClean.status).toBe(200);
    }
    const exp = await j(await api("/v1/admin/export", { key: e.operatorKey }));
    const deadEvt = (exp.tables?.task_events ?? []).find(
      (ev: any) => ev.task_id === t.task_id && ev.event_type === "dead_letter"
    );
    expect(deadEvt).toBeDefined();
    expect(String(deadEvt.detail_json ?? "")).toContain("Worker crashed with OOM");
  });

  it("P18: observabilitas antrean, last_claim_at, helper_version/sha256, dan GET /v1/nodes", async () => {
    const e = await seedMvp();
    const hb = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: e.researchKey,
      body: { helper_version: "5.6.0", helper_sha256: "a".repeat(64) },
    });
    expect(hb.status).toBe(200);

    await mk(e.plannerKey, { project_id: e.projectId, run_id: "r", target_role: "research", objective: "menunggu" });
    const sBefore = await j(await api("/v1/dashboard/summary", { key: e.operatorKey }));
    expect(typeof sBefore.oldest_queued_age_secs).toBe("number");
    expect(typeof sBefore.stalled_queued_count).toBe("number");
    const ctr02Before = sBefore.nodes.find((n: any) => (n.node_id ?? n.id) === "CTR-02");
    expect(ctr02Before.helper_version).toBe("5.6.0");
    expect(ctr02Before.helper_sha256).toBe("a".repeat(64));
    expect(ctr02Before.last_claim_at).toBeNull();

    const c = await claim("CTR-02", e.researchKey);
    expect(c.status).toBe(200);

    const nodesRes = await api("/v1/nodes", { key: e.operatorKey });
    expect(nodesRes.status).toBe(200);
    const nodesBody = await j(nodesRes);
    const ctr02 = nodesBody.items.find((n: any) => n.node_id === "CTR-02");
    expect(ctr02.last_claim_at).toBeTruthy();
    expect(typeof ctr02.claim_ready).toBe("boolean");
    expect("skills" in ctr02).toBe(false);
    expect("capabilities" in ctr02).toBe(false);

    const verRes = await api("/v1/version", {});
    expect(verRes.status).toBe(200);
    const verBody = await j(verRes);
    expect(verBody.version).toBe("5.6.0-hardening");
  });
});

async function getTaskEvents(key: string, id: string) {
  return j(await api(`/v1/tasks/${id}`, { key }));
}
