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
async function complete(key: string, c: any, result: unknown) {
  const r = await api(`/v1/tasks/${c.task_id}/complete`, {
    method: "POST",
    key,
    headers: { "X-Lease-Token": c.lease_token },
    body: { fencing_token: c.fencing_token, result },
  });
  return { status: r.status, body: await j(r) } as any;
}
const get = async (key: string, id: string) => j(await api(`/v1/tasks/${id}`, { key }));

describe("Sprint 1A Hardening Regression — Core P0/P1 Probes", () => {
  beforeEach(() => clearRateLimitBucketsForTest());

  it("PROBE-1: QA write-back via result.reviewed_task_id wajib ada di task_dependencies & satu scope run", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    await node(e.operatorKey, e.projectId, "CTR-03", "architecture");
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "research", objective: "px" });
    const qx = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "qa", depends_on: [px.task_id], objective: "qx" });
    const py = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_y", target_role: "research", objective: "py", priority: 10 });
    const dy = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_y", target_role: "architecture", depends_on: [py.task_id], objective: "dy" });
    expect(dy.status).toBe("blocked");

    const c1 = await claim("CTR-02", e.researchKey);
    expect(c1.body.task_id).toBe(px.task_id);
    await complete(e.researchKey, c1.body, { draft: 1 });

    const c2 = await claim("CTR-04", qaKey);
    expect(c2.body.task_id).toBe(qx.task_id);
    const hijacked = await complete(qaKey, c2.body, {
      decision: "APPROVED",
      quality_score: 95,
      reviewed_task_id: py.task_id,
    });
    expect(hijacked.status).toBe(422);
    expect(hijacked.body.error).toBe("QA_TARGET_NOT_A_DEPENDENCY");

    // Verify py & dy were not touched
    expect((await get(e.operatorKey, py.task_id)).status).toBe("queued");
    expect((await get(e.operatorKey, dy.task_id)).status).toBe("blocked");

    // Completing legitimately targeting px succeeds
    const legitimate = await complete(qaKey, c2.body, {
      decision: "APPROVED",
      quality_score: 95,
      reviewed_task_id: px.task_id,
    });
    expect(legitimate.status).toBe(200);
    expect((await get(e.operatorKey, px.task_id)).status).toBe("approved");
  });

  it("PROBE-2: ambang mutu ditentukan server-side (min_quality_threshold=0 tidak menurunkan threshold)", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "research", objective: "px" });
    const c1 = await claim("CTR-02", e.researchKey);
    await complete(e.researchKey, c1.body, { draft: 1 });

    const r = await api(`/v1/tasks/${px.task_id}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "APPROVED", quality_score: 5, min_quality_threshold: 0 },
    });
    const b = await j(r);
    expect(r.status).toBe(422);
    expect(b.error).toBe("QUALITY_SCORE_BELOW_THRESHOLD");
    expect(b.min_quality_threshold).toBe(80);
  });

  it("PROBE-3: replay /complete pada task QA yang sudah approved bersifat idempotent (200)", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "research", objective: "px" });
    await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "qa", depends_on: [px.task_id], objective: "qx" });
    const c1 = await claim("CTR-02", e.researchKey);
    await complete(e.researchKey, c1.body, { draft: 1 });
    const c2 = await claim("CTR-04", qaKey);
    const res = { decision: "APPROVED", quality_score: 90 };
    const first = await complete(qaKey, c2.body, res);
    const replay = await complete(qaKey, c2.body, res);
    expect(first.status).toBe(200);
    expect(replay.status).toBe(200);
    expect(replay.body.idempotent_replay).toBe(true);
  });

  it("PROBE-4: approval dapat dicabut lewat REVISION_REQUESTED maupun REJECTED (downstream kembali blocked)", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    const archKey = await node(e.operatorKey, e.projectId, "CTR-03", "architecture");
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "research", objective: "px" });
    const d = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "architecture", depends_on: [px.task_id], objective: "d" });
    const c1 = await claim("CTR-02", e.researchKey);
    await complete(e.researchKey, c1.body, { draft: 1 });
    expect((await api(`/v1/tasks/${px.task_id}/qa-review`, { method: "POST", key: qaKey, body: { decision: "APPROVED", quality_score: 92 } })).status).toBe(200);
    expect((await get(e.operatorKey, d.task_id)).status).toBe("queued");

    // 1. Revoke via REVISION_REQUESTED
    const rev = await api(`/v1/tasks/${px.task_id}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "REVISION_REQUESTED", quality_score: 40 },
    });
    expect(rev.status).toBe(200);
    const pxNow = await get(e.operatorKey, px.task_id);
    expect(pxNow.status).toBe("queued");
    expect(pxNow.qa_status).toBe("revision_requested");
    expect((await get(e.operatorKey, d.task_id)).status).toBe("blocked");
    const cd1 = await claim("CTR-03", archKey);
    expect(cd1.status).toBe(204);

    // 2. Re-complete, re-approve, then revoke via REJECTED
    const c2 = await claim("CTR-02", e.researchKey);
    expect(c2.status).toBe(200);
    await complete(e.researchKey, c2.body, { draft: 2 });
    expect((await api(`/v1/tasks/${px.task_id}/qa-review`, { method: "POST", key: qaKey, body: { decision: "APPROVED", quality_score: 91 } })).status).toBe(200);
    expect((await get(e.operatorKey, d.task_id)).status).toBe("queued");

    const rej = await api(`/v1/tasks/${px.task_id}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "REJECTED", quality_score: 20, notes: "Fabricated citations" },
    });
    expect(rej.status).toBe(200);
    const pxRej = await get(e.operatorKey, px.task_id);
    expect(pxRej.status).toBe("failed");
    expect(pxRej.qa_status).toBe("rejected");
    expect((await get(e.operatorKey, d.task_id)).status).toBe("blocked");
    const cd2 = await claim("CTR-03", archKey);
    expect(cd2.status).toBe(204);
  });

  it("PROBE-5a: upload artifact menolak run_id mismatch (400 RUN_ID_MISMATCH)", async () => {
    const e = await seedMvp();
    const t = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_a", target_role: "research", objective: "t" });
    const c = await claim("CTR-02", e.researchKey);
    expect(c.status).toBe(200);
    const up = await api("/v1/artifacts", {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": c.body.lease_token },
      body: {
        project_id: e.projectId,
        task_id: t.task_id,
        run_id: "run_b",
        kind: "report",
        title: "x.md",
        mime_type: "text/markdown",
        content_base64: btoa("hi"),
        summary: "",
      },
    });
    expect(up.status).toBe(400);
    expect((await j(up)).error).toBe("RUN_ID_MISMATCH");
  });

  it("PROBE-5b: upload artifact wajib memiliki active lease (409 ARTIFACT_UPLOAD_REQUIRES_ACTIVE_LEASE) & inherit task.run_id", async () => {
    const e = await seedMvp();
    const t = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_a", target_role: "research", objective: "t" });
    const unleased = await api("/v1/artifacts", {
      method: "POST",
      key: e.researchKey,
      body: {
        project_id: e.projectId,
        task_id: t.task_id,
        kind: "report",
        title: "x.md",
        mime_type: "text/markdown",
        content_base64: btoa("hi"),
        summary: "",
      },
    });
    expect(unleased.status).toBe(409);
    expect((await j(unleased)).error).toBe("ARTIFACT_UPLOAD_REQUIRES_ACTIVE_LEASE");

    const c = await claim("CTR-02", e.researchKey);
    expect(c.status).toBe(200);
    const leased = await api("/v1/artifacts", {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": c.body.lease_token },
      body: {
        project_id: e.projectId,
        task_id: t.task_id,
        kind: "report",
        title: "x.md",
        mime_type: "text/markdown",
        content_base64: btoa("hi"),
        summary: "",
      },
    });
    expect(leased.status).toBe(201);
    const ub = await j(leased);
    const meta = await j(await api(`/v1/artifacts/${ub.artifact_id}`, { key: e.operatorKey }));
    expect(meta.run_id).toBe("run_a");
  });

  it("PROBE-6: idempotency_key di-scope per (project_id, run_id)", async () => {
    const e = await seedMvp();
    const a = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_a", target_role: "research", objective: "a", idempotency_key: "stage1" });
    const b = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_b", target_role: "research", objective: "b", idempotency_key: "stage1" });
    const listB = await j(await api(`/v1/tasks?run_id=run_b`, { key: e.operatorKey }));
    expect(a.status).toBe("queued");
    expect(b.status).toBe("queued");
    expect(b.idempotent_replay).toBeUndefined();
    expect(b.task_id).not.toBe(a.task_id);
    expect(listB.items.length).toBe(1);
  });

  it("PROBE-7: cache diisolasi per run_id & hanya hit untuk task yang sudah qa_status=approved", async () => {
    const e = await seedMvp();
    const body = { project_id: e.projectId, target_role: "research", objective: "sama", context: { k: 1 }, allow_cache: true };
    const a = await mk(e.plannerKey, { ...body, run_id: "run_a" });
    const c = await claim("CTR-02", e.researchKey);
    await complete(e.researchKey, c.body, { secret_of_run_a: "angka-A" });

    // Same project, different run_id -> never leaks run_a cache
    const b = await mk(e.plannerKey, { ...body, run_id: "run_b" });
    expect(b.status).toBe("queued");
    expect(Boolean(b.cache_hit)).toBe(false);
    expect(b.task_id).not.toBe(a.task_id);

    // Same run_a BEFORE qa_status=approved -> also no cache hit
    const a2Unapproved = await mk(e.plannerKey, { ...body, run_id: "run_a" });
    expect(a2Unapproved.status).toBe("queued");
    expect(Boolean(a2Unapproved.cache_hit)).toBe(false);
  });

  it("PROBE-8: dependensi lintas run dan parent_task_id lintas run ditolak 422 CROSS_RUN_DEPENDENCY_FORBIDDEN", async () => {
    const e = await seedMvp();
    const a = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_a", target_role: "research", objective: "a" });
    const b = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_b", target_role: "research", depends_on: [a.task_id], objective: "b" });
    expect(b.status).toBe(422);
    expect(b.error).toBe("CROSS_RUN_DEPENDENCY_FORBIDDEN");

    const c = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_b", target_role: "research", parent_task_id: a.task_id, objective: "c" });
    expect(c.status).toBe(422);
    expect(c.error).toBe("CROSS_RUN_DEPENDENCY_FORBIDDEN");
  });

  it("PROBE-9: bebas starvation LIMIT 25 saat 25 task awal membutuhkan skill langka", async () => {
    const e = await seedMvp();
    for (let i = 0; i < 25; i++) {
      await mk(e.plannerKey, {
        project_id: e.projectId,
        run_id: "r",
        target_role: "research",
        objective: `skill-${i}`,
        priority: 90,
        required_skills: ["rare_skill"],
      });
    }
    const easy = await mk(e.plannerKey, { project_id: e.projectId, run_id: "r", target_role: "research", objective: "mudah", priority: 10 });
    const c1 = await claim("CTR-02", e.researchKey);
    expect(c1.status).toBe(200);
    expect(c1.body.task_id).toBe(easy.task_id);
  });

  it("PROBE-10: task QA/planner tidak bisa di-failover ke role 'failover' dan worker non-QA ditolak 403", async () => {
    const e = await seedMvp();
    const qaKey = await node(e.operatorKey, e.projectId, "CTR-04", "qa");
    const foKey = await node(e.operatorKey, e.projectId, "CTR-09", "failover");
    const px = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "research", objective: "px" });
    const qx = await mk(e.plannerKey, { project_id: e.projectId, run_id: "run_x", target_role: "qa", depends_on: [px.task_id], objective: "qx" });
    const c1 = await claim("CTR-02", e.researchKey);
    await complete(e.researchKey, c1.body, { draft: 1 });

    const cq = await claim("CTR-04", qaKey);
    await api(`/v1/tasks/${qx.task_id}/fail`, {
      method: "POST",
      key: qaKey,
      headers: { "X-Lease-Token": cq.body.lease_token },
      body: { fencing_token: cq.body.fencing_token, reason: "x" },
    });

    const cf = await claim("CTR-09", foKey);
    expect(cf.status).toBe(204);
    expect((await get(e.operatorKey, px.task_id)).status).toBe("completed");
  });

  it("PROBE-11: workstream dipisahkan dari run_id pada POST /v1/memory/search", async () => {
    const e = await seedMvp();
    const m = await j(
      await api("/v1/memory/propose", {
        method: "POST",
        key: e.operatorKey,
        body: {
          project_id: e.projectId,
          run_id: "run_a",
          workstream: "infographic",
          scope: "project",
          memory_type: "decision",
          title: "Tips caption",
          summary_compact: "Caption pendek lebih baik",
          content: "Caption pendek lebih baik untuk infografik.",
        },
      })
    );
    expect((await api(`/v1/memory/${m.memory_id}/promote`, { method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test" } })).status).toBe(200);

    const s1 = await j(await api("/v1/memory/search", { method: "POST", key: e.researchKey, body: { project_id: e.projectId, query: "caption pendek", workstream: "infographic" } }));
    const s2 = await j(await api("/v1/memory/search", { method: "POST", key: e.researchKey, body: { project_id: e.projectId, query: "caption pendek", filters: { run_id: "run_a" } } }));
    const s3Res = await api("/v1/memory/search", { method: "POST", key: e.researchKey, body: { project_id: e.projectId, query: "caption pendek", workstream: "infographic", filters: { run_id: "run_a" } } });
    const s3 = await j(s3Res);

    expect(s1.items.length).toBe(1);
    expect(s2.items.length).toBe(1);
    expect(s3Res.status).toBe(200);
    expect(s3.items.length).toBe(1);
  });

  it("PROBE-12a: worker biasa ditolak 403, planner wajib approval_note lalu boleh promote ke shared_skill", async () => {
    const e = await seedMvp();
    const m = await j(
      await api("/v1/memory/propose", {
        method: "POST",
        key: e.operatorKey,
        body: {
          project_id: e.projectId,
          workstream: "w",
          scope: "project",
          memory_type: "decision",
          title: "SOP",
          summary_compact: "Ringkas",
          content: "Gunakan struktur 3 bagian.",
        },
      })
    );
    const workerAttempt = await api(`/v1/memory/${m.memory_id}/promote`, {
      method: "POST",
      key: e.researchKey,
      body: { scope: "shared_skill", approval_note: "ACC GAYUH WA" },
    });
    expect(workerAttempt.status).toBe(403);

    const plannerNoNote = await api(`/v1/memory/${m.memory_id}/promote`, {
      method: "POST",
      key: e.plannerKey,
      body: { scope: "shared_skill" },
    });
    expect(plannerNoNote.status).toBe(400);

    const plannerOk = await api(`/v1/memory/${m.memory_id}/promote`, {
      method: "POST",
      key: e.plannerKey,
      body: { scope: "shared_skill", approval_note: "ACC GAYUH WA 2026-12-27" },
    });
    expect(plannerOk.status).toBe(200);
  });

  it("PROBE-12b: operator pun ditolak 422 saat promote ke shared_skill jika memuat run_id/mission_id/email/telepon", async () => {
    const e = await seedMvp();
    const m = await j(
      await api("/v1/memory/propose", {
        method: "POST",
        key: e.operatorKey,
        body: {
          project_id: e.projectId,
          run_id: "run_par_b_03",
          workstream: "w",
          scope: "project",
          memory_type: "decision",
          title: "Pelajaran",
          summary_compact: "Kontak klien siti.rahma@contoh.co.id",
          content: "Dari run_par_b_03 misi msn_c5909d6abce70afb hubungi siti.rahma@contoh.co.id atau +62 812-3456-7890.",
        },
      })
    );
    const p = await api(`/v1/memory/${m.memory_id}/promote`, {
      method: "POST",
      key: e.operatorKey,
      body: { scope: "shared_skill" },
    });
    expect(p.status).toBe(422);
  });
});
