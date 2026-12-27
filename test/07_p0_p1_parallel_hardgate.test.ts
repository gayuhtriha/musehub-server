import { beforeEach, describe, expect, it } from "vitest";
import { api, seedMvp } from "./helpers.js";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { sha256Hex } from "../packages/protocol/src/index.js";

async function registerTestNode(operatorKey: string, projectId: string, id: string, role: string, label: string, skills: string[] = []): Promise<string> {
  const res = await api("/v1/admin/nodes", {
    method: "POST",
    key: operatorKey,
    body: { node_id: id, role, label, project_ids: [projectId] },
  });
  expect(res.status).toBe(201);
  const body = (await res.json()) as { api_key: string };
  if (skills.length > 0) {
    const hb = await api(`/v1/nodes/${id}/heartbeat`, {
      method: "POST",
      key: body.api_key,
      body: { skills },
    });
    expect(hb.status).toBe(200);
  }
  return body.api_key;
}

describe("P0–P1 Pre-Audit & Parallel Run Hard-Gate Suite", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 52 (P0.1 + P0.2): Atomic QA write-back via /complete unblocks CTR-03 and hard-gate prevents premature claim", async () => {
    const env = await seedMvp();
    const archKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-03", "architecture", "Architecture", ["html_to_image"]);
    const qaKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-04", "qa", "Validator QA");
    const runId = "run_pilot_hardgate_01";

    // 1. Create producer task (CTR-02)
    const tProdRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "research",
        objective: "Riset blueprint konten",
        context_hash: await sha256Hex("prod-1"),
      },
    });
    expect(tProdRes.status).toBe(201);
    const tProd = (await tProdRes.json()) as { task_id: string; status: string };
    expect(tProd.status).toBe("queued");

    // 2. Create QA task (CTR-04) depending on tProd -> must be blocked initially
    const tQa1Res = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "qa",
        depends_on: [tProd.task_id],
        objective: "Audit blueprint CTR-02",
        context_hash: await sha256Hex("qa-1"),
      },
    });
    expect(tQa1Res.status).toBe(201);
    const tQa1 = (await tQa1Res.json()) as { task_id: string; status: string };
    expect(tQa1.status).toBe("blocked");

    // 3. Create downstream task (CTR-03) depending on tProd (requires QA approval)
    const tArchRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "architecture",
        depends_on: [tProd.task_id],
        required_skills: ["html_to_image"],
        objective: "Render visual aset berdasarkan blueprint approved",
        context_hash: await sha256Hex("arch-1"),
      },
    });
    expect(tArchRes.status).toBe(201);
    const tArch = (await tArchRes.json()) as { task_id: string; status: string };
    expect(tArch.status).toBe("blocked");

    // Hard-gate: CTR-03 & CTR-04 cannot claim anything yet
    const prematureArchClaim = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: archKey, body: {} });
    expect(prematureArchClaim.status).toBe(204);
    const prematureQaClaim = await api("/v1/nodes/CTR-04/claim", { method: "POST", key: qaKey, body: {} });
    expect(prematureQaClaim.status).toBe(204);

    // 4. CTR-02 claims & completes tProd -> tQa1 (target_role == 'qa') unblocks to queued, tArch stays blocked!
    const cProd = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: env.researchKey, body: {} });
    expect(cProd.status).toBe(200);
    const cProdBody = (await cProd.json()) as { task_id: string; fencing_token: number; lease_token: string };
    expect(cProdBody.task_id).toBe(tProd.task_id);

    const compProd = await api(`/v1/tasks/${tProd.task_id}/complete`, {
      method: "POST",
      key: env.researchKey,
      headers: { "X-Lease-Token": cProdBody.lease_token },
      body: {
        fencing_token: cProdBody.fencing_token,
        result: { blueprint: "ok" },
      },
    });
    expect(compProd.status).toBe(200);

    // Verify via batch-status: tQa1 is queued, tArch is still blocked (waiting QA approval)
    const bs1 = await api("/v1/tasks/batch-status", {
      method: "POST",
      key: env.plannerKey,
      body: { task_ids: [tProd.task_id, tQa1.task_id, tArch.task_id], run_id: runId },
    });
    expect(bs1.status).toBe(200);
    const bs1Body = (await bs1.json()) as { items: Array<{ id: string; status: string; qa_status: string }> };
    const map1 = Object.fromEntries(bs1Body.items.map((t) => [t.id, t]));
    expect(map1[tProd.task_id]!.status).toBe("completed");
    expect(map1[tQa1.task_id]!.status).toBe("queued");
    expect(map1[tArch.task_id]!.status).toBe("blocked");

    // Hard-gate: CTR-03 still cannot claim before CTR-04 approves!
    const stillBlockedArch = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: archKey, body: {} });
    expect(stillBlockedArch.status).toBe(204);

    // 5. CTR-04 claims tQa1 and completes with decision: "APPROVED", quality_score: 92.0
    const cQa1 = await api("/v1/nodes/CTR-04/claim", { method: "POST", key: qaKey, body: {} });
    expect(cQa1.status).toBe(200);
    const cQa1Body = (await cQa1.json()) as { task_id: string; fencing_token: number; lease_token: string };
    expect(cQa1Body.task_id).toBe(tQa1.task_id);

    const compQa1 = await api(`/v1/tasks/${tQa1.task_id}/complete`, {
      method: "POST",
      key: qaKey,
      headers: { "X-Lease-Token": cQa1Body.lease_token },
      body: {
        fencing_token: cQa1Body.fencing_token,
        result: {
          decision: "APPROVED",
          quality_score: 92.0,
          feedback: "Blueprint sangat tajam dan sesuai SOP.",
        },
      },
    });
    expect(compQa1.status).toBe(200);

    // Verify atomic QA write-back onto tProd AND automatic unblocking of tArch!
    const bs2 = await api("/v1/tasks/batch-status", {
      method: "POST",
      key: env.plannerKey,
      body: { task_ids: [tProd.task_id, tQa1.task_id, tArch.task_id], run_id: runId },
    });
    expect(bs2.status).toBe(200);
    const bs2Body = (await bs2.json()) as { items: Array<{ id: string; status: string; qa_status: string; quality_score: number | null }> };
    const map2 = Object.fromEntries(bs2Body.items.map((t) => [t.id, t]));
    expect(map2[tProd.task_id]!.status).toBe("approved");
    expect(map2[tProd.task_id]!.qa_status).toBe("approved");
    expect(map2[tProd.task_id]!.quality_score).toBe(92.0);
    expect(map2[tArch.task_id]!.status).toBe("queued");

    // CTR-03 can now claim tArch!
    const cArch = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: archKey, body: {} });
    expect(cArch.status).toBe(200);
    const cArchBody = (await cArch.json()) as { task_id: string };
    expect(cArchBody.task_id).toBe(tArch.task_id);
  });

  it("Test 53 (P0.3): Planner (CTR-01) can cancel/supersede tasks and GET /v1/tasks filters run_id & terminal states", async () => {
    const env = await seedMvp();
    const runId = "run_cancel_test";

    const t1Res = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "research",
        objective: "Old stale task",
        context_hash: await sha256Hex("stale-1"),
      },
    });
    const t1 = (await t1Res.json()) as { task_id: string };

    const t2Res = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "research",
        objective: "New replacement task",
        context_hash: await sha256Hex("fresh-2"),
      },
    });
    const t2 = (await t2Res.json()) as { task_id: string };

    // Non-planner node cannot cancel
    const forbidden = await api(`/v1/tasks/${t1.task_id}/cancel`, {
      method: "POST",
      key: env.researchKey,
      body: { status: "superseded", reason: "unauthorized" },
    });
    expect(forbidden.status).toBe(403);

    // Planner (CTR-01) supersedes t1
    const supRes = await api(`/v1/tasks/${t1.task_id}/cancel`, {
      method: "POST",
      key: env.plannerKey,
      body: {
        status: "superseded",
        superseded_by_task_id: t2.task_id,
        reason: "Digantikan tiket baru P3.9",
      },
    });
    expect(supRes.status).toBe(200);
    const supBody = (await supRes.json()) as { status: string };
    expect(supBody.status).toBe("superseded");

    // Default GET /v1/tasks excludes superseded/cancelled
    const listDefault = await api(`/v1/tasks?run_id=${runId}`, { key: env.plannerKey });
    expect(listDefault.status).toBe(200);
    const defaultData = (await listDefault.json()) as { items: Array<{ id: string; status: string }> };
    expect(defaultData.items.map((t) => t.id)).toEqual([t2.task_id]);

    // include_terminal=true reveals superseded task
    const listAll = await api(`/v1/tasks?run_id=${runId}&include_terminal=true`, { key: env.plannerKey });
    expect(listAll.status).toBe(200);
    const allData = (await listAll.json()) as { items: Array<{ id: string; status: string }> };
    expect(allData.items.length).toBe(2);
  });

  it("Test 54 (P0.4 + P1.6): Concurrent dual-run isolation (tasks, R2 keys, memory) and async heartbeat progress", async () => {
    const env = await seedMvp();
    const archKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-03", "architecture", "Architecture", ["html_to_image"]);

    // Create two concurrent runs: run_A and run_B
    const tARes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: "run_A",
        target_role: "architecture",
        required_skills: ["html_to_image"],
        objective: "Render Run A",
        context_hash: await sha256Hex("run-a"),
      },
    });
    const tA = (await tARes.json()) as { task_id: string };

    const tBRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: "run_B",
        target_role: "research",
        objective: "Research Run B",
        context_hash: await sha256Hex("run-b"),
      },
    });
    const tB = (await tBRes.json()) as { task_id: string };

    // Claim tA on CTR-03 and send async heartbeat with phase & progress_pct
    const cA = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: archKey, body: {} });
    expect(cA.status).toBe(200);
    const cABody = (await cA.json()) as { task_id: string; run_id: string; fencing_token: number; lease_token: string };
    expect(cABody.task_id).toBe(tA.task_id);
    expect(cABody.run_id).toBe("run_A");

    const hbRes = await api(`/v1/tasks/${tA.task_id}/heartbeat`, {
      method: "POST",
      key: archKey,
      headers: { "X-Lease-Token": cABody.lease_token },
      body: {
        fencing_token: cABody.fencing_token,
        extend_secs: 600,
        phase: "rendering",
        progress_pct: 65,
        progress_note: "Rendering slide 3/5",
      },
    });
    expect(hbRes.status).toBe(200);
    const hbBody = (await hbRes.json()) as { phase: string; progress_pct: number };
    expect(hbBody.phase).toBe("rendering");
    expect(hbBody.progress_pct).toBe(65);

    // Check R2 upload-url key namespacing includes runs/run_A
    const upUrlRes = await api("/v1/artifacts/upload-url", {
      method: "POST",
      key: archKey,
      body: {
        project_id: env.projectId,
        task_id: tA.task_id,
        run_id: "run_A",
        target_type: "artifact",
        kind: "image",
        title: "Slide A",
        mime_type: "image/png",
        size_bytes: 1024,
        summary: "Slide A PNG",
      },
    });
    expect(upUrlRes.status).toBe(201);
    const upUrlBody = (await upUrlRes.json()) as { storage_key: string; run_id: string };
    expect(upUrlBody.storage_key).toContain(`projects/${env.projectId}/runs/run_A/artifacts/`);

    // Propose & promote memory scoped to run_A and verify search isolation for run_B
    const memA = await api("/v1/memory/propose", {
      method: "POST",
      key: archKey,
      body: {
        project_id: env.projectId,
        run_id: "run_A",
        workstream: "visual",
        scope: "project",
        memory_type: "decision",
        title: "Palet Run A",
        summary_compact: "Gunakan palet warna khusus Run A",
        content: "Detail palet warna khusus Run A",
        source_task_id: tA.task_id,
        confidence: 0.9,
      },
    });
    expect(memA.status).toBe(201);
    const memABody = (await memA.json()) as { memory_id: string };
    const promA = await api(`/v1/memory/${memABody.memory_id}/promote`, {
      method: "POST",
      key: env.plannerKey,
      body: { approval_note: "ACC GAYUH WA test", status: "active", reason: "promote run A" },
    });
    expect(promA.status).toBe(200);

    const searchRunB = await api("/v1/memory/search", {
      method: "POST",
      key: env.researchKey,
      body: {
        project_id: env.projectId,
        query: "palet warna khusus Run A",
        filters: { run_id: "run_B" },
      },
    });
    expect(searchRunB.status).toBe(200);
    const searchRunBBody = (await searchRunB.json()) as { items: unknown[] };
    expect(searchRunBBody.items.length).toBe(0);

    const searchRunA = await api("/v1/memory/search", {
      method: "POST",
      key: env.researchKey,
      body: {
        project_id: env.projectId,
        query: "palet warna khusus Run A",
        filters: { run_id: "run_A" },
      },
    });
    expect(searchRunA.status).toBe(200);
    const searchRunABody = (await searchRunA.json()) as { items: Array<{ id: string }> };
    expect(searchRunABody.items.map((r) => r.id)).toContain(memABody.memory_id);

    // Batch status filtered by run_id only returns tasks in that run
    const batchA = await api("/v1/tasks/batch-status", {
      method: "POST",
      key: env.plannerKey,
      body: { task_ids: [tA.task_id, tB.task_id], run_id: "run_A" },
    });
    expect(batchA.status).toBe(200);
    const batchABody = (await batchA.json()) as { items: Array<{ id: string }> };
    expect(batchABody.items.map((t) => t.id)).toEqual([tA.task_id]);
  });

  it("Test 55 (P0.1b): 5-stage parallel dual-run (Stage 0 completed ingestion -> Stage 1 auto-queued -> Stage 2 QA -> Stage 3 -> Stage 4) + depends_on/blocked_reason observability", async () => {
    const env = await seedMvp();
    const archKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-03", "architecture", "Architecture", ["html_to_image"]);
    const qaKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-04", "qa", "Validator QA");

    const runs = ["run_par_a_01", "run_par_b_01"];
    const stage0Tasks: Record<string, string> = {};
    const stage1Tasks: Record<string, string> = {};
    const stage2Tasks: Record<string, string> = {};
    const stage3Tasks: Record<string, string> = {};
    const stage4Tasks: Record<string, string> = {};

    // Stage 0: Create and complete ingestion tasks (planner, qa_status=pending, quality_score=null) BEFORE Stage 1 is created
    for (const runId of runs) {
      const s0Res = await api("/v1/tasks", {
        method: "POST",
        key: env.operatorKey,
        body: {
          project_id: env.projectId,
          run_id: runId,
          target_role: "planner",
          objective: `Stage 0 Ingesti ${runId}`,
          context: { stage: "ingestion", require_qa_gate: false },
          context_hash: await sha256Hex(`s0-${runId}`),
        },
      });
      expect(s0Res.status).toBe(201);
      const s0 = (await s0Res.json()) as { task_id: string; status: string };
      stage0Tasks[runId] = s0.task_id;

      const c0 = await api("/v1/nodes/CTR-01/claim", { method: "POST", key: env.plannerKey, body: {} });
      expect(c0.status).toBe(200);
      const c0Body = (await c0.json()) as { task_id: string; fencing_token: number; lease_token: string };
      const comp0 = await api(`/v1/tasks/${c0Body.task_id}/complete`, {
        method: "POST",
        key: env.plannerKey,
        headers: { "X-Lease-Token": c0Body.lease_token },
        body: { fencing_token: c0Body.fencing_token, result: { ingested: true } },
      });
      expect(comp0.status).toBe(200);
    }

    // Stage 1 (CTR-02), Stage 2 (CTR-04 QA), Stage 3 (CTR-03), Stage 4 (CTR-04 QA Final) created AFTER Stage 0 is already completed
    for (const runId of runs) {
      const s1Res = await api("/v1/tasks", {
        method: "POST",
        key: env.plannerKey,
        body: {
          project_id: env.projectId,
          run_id: runId,
          target_role: "research",
          depends_on: [stage0Tasks[runId]!],
          objective: `Stage 1 Blueprint ${runId}`,
          context_hash: await sha256Hex(`s1-${runId}`),
        },
      });
      expect(s1Res.status).toBe(201);
      const s1 = (await s1Res.json()) as { task_id: string; status: string };
      // Instant evaluation: Stage 0 is completed & non-QA-gated, so Stage 1 MUST be queued immediately!
      expect(s1.status).toBe("queued");
      stage1Tasks[runId] = s1.task_id;

      const s2Res = await api("/v1/tasks", {
        method: "POST",
        key: env.plannerKey,
        body: {
          project_id: env.projectId,
          run_id: runId,
          target_role: "qa",
          depends_on: [s1.task_id],
          objective: `Stage 2 QA Blueprint ${runId}`,
          context_hash: await sha256Hex(`s2-${runId}`),
        },
      });
      expect(s2Res.status).toBe(201);
      const s2 = (await s2Res.json()) as { task_id: string; status: string };
      expect(s2.status).toBe("blocked");
      stage2Tasks[runId] = s2.task_id;

      const s3Res = await api("/v1/tasks", {
        method: "POST",
        key: env.plannerKey,
        body: {
          project_id: env.projectId,
          run_id: runId,
          target_role: "architecture",
          required_skills: ["html_to_image"],
          depends_on: [s1.task_id],
          objective: `Stage 3 Render ${runId}`,
          context_hash: await sha256Hex(`s3-${runId}`),
        },
      });
      expect(s3Res.status).toBe(201);
      const s3 = (await s3Res.json()) as { task_id: string; status: string };
      expect(s3.status).toBe("blocked");
      stage3Tasks[runId] = s3.task_id;

      const s4Res = await api("/v1/tasks", {
        method: "POST",
        key: env.plannerKey,
        body: {
          project_id: env.projectId,
          run_id: runId,
          target_role: "qa",
          depends_on: [s3.task_id],
          objective: `Stage 4 QA Final ${runId}`,
          context_hash: await sha256Hex(`s4-${runId}`),
        },
      });
      expect(s4Res.status).toBe(201);
      const s4 = (await s4Res.json()) as { task_id: string; status: string };
      expect(s4.status).toBe("blocked");
      stage4Tasks[runId] = s4.task_id;
    }

    // Check observability on GET /v1/tasks/:id & GET /v1/tasks before Stage 1 completes
    const getS3Before = await api(`/v1/tasks/${stage3Tasks["run_par_a_01"]}`, { key: env.plannerKey });
    expect(getS3Before.status).toBe(200);
    const s3BeforeBody = (await getS3Before.json()) as {
      blocked_reason: string | null;
      depends_on: Array<{ upstream_task_id: string; condition: string; satisfied: boolean }>;
    };
    expect(s3BeforeBody.blocked_reason).toBe("waiting_upstream_completed");
    expect(s3BeforeBody.depends_on[0]!.condition).toBe("approved");
    expect(s3BeforeBody.depends_on[0]!.satisfied).toBe(false);

    // Complete Stage 1 for both runs
    for (let i = 0; i < 2; i++) {
      const c1 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: env.researchKey, body: {} });
      expect(c1.status).toBe(200);
      const c1Body = (await c1.json()) as { task_id: string; fencing_token: number; lease_token: string };
      const comp1 = await api(`/v1/tasks/${c1Body.task_id}/complete`, {
        method: "POST",
        key: env.researchKey,
        headers: { "X-Lease-Token": c1Body.lease_token },
        body: { fencing_token: c1Body.fencing_token, result: { blueprint: "ready" } },
      });
      expect(comp1.status).toBe(200);
    }

    // Check observability: Stage 3 must now show blocked_reason: "waiting_upstream_qa_approved"
    const listParA = await api("/v1/tasks?run_id=run_par_a_01", { key: env.plannerKey });
    expect(listParA.status).toBe(200);
    const listParABody = (await listParA.json()) as {
      items: Array<{ id: string; status: string; blocked_reason: string | null; depends_on: unknown[] }>;
    };
    const s3Listed = listParABody.items.find((t) => t.id === stage3Tasks["run_par_a_01"])!;
    expect(s3Listed.status).toBe("blocked");
    expect(s3Listed.blocked_reason).toBe("waiting_upstream_qa_approved");

    // Complete Stage 2 (CTR-04 QA Blueprint) for both runs -> Stage 1 approved + Stage 3 unblocked!
    for (let i = 0; i < 2; i++) {
      const c2 = await api("/v1/nodes/CTR-04/claim", { method: "POST", key: qaKey, body: {} });
      expect(c2.status).toBe(200);
      const c2Body = (await c2.json()) as { task_id: string; fencing_token: number; lease_token: string };
      const comp2 = await api(`/v1/tasks/${c2Body.task_id}/complete`, {
        method: "POST",
        key: qaKey,
        headers: { "X-Lease-Token": c2Body.lease_token },
        body: { fencing_token: c2Body.fencing_token, result: { decision: "APPROVED", quality_score: 91.0 } },
      });
      expect(comp2.status).toBe(200);
    }

    // Complete Stage 3 (CTR-03 Render) for both runs -> Stage 4 unblocked!
    for (let i = 0; i < 2; i++) {
      const c3 = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: archKey, body: {} });
      expect(c3.status).toBe(200);
      const c3Body = (await c3.json()) as { task_id: string; fencing_token: number; lease_token: string };
      const comp3 = await api(`/v1/tasks/${c3Body.task_id}/complete`, {
        method: "POST",
        key: archKey,
        headers: { "X-Lease-Token": c3Body.lease_token },
        body: { fencing_token: c3Body.fencing_token, result: { rendered: true } },
      });
      expect(comp3.status).toBe(200);
    }

    // Complete Stage 4 (CTR-04 QA Final) for both runs -> Stage 3 approved!
    for (let i = 0; i < 2; i++) {
      const c4 = await api("/v1/nodes/CTR-04/claim", { method: "POST", key: qaKey, body: {} });
      expect(c4.status).toBe(200);
      const c4Body = (await c4.json()) as { task_id: string; fencing_token: number; lease_token: string };
      const comp4 = await api(`/v1/tasks/${c4Body.task_id}/complete`, {
        method: "POST",
        key: qaKey,
        headers: { "X-Lease-Token": c4Body.lease_token },
        body: { fencing_token: c4Body.fencing_token, result: { decision: "APPROVED", quality_score: 93.0 } },
      });
      expect(comp4.status).toBe(200);
    }

    // Final batch-status check for run_par_a_01
    const finalBatch = await api("/v1/tasks/batch-status", {
      method: "POST",
      key: env.plannerKey,
      body: {
        task_ids: [
          stage0Tasks["run_par_a_01"]!,
          stage1Tasks["run_par_a_01"]!,
          stage2Tasks["run_par_a_01"]!,
          stage3Tasks["run_par_a_01"]!,
          stage4Tasks["run_par_a_01"]!,
        ],
        run_id: "run_par_a_01",
      },
    });
    expect(finalBatch.status).toBe(200);
    const fbBody = (await finalBatch.json()) as {
      items: Array<{ id: string; status: string; blocked_reason: string | null; depends_on: unknown[] }>;
    };
    const fbMap = Object.fromEntries(fbBody.items.map((t) => [t.id, t]));
    expect(fbMap[stage0Tasks["run_par_a_01"]!]!.status).toBe("completed");
    expect(fbMap[stage1Tasks["run_par_a_01"]!]!.status).toBe("approved");
    expect(fbMap[stage2Tasks["run_par_a_01"]!]!.status).toBe("approved");
    expect(fbMap[stage3Tasks["run_par_a_01"]!]!.status).toBe("approved");
    expect(fbMap[stage4Tasks["run_par_a_01"]!]!.status).toBe("approved");
    expect(fbMap[stage3Tasks["run_par_a_01"]!]!.blocked_reason).toBeNull();
    expect(fbMap[stage3Tasks["run_par_a_01"]!]!.depends_on.length).toBe(1);
  });

  it("Test 56: GET /v1/nodes returns read-only node status for planner & operator without credentials, and rejects non-planner workers", async () => {
    const env = await seedMvp();
    await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: env.researchKey,
      body: { skills: ["agent_reach"] },
    });

    // Non-planner worker (CTR-02) is rejected with 403
    const workerRes = await api("/v1/nodes", { key: env.researchKey });
    expect(workerRes.status).toBe(403);

    // Planner (CTR-01) can read node statuses
    const plannerRes = await api("/v1/nodes", { key: env.plannerKey });
    expect(plannerRes.status).toBe(200);
    const plannerBody = (await plannerRes.json()) as {
      cluster_workload_mode: string;
      items: Array<Record<string, unknown>>;
    };
    const ctr02 = plannerBody.items.find((n) => n.node_id === "CTR-02")!;
    expect(ctr02).toBeDefined();
    expect(ctr02.role).toBe("research");
    expect(ctr02.liveness).toBe("online");
    expect(ctr02.mode).toBeDefined();
    expect(ctr02.skills).toBeUndefined();
    expect(ctr02.capabilities).toBeUndefined();
    expect(ctr02.active_task_id).toBeNull();
    expect(ctr02.api_key_hash).toBeUndefined();
    expect(ctr02.api_key).toBeUndefined();

    // Operator can also read node statuses
    const opRes = await api("/v1/nodes", { key: env.operatorKey });
    expect(opRes.status).toBe(200);
  });

  it("Test 57 (Sprint 1A): POST /v1/memory/search separates workstream from filters.run_id and allows both together", async () => {
    const env = await seedMvp();
    const memA = await api("/v1/memory/propose", {
      method: "POST",
      key: env.operatorKey,
      body: {
        project_id: env.projectId,
        run_id: "pilot-adaptive-01",
        workstream: "infographic",
        scope: "project",
        memory_type: "decision",
        title: "Temuan Infografik Pilot 01",
        summary_compact: "Data khusus infografik pilot-adaptive-01",
        content: "Data khusus infografik pilot-adaptive-01.",
        confidence: 0.9,
      },
    });
    expect(memA.status).toBe(201);
    const memABody = (await memA.json()) as { memory_id: string };
    const promA = await api(`/v1/memory/${memABody.memory_id}/promote`, {
      method: "POST",
      key: env.plannerKey,
      body: { approval_note: "ACC GAYUH WA test", status: "active", reason: "promote pilot 01" },
    });
    expect(promA.status).toBe(200);

    // Searching with workstream="infographic" finds it
    const sWs = await api("/v1/memory/search", {
      method: "POST",
      key: env.researchKey,
      body: { project_id: env.projectId, query: "infografik", workstream: "infographic" },
    });
    expect(sWs.status).toBe(200);
    expect(((await sWs.json()) as { items: Array<{ id: string }> }).items.some((x) => x.id === memABody.memory_id)).toBe(true);

    // Searching with filters.run_id="rerun-03" isolates out pilot-adaptive-01
    const sOtherRun = await api("/v1/memory/search", {
      method: "POST",
      key: env.researchKey,
      body: { project_id: env.projectId, query: "infografik", filters: { run_id: "rerun-03" } },
    });
    expect(sOtherRun.status).toBe(200);
    expect(((await sOtherRun.json()) as { items: unknown[] }).items.length).toBe(0);

    // Combining workstream + filters.run_id works without 400
    const sBoth = await api("/v1/memory/search", {
      method: "POST",
      key: env.researchKey,
      body: { project_id: env.projectId, query: "infografik", workstream: "infographic", filters: { run_id: "pilot-adaptive-01" } },
    });
    expect(sBoth.status).toBe(200);
    expect(((await sBoth.json()) as { items: Array<{ id: string }> }).items.some((x) => x.id === memABody.memory_id)).toBe(true);
  });

  it("Test 58 (Post-Rerun03): Non-QA task depending only on QA task ID cannot downgrade to completed and enforces producer approved", async () => {
    const env = await seedMvp();
    const _archKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-03", "architecture", "Architecture");
    const qaKey = await registerTestNode(env.operatorKey, env.projectId, "CTR-04", "qa", "Validator QA");
    const runId = "run_qa_hardening";

    // 1. Producer task (research)
    const prodRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "research",
        objective: "Produce blueprint",
        context_hash: await sha256Hex("prod-qa-h"),
      },
    });
    expect(prodRes.status).toBe(201);
    const prod = (await prodRes.json()) as { task_id: string };

    // 2. QA task depending on producer
    const qaRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "qa",
        depends_on: [prod.task_id],
        objective: "Audit blueprint",
        context_hash: await sha256Hex("qa-qa-h"),
      },
    });
    expect(qaRes.status).toBe(201);
    const qa = (await qaRes.json()) as { task_id: string };

    // 3. Planner attempting QA gate relaxation (condition=completed) is rejected with 403
    const plannerDowngradeRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "architecture",
        depends_on: [{ task_id: qa.task_id, condition: "completed" }],
        objective: "Render after QA",
        context_hash: await sha256Hex("down-qa-h"),
      },
    });
    expect(plannerDowngradeRes.status).toBe(403);

    // Even when operator requests condition=completed on a QA task, non-QA downstream still enforces producer approved
    const downRes = await api("/v1/tasks", {
      method: "POST",
      key: env.operatorKey,
      body: {
        project_id: env.projectId,
        run_id: runId,
        target_role: "architecture",
        depends_on: [{ task_id: qa.task_id, condition: "completed" }],
        objective: "Render after QA",
        context_hash: await sha256Hex("down-qa-h"),
      },
    });
    expect(downRes.status).toBe(201);
    const down = (await downRes.json()) as { task_id: string; status: string };
    expect(down.status).toBe("blocked");

    // Inspect downstream dependencies: both qa and producer must require 'approved'
    const downGet = await api(`/v1/tasks/${down.task_id}`, { key: env.plannerKey });
    const downGetBody = (await downGet.json()) as {
      depends_on: Array<{ upstream_task_id: string; condition: string }>;
    };
    const condMap = Object.fromEntries(downGetBody.depends_on.map((d) => [d.upstream_task_id, d.condition]));
    expect(condMap[qa.task_id]).toBe("approved");
    expect(condMap[prod.task_id]).toBe("approved");

    // Complete producer -> QA unblocks, downstream stays blocked
    const cProd1 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: env.researchKey, body: {} });
    const cProd1Body = (await cProd1.json()) as { task_id: string; fencing_token: number; lease_token: string };
    await api(`/v1/tasks/${cProd1Body.task_id}/complete`, {
      method: "POST",
      key: env.researchKey,
      headers: { "X-Lease-Token": cProd1Body.lease_token },
      body: { fencing_token: cProd1Body.fencing_token, result: { draft: 1 } },
    });

    // QA completes with REVISION_REQUESTED -> qa.status is 'completed', NOT 'approved' -> downstream MUST stay blocked!
    const cQa1 = await api("/v1/nodes/CTR-04/claim", { method: "POST", key: qaKey, body: {} });
    const cQa1Body = (await cQa1.json()) as { task_id: string; fencing_token: number; lease_token: string };
    await api(`/v1/tasks/${cQa1Body.task_id}/complete`, {
      method: "POST",
      key: qaKey,
      headers: { "X-Lease-Token": cQa1Body.lease_token },
      body: { fencing_token: cQa1Body.fencing_token, result: { decision: "REVISION_REQUESTED", quality_score: 65.0 } },
    });

    const downAfterRev = (await (await api(`/v1/tasks/${down.task_id}`, { key: env.plannerKey })).json()) as { status: string };
    expect(downAfterRev.status).toBe("blocked");

    // Re-complete producer and approve via QA -> downstream unblocks!
    const cProd2 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: env.researchKey, body: {} });
    const cProd2Body = (await cProd2.json()) as { task_id: string; fencing_token: number; lease_token: string };
    await api(`/v1/tasks/${cProd2Body.task_id}/complete`, {
      method: "POST",
      key: env.researchKey,
      headers: { "X-Lease-Token": cProd2Body.lease_token },
      body: { fencing_token: cProd2Body.fencing_token, result: { draft: 2 } },
    });

    const qaApprove = await api(`/v1/tasks/${qa.task_id}/qa-review`, {
      method: "POST",
      key: env.operatorKey,
      body: { decision: "APPROVED", quality_score: 92.0, notes: "LGTM" },
    });
    expect(qaApprove.status).toBe(200);
    const prodApprove = await api(`/v1/tasks/${prod.task_id}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "APPROVED", quality_score: 92.0, notes: "LGTM" },
    });
    expect(prodApprove.status).toBe(200);

    const downFinal = (await (await api(`/v1/tasks/${down.task_id}`, { key: env.plannerKey })).json()) as { status: string };
    expect(downFinal.status).toBe("queued");
  });
});
