import { beforeEach, describe, expect, it } from "vitest";
import { api, seedMvp } from "./helpers.js";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { sha256Hex } from "../packages/protocol/src/index.js";

describe("Wave 2A: Modular Skills, DAG, Multimodal R2, Elastic CTR-05, Optimization Proposals & Vectorize v2", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 46: Modular skill registration in node-heartbeat & strict required_skills routing on /claim", async () => {
    const env = await seedMvp();

    // Backward compatibility: empty body without Content-Type and {} without skills must return 200
    const hbEmptyRes = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: env.researchKey,
    });
    expect(hbEmptyRes.status).toBe(200);

    const hbEmptyObjRes = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: env.researchKey,
      body: {},
    });
    expect(hbEmptyObjRes.status).toBe(200);

    const hbRes = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: env.researchKey,
      body: {
        skills: ["agent_reach", "pdf_parser"],
        capabilities: { max_pdf_pages: 50 },
      },
    });
    expect(hbRes.status).toBe(200);
    const hbBody = (await hbRes.json()) as {
      skills: string[];
      capabilities: Record<string, unknown>;
    };
    expect(hbBody.skills).toEqual(["agent_reach", "pdf_parser"]);
    expect(hbBody.capabilities).toEqual({ max_pdf_pages: 50 });

    // Subsequent {} heartbeat must preserve existing skills
    const hbPreserveRes = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: env.researchKey,
      body: {},
    });
    expect(hbPreserveRes.status).toBe(200);
    expect(((await hbPreserveRes.json()) as { skills: string[] }).skills).toEqual(["agent_reach", "pdf_parser"]);

    // Task requiring video/remotion skill cannot be claimed by CTR-02
    const tVideoRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "research",
        objective: "Render Remotion clip",
        required_skills: ["remotion", "ffmpeg"],
        execution_method: "LOCAL_RENDER",
        fallback_method: "LOCAL_RENDER",
        fallback_config: { renderer: "ffmpeg" },
        max_token_budget: 15000,
      },
    });
    expect(tVideoRes.status).toBe(201);

    const claimMiss = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: env.researchKey,
      body: {},
    });
    expect(claimMiss.status).toBe(204);

    // Task requiring pdf_parser CAN be claimed by CTR-02
    const tPdfRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "research",
        objective: "Extract SKUs from PDF catalog",
        required_skills: ["pdf_parser"],
        execution_method: "NATIVE",
        max_token_budget: 8000,
      },
    });
    expect(tPdfRes.status).toBe(201);
    const tPdf = (await tPdfRes.json()) as { task_id: string; status: string };
    expect(tPdf.status).toBe("queued");

    const claimHit = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: env.researchKey,
      body: {},
    });
    expect(claimHit.status).toBe(200);
    const claimBody = (await claimHit.json()) as {
      task_id: string;
      max_token_budget: number;
      execution_method: string;
    };
    expect(claimBody.task_id).toBe(tPdf.task_id);
    expect(claimBody.max_token_budget).toBe(8000);
    expect(claimBody.execution_method).toBe("NATIVE");
  });

  it("Test 47: DAG depends_on blocks downstream tasks until QA (CTR-04) approves with quality_score >= 80.0", async () => {
    const env = await seedMvp();

    const qaNodeRes = await api("/v1/admin/nodes", {
      method: "POST",
      key: env.operatorKey,
      body: {
        node_id: "CTR-04",
        role: "qa",
        label: "QA Auditor",
        skills: ["qa_audit"],
      },
    });
    expect(qaNodeRes.status).toBe(201);
    const qaNode = (await qaNodeRes.json()) as { api_key: string };

    // Task A (root)
    const tARes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "research",
        objective: "Step A: Collect competitor data",
      },
    });
    expect(tARes.status).toBe(201);
    const tA = (await tARes.json()) as { task_id: string; status: string };

    // Task B depends_on Task A -> must start as blocked
    const tBRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "research",
        objective: "Step B: Draft brief from research",
        depends_on: [tA.task_id],
      },
    });
    expect(tBRes.status).toBe(201);
    const tB = (await tBRes.json()) as { task_id: string; status: string; depends_on: string[] };
    expect(tB.status).toBe("blocked");
    expect(tB.depends_on).toEqual([tA.task_id]);

    // Claim & complete Task A
    const claimA = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: env.researchKey,
      body: {},
    });
    expect(claimA.status).toBe(200);
    const claimABody = (await claimA.json()) as {
      task_id: string;
      fencing_token: number;
      lease_token: string;
    };
    expect(claimABody.task_id).toBe(tA.task_id);

    const completeA = await api(`/v1/tasks/${tA.task_id}/complete`, {
      method: "POST",
      key: env.researchKey,
      body: {
        fencing_token: claimABody.fencing_token,
        lease_token: claimABody.lease_token,
        actual_token_used: 1200,
        result: { summary: "Research done", count: 12 },
      },
    });
    expect(completeA.status).toBe(200);

    // Still blocked before QA approval!
    const getBStillBlocked = await api(`/v1/tasks/${tB.task_id}`, { key: env.plannerKey });
    expect(((await getBStillBlocked.json()) as { status: string }).status).toBe("blocked");

    // QA rejects with score < 80.0 (75.0)
    const qaReject = await api(`/v1/tasks/${tA.task_id}/qa-review`, {
      method: "POST",
      key: qaNode.api_key,
      body: {
        decision: "APPROVED",
        quality_score: 75.0,
        notes: "Too shallow",
      },
    });
    expect(qaReject.status).toBe(422);

    // QA approves with score >= 80.0 (88.5) -> Task A approved & Task B unblocked to queued
    const qaApprove = await api(`/v1/tasks/${tA.task_id}/qa-review`, {
      method: "POST",
      key: qaNode.api_key,
      body: {
        decision: "APPROVED",
        quality_score: 88.5,
        notes: "Strong data depth",
      },
    });
    expect(qaApprove.status).toBe(200);
    const qaBody = (await qaApprove.json()) as {
      status: string;
      quality_score: number;
      unblocked_task_ids: string[];
    };
    expect(qaBody.status).toBe("approved");
    expect(qaBody.quality_score).toBe(88.5);
    expect(qaBody.unblocked_task_ids).toEqual([tB.task_id]);

    const getBReady = await api(`/v1/tasks/${tB.task_id}`, { key: env.plannerKey });
    expect(((await getBReady.json()) as { status: string }).status).toBe("queued");

    // Operator can cancel a queued/blocked task cleanly
    const cancelB = await api(`/v1/tasks/${tB.task_id}/cancel`, {
      method: "POST",
      key: env.operatorKey,
      body: { reason: "Test cancel" },
    });
    expect(cancelB.status).toBe(200);
    expect(((await cancelB.json()) as { status: string }).status).toBe("cancelled");
  });

  it("Test 48: Direct 3-step R2 presigned upload, confirm SHA-256, mission input artifacts & DELETE artifact", async () => {
    const env = await seedMvp();

    const missionRes = await api("/v1/missions", {
      method: "POST",
      key: env.operatorKey,
      body: {
        project_id: env.projectId,
        title: "Misi UMKM-2612",
        objective: "Produksi aset kampanye UMKM",
        mission_type: "umkm_campaign",
        token_budget_total: 100000,
      },
    });
    expect(missionRes.status).toBe(201);
    const mission = (await missionRes.json()) as { mission_id: string; mission_type: string };

    // Add Google Drive link input
    const driveInputRes = await api(`/v1/missions/${mission.mission_id}/inputs`, {
      method: "POST",
      key: env.operatorKey,
      body: {
        source_type: "GOOGLE_DRIVE",
        kind: "gdrive_folder",
        title: "Brand Kit Folder",
        drive_url: "https://drive.google.com/drive/folders/abc123",
        drive_file_id: "abc123",
      },
    });
    expect(driveInputRes.status).toBe(201);

    // Create task for artifact
    const tRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        mission_id: mission.mission_id,
        target_role: "research",
        objective: "Produce sample video artifact",
      },
    });
    expect(tRes.status).toBe(201);
    const task = (await tRes.json()) as { task_id: string };
    const cl48 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: env.researchKey, body: {} });
    expect(cl48.status).toBe(200);

    // 3-step Direct R2 Presigned Upload for artifact
    const initRes = await api("/v1/artifacts/upload-url", {
      method: "POST",
      key: env.researchKey,
      body: {
        project_id: env.projectId,
        task_id: task.task_id,
        mission_id: mission.mission_id,
        target_type: "artifact",
        kind: "video",
        title: "Sample Video MP4",
        mime_type: "video/mp4",
        size_bytes: 12,
      },
    });
    expect(initRes.status).toBe(201);
    const initBody = (await initRes.json()) as {
      artifact_id: string;
      upload_url: string;
    };
    expect(initBody.upload_url).toContain(`/v1/artifacts/${initBody.artifact_id}/upload`);

    const payloadBytes = new TextEncoder().encode("hello-mp4-v2");
    const expectedHash = await sha256Hex(payloadBytes);

    const putRes = await api(initBody.upload_url, {
      method: "PUT",
      headers: {
        "Content-Type": "video/mp4",
        "X-Artifact-Sha256": expectedHash,
      },
      body: "hello-mp4-v2",
    });
    expect(putRes.status).toBe(200);

    const confirmRes = await api("/v1/artifacts/confirm", {
      method: "POST",
      key: env.researchKey,
      body: {
        artifact_id: initBody.artifact_id,
        sha256: expectedHash,
        size_bytes: payloadBytes.byteLength,
      },
    });
    expect(confirmRes.status).toBe(200);
    const confirmBody = (await confirmRes.json()) as {
      upload_status: string;
      sha256: string;
    };
    expect(confirmBody.upload_status).toBe("ready");
    expect(confirmBody.sha256).toBe(expectedHash);

    // Delete artifact
    const delRes = await api(`/v1/artifacts/${initBody.artifact_id}`, {
      method: "DELETE",
      key: env.operatorKey,
    });
    expect(delRes.status).toBe(200);

    const getDeleted = await api(`/v1/artifacts/${initBody.artifact_id}`, {
      key: env.operatorKey,
    });
    expect(getDeleted.status).toBe(404);
  });

  it("Test 49: Elastic CTR-05 auto scale-down in LIGHT_ROUTINE & scale-up in HEAVY_DISCOVERY", async () => {
    const env = await seedMvp();

    const tRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "failover",
        objective: "Run routine background check",
      },
    });
    expect(tRes.status).toBe(201);
    const tBody = (await tRes.json()) as { task_id: string };

    // Default cluster mode is LIGHT_ROUTINE -> CTR-05 gets 204 + X-MuseHub-Scale-State: scaled_down
    const claimDown = await api("/v1/nodes/CTR-05/claim", {
      method: "POST",
      key: env.failoverKey,
      body: {},
    });
    expect(claimDown.status).toBe(204);
    expect(claimDown.headers.get("X-MuseHub-Scale-State")).toBe("scaled_down");

    // Switch cluster to HEAVY_DISCOVERY -> CTR-05 scales up and claims the task
    const modeRes = await api("/v1/cluster/workload", {
      method: "POST",
      key: env.operatorKey,
      body: {
        workload_mode: "HEAVY_DISCOVERY",
        reason: "Batch production spike",
      },
    });
    expect(modeRes.status).toBe(200);

    const claimUp = await api("/v1/nodes/CTR-05/claim", {
      method: "POST",
      key: env.failoverKey,
      body: {},
    });
    expect(claimUp.status).toBe(200);
    const claimUpBody = (await claimUp.json()) as { task_id: string };
    expect(claimUpBody.task_id).toBe(tBody.task_id);
  });

  it("Test 50: Optimization proposals Zero Quality Regression QA gate & operator inbox", async () => {
    const env = await seedMvp();

    // Create dummy task + before/after artifacts
    const tRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "research",
        objective: "Generate SOP comparison",
      },
    });
    expect(tRes.status).toBe(201);
    const task = (await tRes.json()) as { task_id: string };
    const cl50 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: env.researchKey, body: {} });
    expect(cl50.status).toBe(200);

    const artBefore = await api("/v1/artifacts", {
      method: "POST",
      key: env.researchKey,
      body: {
        project_id: env.projectId,
        task_id: task.task_id,
        kind: "report",
        title: "Before",
        mime_type: "text/markdown",
        content_base64: btoa("# Before"),
      },
    });
    expect(artBefore.status).toBe(201);
    const beforeId = ((await artBefore.json()) as { artifact_id: string }).artifact_id;

    const artAfter = await api("/v1/artifacts", {
      method: "POST",
      key: env.researchKey,
      body: {
        project_id: env.projectId,
        task_id: task.task_id,
        kind: "report",
        title: "After",
        version: 2,
        mime_type: "text/markdown",
        content_base64: btoa("# After improved"),
      },
    });
    expect(artAfter.status).toBe(201);
    const afterId = ((await artAfter.json()) as { artifact_id: string }).artifact_id;

    const propRes = await api("/v1/optimization-proposals", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        proposal_type: "HYBRID_OPTIMIZATION",
        title: "Use structured template v2",
        sop_target_key: "umkm_brief_v2",
        summary: "Cuts 25% tokens while raising clarity",
        efficiency_delta: { token_saved: 1200, token_saved_pct: 25 },
        quality_delta: 6.5,
        quality_notes: "Clearer CTA hierarchy",
        before_artifact_id: beforeId,
        after_artifact_id: afterId,
      },
    });
    expect(propRes.status).toBe(201);
    const prop = (await propRes.json()) as { proposal_id: string; qa_verification_status: string };
    expect(prop.qa_verification_status).toBe("PENDING_QA");

    // Must NOT appear in operator inbox before QA verification
    const inboxBefore = await api("/v1/operator/inbox", { key: env.operatorKey });
    const inboxBeforeBody = (await inboxBefore.json()) as { pending_optimization_proposals: Array<{ id: string }> };
    expect(inboxBeforeBody.pending_optimization_proposals.some((p) => p.id === prop.proposal_id)).toBe(false);

    // Operator cannot decide before QA verification
    const prematureDecide = await api(`/v1/optimization-proposals/${prop.proposal_id}/decide`, {
      method: "POST",
      key: env.operatorKey,
      body: { decision: "APPROVE" },
    });
    expect(prematureDecide.status).toBe(409);

    // QA verifies no regression
    const qaVerify = await api(`/v1/optimization-proposals/${prop.proposal_id}/qa-verify`, {
      method: "POST",
      key: env.operatorKey,
      body: {
        qa_verification_status: "VERIFIED_NO_REGRESSION",
        before_score: 82.0,
        after_score: 88.5,
        notes: "No regression, sharper layout",
      },
    });
    expect(qaVerify.status).toBe(200);

    // Now visible in operator inbox
    const inboxAfter = await api("/v1/operator/inbox", { key: env.operatorKey });
    const inboxAfterBody = (await inboxAfter.json()) as { pending_optimization_proposals: Array<{ id: string }> };
    expect(inboxAfterBody.pending_optimization_proposals.some((p) => p.id === prop.proposal_id)).toBe(true);

    // Operator approves
    const decideRes = await api(`/v1/optimization-proposals/${prop.proposal_id}/decide`, {
      method: "POST",
      key: env.operatorKey,
      body: { decision: "APPROVE", note: "Ship it" },
    });
    expect(decideRes.status).toBe(200);
    expect(((await decideRes.json()) as { operator_status: string }).operator_status).toBe("approved");
  });

  it("Test 51: Memory metadata filters & idempotent backfill-v2", async () => {
    const env = await seedMvp();

    const tRes = await api("/v1/tasks", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        target_role: "research",
        objective: "Memory source task",
      },
    });
    expect(tRes.status).toBe(201);
    const task = (await tRes.json()) as { task_id: string };

    const memRes = await api("/v1/memory/propose", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        workstream: "umkm",
        scope: "project",
        memory_type: "lesson_learned",
        title: "UMKM Carousel SOP",
        summary_compact: "Best carousel hook structure",
        content: "Hook in slide 1, proof in slide 2, CTA in slide 5",
        source_task_id: task.task_id,
        mission_type: "umkm_campaign",
        tool_used: "html_to_image",
        sop_locked: true,
        quality_score: 91.0,
      },
    });
    expect(memRes.status).toBe(201);
    const mem = (await memRes.json()) as { memory_id: string };

    await api(`/v1/memory/${mem.memory_id}/promote`, {
      method: "POST",
      key: env.operatorKey,
      body: { sop_locked: true, quality_score: 91.0 },
    });

    const searchHit = await api("/v1/memory/search", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        query: "carousel hook",
        filters: {
          mission_type: "umkm_campaign",
          tool_used: "html_to_image",
          sop_locked: true,
          min_quality_score: 85.0,
        },
      },
    });
    expect(searchHit.status).toBe(200);
    const hitBody = (await searchHit.json()) as { items: Array<{ id: string }> };
    expect(hitBody.items.some((r) => r.id === mem.memory_id)).toBe(true);

    const searchMiss = await api("/v1/memory/search", {
      method: "POST",
      key: env.plannerKey,
      body: {
        project_id: env.projectId,
        query: "carousel hook",
        filters: { min_quality_score: 95.0 },
      },
    });
    expect(searchMiss.status).toBe(200);
    expect(((await searchMiss.json()) as { items: unknown[] }).items.length).toBe(0);

    const backfillRes = await api("/v1/admin/memory/backfill-v2", {
      method: "POST",
      key: env.operatorKey,
      body: { batch_size: 25 },
    });
    expect(backfillRes.status).toBe(200);
    const backfillBody = (await backfillRes.json()) as { processed: number; done: boolean };
    expect(backfillBody.processed).toBeGreaterThanOrEqual(1);
    expect(backfillBody.done).toBe(true);
  });
});
