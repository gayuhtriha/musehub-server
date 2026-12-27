import { beforeEach, describe, expect, it } from "vitest";
import { env, runInDurableObject } from "cloudflare:test";
import worker, { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp } from "./helpers.js";

const j = async (r: Response) => (await r.json()) as any;

async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const buf = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(buf))
    .map((b) => b.toString(16).padStart(2, "0"))
    .join("");
}

async function insertProject(projectId: string, name: string): Promise<void> {
  const doId = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
  const stub = env.CONTROL_PLANE.get(doId);
  await (runInDurableObject as any)(stub, async (_instance: any, state: any) => {
    state.storage.sql.exec(
      `INSERT OR IGNORE INTO projects (id, name, status, token_budget, token_reserved, token_used, artifact_bytes_used, policy_json, created_at, updated_at)
       VALUES (?, ?, 'active', 1000000, 0, 0, 0, '{}', datetime('now'), datetime('now'))`,
      projectId,
      name
    );
  });
}

describe("Sprint 1B Hardening — Vectorize Isolation, R2 Integrity/Fence & Execution Guardrails", () => {
  beforeEach(() => clearRateLimitBucketsForTest());

  it("Vectorize v2 upsert & query strictly enforce project_id and workstream metadata filters with safe FTS5 fallback", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    await insertProject("prj_other_1b", "Other Project");

    const upsertedVectors: any[] = [];
    const queryCalls: Array<{ topK: number; filter?: any }> = [];

    const mockVectorize = {
      upsert: async (vectors: any[]) => {
        upsertedVectors.push(...vectors);
        return { count: vectors.length };
      },
      query: async (_vec: number[], opts: { topK: number; filter?: any }) => {
        queryCalls.push(opts);
        const matched = upsertedVectors.filter((v) => {
          const f = opts.filter ?? {};
          if (f.workstream && v.metadata.workstream !== f.workstream) return false;
          if (typeof f.project_id === "string" && v.metadata.project_id !== f.project_id) return false;
          if (f.project_id?.$in && !f.project_id.$in.includes(v.metadata.project_id)) return false;
          return true;
        });
        return { matches: matched.map((v) => ({ id: v.id, score: 0.95 })) };
      },
      deleteByIds: async () => ({ count: 0 }),
    } as unknown as VectorizeIndex;

    const mockAi = {
      run: async () => ({ data: [new Array(1024).fill(0.01)] }),
    } as unknown as Ai;

    const tA = await j(await api("/v1/tasks", { method: "POST", key: operatorKey, body: { project_id: projectId, target_role: "research", objective: "Task A" } }));
    const tB = await j(await api("/v1/tasks", { method: "POST", key: operatorKey, body: { project_id: "prj_other_1b", target_role: "research", objective: "Task B" } }));

    // Propose + promote memory in projectA (ws_alpha) and projectB (ws_beta)
    const mARes = await api("/v1/memory/propose", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        workstream: "ws_alpha",
        scope: "project",
        memory_type: "fact",
        title: "Alpha pipeline rule",
        summary_compact: "Use strict 1080p render preset",
        content: "Always render Alpha videos with strict 1080p preset.",
        source_task_id: tA.task_id,
        confidence: 0.95,
      },
    });
    expect(mARes.status).toBe(201);
    const mA = await j(mARes);
    const mAProm = await api(`/v1/memory/${mA.memory_id}/promote`, { method: "POST", key: plannerKey, body: { approval_note: "ACC GAYUH WA test" } });
    expect(mAProm.status).toBe(200);

    const mBRes = await api("/v1/memory/propose", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: "prj_other_1b",
        workstream: "ws_beta",
        scope: "project",
        memory_type: "fact",
        title: "Beta pipeline rule",
        summary_compact: "Use strict 1080p render preset",
        content: "Beta secret preset details.",
        source_task_id: tB.task_id,
        confidence: 0.95,
      },
    });
    expect(mBRes.status).toBe(201);
    const mB = await j(mBRes);
    const mBProm = await api(`/v1/memory/${mB.memory_id}/promote`, { method: "POST", key: operatorKey, body: {} });
    expect(mBProm.status).toBe(200);

    // Process outbox & search inside DO with Vectorize binding enabled
    const doId = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
    const stub = env.CONTROL_PLANE.get(doId);
    await (runInDurableObject as any)(stub, async (instance: any, state: any) => {
      state.storage.sql.exec(
        `UPDATE vector_sync_outbox SET status = 'pending' WHERE memory_id IN (?, ?)`,
        mA.memory_id,
        mB.memory_id
      );
      instance.env = {
        ...instance.env,
        MEMORY_SEARCH_MODE: "vectorize",
        VECTORIZE_INDEX_READY: "true",
        MEMORY_VECTORIZE: mockVectorize,
        AI: mockAi,
      };
      await instance.processVectorOutboxOnce();

      expect(upsertedVectors.length).toBeGreaterThanOrEqual(2);
      const vecA = upsertedVectors.find((v) => v.id === mA.memory_id);
      const vecB = upsertedVectors.find((v) => v.id === mB.memory_id);
      expect(vecA.metadata.project_id).toBe(projectId);
      expect(vecA.metadata.workstream).toBe("ws_alpha");
      expect(vecB.metadata.project_id).toBe("prj_other_1b");
      expect(vecB.metadata.workstream).toBe("ws_beta");

      const searchRes = await instance.searchMemory(
        { kind: "node", nodeId: "CTR-02", role: "research", prefix: "mh_n_" },
        {
          project_id: projectId,
          workstream: "ws_alpha",
          query: "1080p render preset",
          include_shared_skill: false,
          top_k: 5,
          detail_level: "compact",
        }
      );
      expect(searchRes.status).toBe(200);
      expect(queryCalls.length).toBe(1);
      expect(queryCalls[0]!.filter.project_id).toBe(projectId);
      expect(queryCalls[0]!.filter.workstream).toBe("ws_alpha");
      expect(searchRes.body.items.map((x: any) => x.id)).toEqual([mA.memory_id]);
    });

    // Safe fallback when Vectorize binding is absent in local/test env
    const fallbackRes = await api("/v1/memory/search", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        workstream: "ws_alpha",
        query: "1080p render preset",
        include_shared_skill: false,
      },
    });
    expect(fallbackRes.status).toBe(200);
    expect((await j(fallbackRes)).items.map((x: any) => x.id)).toEqual([mA.memory_id]);
  });

  it("R2 artifact integrity validates sha256 & size_bytes (422) and download/meta endpoints enforce project_id/run_id access fence", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    await insertProject("prj_isolated", "Isolated");

    const otherNodeRes = await api("/v1/admin/nodes", {
      method: "POST",
      key: operatorKey,
      body: { node_id: "CTR-ISO", role: "research", label: "ISO", project_ids: ["prj_isolated"] },
    });
    expect(otherNodeRes.status).toBe(201);
    const otherNodeKey = (await j(otherNodeRes)).api_key as string;

    const tRes = await api("/v1/tasks", {
      method: "POST",
      key: plannerKey,
      body: { project_id: projectId, run_id: "run_1b_art", target_role: "research", objective: "Upload fenced artifact" },
    });
    const { task_id } = await j(tRes);
    const cl = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} });
    expect(cl.status).toBe(200);
    const lease = await j(cl);

    const payloadText = "hello-sprint-1b";
    const payloadBytes = new TextEncoder().encode(payloadText);
    const validSha = await sha256Hex(payloadBytes);

    // 1. Direct upload: size_bytes mismatch -> 422
    const badSize = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": lease.lease_token },
      body: {
        project_id: projectId,
        task_id,
        kind: "report",
        title: "bad-size.txt",
        mime_type: "text/plain",
        content_base64: btoa(payloadText),
        size_bytes: 999,
      },
    });
    expect(badSize.status).toBe(422);
    expect((await j(badSize)).error).toBe("ARTIFACT_SIZE_MISMATCH");

    // 2. Direct upload: sha256 mismatch -> 422
    const badSha = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": lease.lease_token },
      body: {
        project_id: projectId,
        task_id,
        kind: "report",
        title: "bad-sha.txt",
        mime_type: "text/plain",
        content_base64: btoa(payloadText),
        sha256: "0".repeat(64),
      },
    });
    expect(badSha.status).toBe(422);
    expect((await j(badSha)).error).toBe("ARTIFACT_SHA256_MISMATCH");

    // 3. Direct upload with valid sha256 & size_bytes -> 201
    const goodUp = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": lease.lease_token },
      body: {
        project_id: projectId,
        task_id,
        kind: "report",
        title: "good.txt",
        mime_type: "text/plain",
        content_base64: btoa(payloadText),
        sha256: validSha,
        size_bytes: payloadBytes.byteLength,
      },
    });
    expect(goodUp.status).toBe(201);
    const { artifact_id } = await j(goodUp);

    // 4. Access fence on metadata & signed download URL
    expect((await api(`/v1/artifacts/${artifact_id}`, { key: otherNodeKey })).status).toBe(403);
    expect((await api(`/v1/artifacts/${artifact_id}?project_id=prj_isolated`, { key: operatorKey })).status).toBe(403);
    expect((await api(`/v1/artifacts/${artifact_id}?run_id=run_wrong`, { key: operatorKey })).status).toBe(403);

    const meta = await j(await api(`/v1/artifacts/${artifact_id}?project_id=${projectId}&run_id=run_1b_art`, { key: researchKey }));
    expect(meta.artifact_id ?? meta.id).toBe(artifact_id);

    const dlWrongProj = await api(`${meta.download_url}&project_id=prj_isolated`, {});
    expect(dlWrongProj.status).toBe(403);
    const dlWrongRun = await api(`${meta.download_url}&run_id=run_wrong`, {});
    expect(dlWrongRun.status).toBe(403);
    const dlOk = await api(`${meta.download_url}&project_id=${projectId}&run_id=run_1b_art`, {});
    expect(dlOk.status).toBe(200);
    expect(await dlOk.text()).toBe(payloadText);

    // 5. Presigned 3-step upload integrity checks
    const initRes = await api("/v1/artifacts/upload-url", {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": lease.lease_token },
      body: {
        project_id: projectId,
        task_id,
        target_type: "artifact",
        kind: "report",
        title: "step3.txt",
        version: 2,
        mime_type: "text/plain",
        size_bytes: payloadBytes.byteLength,
      },
    });
    expect(initRes.status).toBe(201);
    const initBody = await j(initRes);

    // PUT wrong size -> 422
    const putBadSize = await api(initBody.upload_url, {
      method: "PUT",
      headers: { "Content-Type": "text/plain" },
      body: "short",
    });
    expect(putBadSize.status).toBe(422);

    // PUT right size -> 200
    const putOk = await api(initBody.upload_url, {
      method: "PUT",
      headers: { "Content-Type": "text/plain", "X-Artifact-Sha256": validSha },
      body: payloadText,
    });
    expect(putOk.status).toBe(200);

    // Confirm wrong sha256 -> 422
    const confirmBad = await api("/v1/artifacts/confirm", {
      method: "POST",
      key: researchKey,
      body: { artifact_id: initBody.artifact_id, sha256: "f".repeat(64), size_bytes: payloadBytes.byteLength },
    });
    expect(confirmBad.status).toBe(422);

    // Confirm right sha256 -> 200
    const confirmOk = await api("/v1/artifacts/confirm", {
      method: "POST",
      key: researchKey,
      body: { artifact_id: initBody.artifact_id, sha256: validSha, size_bytes: payloadBytes.byteLength },
    });
    expect(confirmOk.status).toBe(200);

    // 6. Mission input download access fence
    const mRes = await api("/v1/missions", {
      method: "POST",
      key: plannerKey,
      body: { project_id: projectId, title: "Input Fence", objective: "Test input download fence" },
    });
    const mission = await j(mRes);
    const r2Store = new Map<string, Uint8Array>();
    const mockR2 = {
      put: async (k: string, v: Uint8Array) => { r2Store.set(k, v); },
      get: async (k: string) => (r2Store.has(k) ? { body: r2Store.get(k)! } : null),
      delete: async (k: string) => { r2Store.delete(k); },
    } as unknown as R2Bucket;
    const r2Env = { ...env, ARTIFACT_STORAGE_MODE: "r2", ARTIFACTS_R2: mockR2 };

    const inpRes = await worker.fetch(
      new Request(`https://example.com/v1/missions/${mission.mission_id}/inputs`, {
        method: "POST",
        headers: { Authorization: `Bearer ${plannerKey}`, "Content-Type": "application/json" },
        body: JSON.stringify({
          source_type: "DIRECT_UPLOAD",
          kind: "document",
          title: "brief.txt",
          mime_type: "text/plain",
          content_base64: btoa(payloadText),
          sha256: validSha,
          size_bytes: payloadBytes.byteLength,
        }),
      }),
      r2Env
    );
    expect(inpRes.status).toBe(201);
    const { input_id } = await j(inpRes);

    const crossProjDl = await worker.fetch(
      new Request(`https://example.com/v1/inputs/${input_id}/download`, {
        headers: { Authorization: `Bearer ${otherNodeKey}` },
      }),
      r2Env
    );
    expect(crossProjDl.status).toBe(403);
  });

  it("Task execution guardrails enforce timeout_secs on expired lease and max_revisions cap on QA cycles", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    const qaRes = await api("/v1/admin/nodes", {
      method: "POST",
      key: operatorKey,
      body: { node_id: "CTR-04", role: "qa", label: "QA", project_ids: [projectId] },
    });
    const qaKey = (await j(qaRes)).api_key as string;

    // 1. Test timeout_secs enforcement when lease expires past timeout_secs
    const tTimeoutRes = await api("/v1/tasks", {
      method: "POST",
      key: plannerKey,
      body: {
        project_id: projectId,
        run_id: "run_guard",
        target_role: "research",
        objective: "Timeout guardrail test",
        timeout_secs: 5,
      },
    });
    expect(tTimeoutRes.status).toBe(201);
    const { task_id: timeoutTaskId } = await j(tTimeoutRes);
    const clTimeout = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} });
    expect(clTimeout.status).toBe(200);

    // Fast-forward started_at & lease_expires_at in DO SQLite to trigger reconcileOverdueItemsSync
    const doId = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
    const stub = env.CONTROL_PLANE.get(doId);
    await (runInDurableObject as any)(stub, async (instance: any, state: any) => {
      const past = new Date(Date.now() - 120_000).toISOString().replace(/\.\d{3}Z$/, "Z");
      state.storage.sql.exec(
        `UPDATE tasks SET started_at = ?, lease_expires_at = ? WHERE id = ?`,
        past,
        past,
        timeoutTaskId
      );
      instance.reconcileOverdueItemsSync();
    });

    const afterTimeout = await j(await api(`/v1/tasks/${timeoutTaskId}`, { key: operatorKey }));
    expect(afterTimeout.status).toBe("dead_letter");

    // 2. Test max_revisions enforcement (max_revisions = 1 -> 1st revision requeues, 2nd transitions to failed)
    const tRevRes = await api("/v1/tasks", {
      method: "POST",
      key: plannerKey,
      body: {
        project_id: projectId,
        run_id: "run_guard",
        target_role: "research",
        objective: "Max revisions guardrail test",
        max_revisions: 1,
      },
    });
    expect(tRevRes.status).toBe(201);
    const { task_id: revTaskId } = await j(tRevRes);

    // Attempt 1 -> REVISION_REQUESTED (count = 1 <= 1 -> requeued)
    const c1 = await j(await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} }));
    expect(c1.task_id).toBe(revTaskId);
    await api(`/v1/tasks/${revTaskId}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": c1.lease_token },
      body: { fencing_token: c1.fencing_token, result: { draft: 1 } },
    });
    const r1 = await api(`/v1/tasks/${revTaskId}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "REVISION_REQUESTED", quality_score: 50, notes: "Needs more depth" },
    });
    expect(r1.status).toBe(200);
    expect((await j(r1)).status).toBe("queued");

    // Attempt 2 -> REVISION_REQUESTED (count = 2 > max_revisions=1 -> failed!)
    const c2 = await j(await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} }));
    expect(c2.task_id).toBe(revTaskId);
    await api(`/v1/tasks/${revTaskId}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": c2.lease_token },
      body: { fencing_token: c2.fencing_token, result: { draft: 2 } },
    });
    const r2 = await api(`/v1/tasks/${revTaskId}/qa-review`, {
      method: "POST",
      key: qaKey,
      body: { decision: "REVISION_REQUESTED", quality_score: 55, notes: "Still insufficient" },
    });
    expect(r2.status).toBe(200);
    const r2Body = await j(r2);
    expect(r2Body.status).toBe("failed");
    expect(r2Body.qa_status).toBe("rejected");

    const revTaskNow = await j(await api(`/v1/tasks/${revTaskId}`, { key: operatorKey }));
    expect(revTaskNow.status).toBe("failed");
    expect(revTaskNow.qa_status).toBe("rejected");
    expect(revTaskNow.revision_count).toBe(2);
  });
});
