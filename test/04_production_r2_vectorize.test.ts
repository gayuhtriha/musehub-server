import { describe, it, expect, beforeEach } from "vitest";
import { env, runInDurableObject } from "cloudflare:test";
import worker, { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp } from "./helpers.js";

function toBase64(text: string): string {
  const bytes = new TextEncoder().encode(text);
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]!);
  }
  return btoa(bin);
}

describe("04 - Production Mode (R2 + Vectorize + Workers AI) & Edge Cases", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 32: R2 mode allows application/pdf and streams download from ARTIFACTS_R2", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "R2 PDF upload" },
    });
    const { task_id } = (await cr.json()) as any;
    const cl32 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} });
    expect(cl32.status).toBe(200);

    const r2Store = new Map<string, Uint8Array>();
    const mockR2 = {
      put: async (key: string, val: Uint8Array) => {
        r2Store.set(key, val);
      },
      get: async (key: string) => {
        const data = r2Store.get(key);
        if (!data) return null;
        return { body: data };
      },
      delete: async (key: string) => {
        r2Store.delete(key);
      },
    } as unknown as R2Bucket;

    const r2Env = { ...env, ARTIFACT_STORAGE_MODE: "r2", ARTIFACTS_R2: mockR2 };

    const upReq = new Request("https://example.com/v1/artifacts", {
      method: "POST",
      headers: {
        Authorization: `Bearer ${researchKey}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        project_id: projectId,
        task_id,
        kind: "report",
        title: "spec.pdf",
        mime_type: "application/pdf",
        content_base64: toBase64("%PDF-1.4 mock pdf content"),
        summary: "PDF spec",
      }),
    });
    const upRes = await worker.fetch(upReq, r2Env);
    expect(upRes.status).toBe(201);
    const upJson = (await upRes.json()) as any;
    expect(upJson.storage_backend).toBe("r2");
    expect(r2Store.size).toBe(1);

    const metaRes = await worker.fetch(
      new Request(`https://example.com/v1/artifacts/${upJson.artifact_id}`, {
        headers: { Authorization: `Bearer ${operatorKey}` },
      }),
      r2Env
    );
    const metaJson = (await metaRes.json()) as any;
    const dlRes = await worker.fetch(
      new Request(`https://example.com${metaJson.download_url}`),
      r2Env
    );
    expect(dlRes.status).toBe(200);
    expect(await dlRes.text()).toBe("%PDF-1.4 mock pdf content");
  });

  it("Test 33: R2 orphan cleanup deletes uploaded object if DO metadata save fails", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "R2 orphan test" },
    });
    const { task_id } = (await cr.json()) as any;
    const cl33 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} });
    expect(cl33.status).toBe(200);

    const deletedKeys: string[] = [];
    const r2Store = new Map<string, Uint8Array>();
    const mockR2 = {
      put: async (key: string, val: Uint8Array) => {
        r2Store.set(key, val);
      },
      get: async () => null,
      delete: async (key: string) => {
        deletedKeys.push(key);
        r2Store.delete(key);
      },
    } as unknown as R2Bucket;

    const r2Env = { ...env, ARTIFACT_STORAGE_MODE: "r2", ARTIFACTS_R2: mockR2 };

    // Upload version 1 -> succeeds
    const payload = {
      project_id: projectId,
      task_id,
      kind: "report",
      title: "dup.md",
      version: 1,
      mime_type: "text/markdown",
      content_base64: toBase64("# v1"),
      summary: "v1",
    };
    const r1 = await worker.fetch(
      new Request("https://example.com/v1/artifacts", {
        method: "POST",
        headers: { Authorization: `Bearer ${researchKey}`, "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      }),
      r2Env
    );
    expect(r1.status).toBe(201);

    // Upload duplicate (same project_id, task_id, kind, title, version) -> DO returns 409 and R2 orphan is deleted
    const r2 = await worker.fetch(
      new Request("https://example.com/v1/artifacts", {
        method: "POST",
        headers: { Authorization: `Bearer ${researchKey}`, "Content-Type": "application/json" },
        body: JSON.stringify(payload),
      }),
      r2Env
    );
    expect(r2.status).toBe(409);
    expect(deletedKeys.length).toBe(1);
    expect(r2Store.size).toBe(1);
  });

  it("Test 34: Vectorize + Workers AI outbox sync and hybrid search work end-to-end", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Vectorize task" },
    });
    const { task_id } = (await cr.json()) as any;

    const p = await api("/v1/memory/propose", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        workstream: "ai",
        scope: "project",
        memory_type: "fact",
        title: "BGE-M3 1024-dim embeddings",
        summary_compact: "Cloudflare Workers AI generates 1024-dim vectors",
        content: "Use @cf/baai/bge-m3 for bilingual Indonesian-English vector retrieval.",
        source_task_id: task_id,
        confidence: 0.95,
      },
    });
    const mem = (await p.json()) as any;
    await api(`/v1/memory/${mem.memory_id}/promote`, { method: "POST", key: plannerKey, body: { approval_note: "ACC GAYUH WA test" } });

    const upsertedIds: string[] = [];
    const mockAi = {
      run: async () => ({ data: [new Array(1024).fill(0.01)] }),
    } as unknown as Ai;
    const mockVec = {
      upsert: async (vecs: Array<{ id: string }>) => {
        for (const v of vecs) upsertedIds.push(v.id);
        return { count: vecs.length };
      },
      deleteByIds: async () => ({ count: 0 }),
      query: async () => ({
        matches: [{ id: mem.memory_id, score: 0.91 }],
      }),
    } as unknown as VectorizeIndex;

    const id = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
    const stub = env.CONTROL_PLANE.get(id);
    await (runInDurableObject as any)(stub, async (instance: any, state: any) => {
      state.storage.sql.exec(
        `UPDATE vector_sync_outbox SET status = 'pending' WHERE memory_id = ?`,
        mem.memory_id
      );
      instance.env = {
        ...instance.env,
        MEMORY_SEARCH_MODE: "vectorize",
        VECTORIZE_INDEX_READY: "true",
        AI: mockAi,
        MEMORY_VECTORIZE: mockVec,
      };
      const out = await instance.processVectorOutboxOnce();
      expect(out.processed).toBeGreaterThanOrEqual(1);
      expect(upsertedIds).toContain(mem.memory_id);

      const searchRes = await instance.searchMemory(
        { kind: "node", nodeId: "CTR-02", role: "research", prefix: "mh_n_" },
        {
          project_id: projectId,
          query: "bilingual embeddings",
          include_shared_skill: true,
          top_k: 5,
          detail_level: "compact",
        }
      );
      expect(searchRes.status).toBe(200);
      expect(searchRes.body.items.some((x: any) => x.id === mem.memory_id)).toBe(true);
    });
  });

  it("Test 35: Rejecting high-risk approval transitions task to cancelled", async () => {
    const { operatorKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        target_role: "research",
        objective: "Irreversible action",
        side_effect_risk: "irreversible",
      },
    });
    const created = (await cr.json()) as any;
    const dec = await api(`/v1/approvals/${created.approval_id}/decide`, {
      method: "POST",
      key: operatorKey,
      body: { decision: "reject", note: "Too risky" },
    });
    expect(dec.status).toBe(200);

    const task = await (await api(`/v1/tasks/${created.task_id}`, { key: operatorKey })).json() as any;
    expect(task.status).toBe("cancelled");
  });

  it("Test 36: GET /v1/dashboard/summary returns accurate project, approval, and node counts", async () => {
    const { operatorKey, projectId } = await seedMvp();
    await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Summary task" },
    });
    const sum = await (await api("/v1/dashboard/summary", { key: operatorKey })).json() as any;
    expect(typeof sum.pending_approvals_count).toBe("number");
    expect(Array.isArray(sum.actionable_events)).toBe(true);
    expect(Array.isArray(sum.nodes)).toBe(true);
    expect(sum.nodes.length).toBeGreaterThanOrEqual(3);
  });

  it("Test 37: Complete task rejects wrong fencing_token with 409 STALE_FENCING_OR_LEASE", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Fencing check" },
    });
    const { task_id } = (await cr.json()) as any;
    const claim = await (await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey })).json() as any;

    const badComp = await api(`/v1/tasks/${task_id}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": claim.lease_token },
      body: { fencing_token: claim.fencing_token + 5, actual_token_used: 10, result: { ok: true } },
    });
    expect(badComp.status).toBe(409);
    expect(((await badComp.json()) as any).error).toBe("STALE_FENCING_OR_LEASE");
  });

  it("Test 56: Worker POST /v1/artifacts inherits task.run_id for R2 storage_key and keeps legacy download compatibility", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const runId = "run_r2_consistency";
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, run_id: runId, target_role: "research", objective: "Worker R2 path" },
    });
    const { task_id } = (await cr.json()) as any;
    const cl56a = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} });
    expect(cl56a.status).toBe(200);
    const cl56aBody = (await cl56a.json()) as any;

    const r2Store = new Map<string, Uint8Array>();
    const mockR2 = {
      put: async (key: string, val: Uint8Array) => { r2Store.set(key, val); },
      get: async (key: string) => {
        const data = r2Store.get(key);
        return data ? { body: data } : null;
      },
      delete: async (key: string) => { r2Store.delete(key); },
    } as unknown as R2Bucket;

    const r2Env = { ...env, ARTIFACT_STORAGE_MODE: "r2", ARTIFACTS_R2: mockR2 };

    // Worker uploads WITHOUT explicit run_id in body
    const upRes = await worker.fetch(
      new Request("https://example.com/v1/artifacts", {
        method: "POST",
        headers: { Authorization: `Bearer ${researchKey}`, "Content-Type": "application/json" },
        body: JSON.stringify({
          project_id: projectId,
          task_id,
          kind: "report",
          title: "worker-out.md",
          mime_type: "text/markdown",
          content_base64: toBase64("# Worker output"),
          summary: "Worker output",
        }),
      }),
      r2Env
    );
    expect(upRes.status).toBe(201);
    const upJson = (await upRes.json()) as any;
    expect(upJson.storage_backend).toBe("r2");
    expect(r2Store.has(`projects/${projectId}/runs/${runId}/artifacts/${upJson.artifact_id}`)).toBe(true);

    // Complete first task so CTR-02 can claim the legacy task
    const comp56a = await api(`/v1/tasks/${task_id}/complete`, {
      method: "POST",
      key: researchKey,
      headers: { "X-Lease-Token": cl56aBody.lease_token },
      body: { fencing_token: cl56aBody.fencing_token, summary: "done", result: { ok: true } },
    });
    expect(comp56a.status).toBe(200);

    // Backward compatibility: artifact without run_id uses legacy key projects/{project_id}/artifacts/{artifact_id} and downloads cleanly
    const crNoRun = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Legacy R2 path without run_id" },
    });
    const { task_id: taskNoRunId } = (await crNoRun.json()) as any;
    const cl56b = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey, body: {} });
    expect(cl56b.status).toBe(200);
    const upLegacyRes = await worker.fetch(
      new Request("https://example.com/v1/artifacts", {
        method: "POST",
        headers: { Authorization: `Bearer ${researchKey}`, "Content-Type": "application/json" },
        body: JSON.stringify({
          project_id: projectId,
          task_id: taskNoRunId,
          kind: "report",
          title: "legacy.txt",
          mime_type: "text/plain",
          content_base64: toBase64("legacy payload"),
          summary: "legacy",
        }),
      }),
      r2Env
    );
    expect(upLegacyRes.status).toBe(201);
    const upLegacyJson = (await upLegacyRes.json()) as any;
    expect(r2Store.has(`projects/${projectId}/artifacts/${upLegacyJson.artifact_id}`)).toBe(true);

    const metaLegacy = await worker.fetch(
      new Request(`https://example.com/v1/artifacts/${upLegacyJson.artifact_id}`, { headers: { Authorization: `Bearer ${operatorKey}` } }),
      r2Env
    );
    expect(metaLegacy.status).toBe(200);
    const metaLegacyJson = (await metaLegacy.json()) as any;
    const dlLegacy = await worker.fetch(new Request(`https://example.com${metaLegacyJson.download_url}`), r2Env);
    expect(dlLegacy.status).toBe(200);
    expect(await dlLegacy.text()).toBe("legacy payload");
  });
});
