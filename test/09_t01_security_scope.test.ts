import { beforeEach, describe, expect, it } from "vitest";
import { env, runInDurableObject, SELF } from "cloudflare:test";
import worker, { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp } from "./helpers.js";

const j = async (r: Response) => (await r.json()) as any;
const PROJECT_B = "project_b";

async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const buf = await crypto.subtle.digest("SHA-256", bytes);
  return Array.from(new Uint8Array(buf)).map((b) => b.toString(16).padStart(2, "0")).join("");
}

async function insertProject(projectId: string): Promise<void> {
  const stub = env.CONTROL_PLANE.get(env.CONTROL_PLANE.idFromName("global-control-plane-v1"));
  await (runInDurableObject as any)(stub, async (_i: any, state: any) => {
    state.storage.sql.exec(
      `INSERT OR IGNORE INTO projects (id, name, status, token_budget, token_reserved, token_used, artifact_bytes_used, policy_json, created_at, updated_at)
       VALUES (?, ?, 'active', 1000000, 0, 0, 0, '{}', datetime('now'), datetime('now'))`,
      projectId, projectId
    );
  });
}

async function insertArtifact(artifactId: string, projectId: string, taskId: string): Promise<void> {
  const stub = env.CONTROL_PLANE.get(env.CONTROL_PLANE.idFromName("global-control-plane-v1"));
  await (runInDurableObject as any)(stub, async (_i: any, state: any) => {
    state.storage.sql.exec(
      `INSERT INTO artifacts (id, project_id, task_id, node_id, kind, title, version, mime_type, storage_backend, storage_key, sha256, size_bytes, summary, upload_status, created_at)
       VALUES (?, ?, ?, 'CTR-02', 'report', 'fixture.txt', 1, 'text/plain', 'do_blob', ?, ?, 1, '', 'ready', datetime('now'))`,
      artifactId, projectId, taskId, `do_blob:${artifactId}`, "0".repeat(64)
    );
  });
}

async function createNode(operatorKey: string, nodeId: string, role: string, projectIds: string[]): Promise<string> {
  const res = await api("/v1/admin/nodes", {
    method: "POST", key: operatorKey,
    body: { node_id: nodeId, role, label: nodeId, project_ids: projectIds },
  });
  expect(res.status).toBe(201);
  return (await j(res)).api_key as string;
}

async function createTask(operatorKey: string, projectId: string, extra: Record<string, unknown> = {}): Promise<string> {
  const res = await api("/v1/tasks", {
    method: "POST", key: operatorKey,
    body: { project_id: projectId, target_role: "research", objective: `Task ${projectId}`, ...extra },
  });
  expect(res.status).toBe(201);
  return (await j(res)).task_id as string;
}

async function propose(key: string, body: Record<string, unknown>): Promise<Response> {
  return api("/v1/memory/propose", {
    method: "POST", key,
    body: {
      workstream: "ws_alpha", scope: "project", memory_type: "fact",
      title: "Memory title", summary_compact: "Memory summary",
      content: "Memory content unique", confidence: 0.9, ...body,
    },
  });
}

async function setupTwoProjects() {
  const seeded = await seedMvp();
  await insertProject(PROJECT_B);
  const plannerBKey = await createNode(seeded.operatorKey, "CTR-PB", "planner", [PROJECT_B]);
  const researchBKey = await createNode(seeded.operatorKey, "CTR-RB", "research", [PROJECT_B]);
  const qaAKey = await createNode(seeded.operatorKey, "CTR-QA", "qa", [seeded.projectId]);
  const taskA = await createTask(seeded.operatorKey, seeded.projectId);
  const taskB = await createTask(seeded.operatorKey, PROJECT_B);
  return { ...seeded, plannerBKey, researchBKey, qaAKey, taskA, taskB };
}

describe("Tiket #1 Paket Keamanan & Isolasi Scope", () => {
  beforeEach(() => clearRateLimitBucketsForTest());

  it("Item 1: signed upload PUT menegakkan 10 MB, MIME, dan x-artifact-sha256 wajib", async () => {
    const e = await setupTwoProjects();
    const claim = await j(await api("/v1/nodes/CTR-02/claim", { method: "POST", key: e.researchKey, body: {} }));
    expect(claim.task_id).toBe(e.taskA);

    async function initUpload(version: number, mime: string, size?: number) {
      const res = await api("/v1/artifacts/upload-url", {
        method: "POST", key: e.researchKey, headers: { "X-Lease-Token": claim.lease_token },
        body: {
          project_id: e.projectId, task_id: e.taskA, target_type: "artifact", kind: "report",
          title: `signed-${version}`, version, mime_type: mime, ...(size !== undefined ? { size_bytes: size } : {}),
        },
      });
      expect(res.status).toBe(201);
      return j(res);
    }

    const payload = new TextEncoder().encode("signed-payload");
    const sha = await sha256Hex(payload);

    // Tanpa header sha256 wajib ditolak.
    const noSha = await initUpload(1, "text/plain", payload.byteLength);
    const putNoSha = await api(noSha.upload_url, {
      method: "PUT", headers: { "Content-Type": "text/plain" }, body: "signed-payload",
    });
    expect([400, 422]).toContain(putNoSha.status);

    // MIME header tidak cocok dengan target / tidak diizinkan ditolak 415.
    const badMime = await initUpload(2, "text/plain", payload.byteLength);
    const putBadMime = await api(badMime.upload_url, {
      method: "PUT",
      headers: { "Content-Type": "application/x-msdownload", "X-Artifact-Sha256": sha },
      body: "signed-payload",
    });
    expect(putBadMime.status).toBe(415);

    // MIME target sendiri di luar allowlist ditolak 415 saat PUT.
    const badTarget = await initUpload(3, "application/x-msdownload", payload.byteLength);
    const putBadTarget = await api(badTarget.upload_url, {
      method: "PUT",
      headers: { "Content-Type": "application/x-msdownload", "X-Artifact-Sha256": sha },
      body: "signed-payload",
    });
    expect(putBadTarget.status).toBe(415);

    // Body di atas 10 MB ditolak 413.
    const big = new Uint8Array(10 * 1024 * 1024 + 1).fill(97);
    const bigSha = await sha256Hex(big);
    const bigInit = await initUpload(4, "text/plain");
    const putBig = await SELF.fetch(`https://example.com${bigInit.upload_url}`, {
      method: "PUT",
      headers: { "Content-Type": "text/plain", "X-Artifact-Sha256": bigSha },
      body: big,
    });
    expect(putBig.status).toBe(413);

    // Jalur sah tetap lulus.
    const okInit = await initUpload(5, "text/plain", payload.byteLength);
    const putOk = await api(okInit.upload_url, {
      method: "PUT",
      headers: { "Content-Type": "text/plain", "X-Artifact-Sha256": sha },
      body: "signed-payload",
    });
    expect(putOk.status).toBe(200);
  });

  it("Item 2: GET /v1/missions terisolasi per principal dan project_nodes", async () => {
    const e = await setupTwoProjects();
    const mA = await j(await api("/v1/missions", {
      method: "POST", key: e.operatorKey,
      body: { project_id: e.projectId, title: "Mission A", objective: "A" },
    }));
    const mB = await j(await api("/v1/missions", {
      method: "POST", key: e.operatorKey,
      body: { project_id: PROJECT_B, title: "Mission B", objective: "B" },
    }));

    const nodeList = await j(await api("/v1/missions", { key: e.researchKey }));
    const nodeIds = nodeList.items.map((m: any) => m.id);
    expect(nodeIds).toContain(mA.mission_id);
    expect(nodeIds).not.toContain(mB.mission_id);

    const cross = await api(`/v1/missions?project_id=${PROJECT_B}`, { key: e.researchKey });
    expect(cross.status).toBe(403);

    const opList = await j(await api("/v1/missions", { key: e.operatorKey }));
    const opIds = opList.items.map((m: any) => m.id);
    expect(opIds).toContain(mA.mission_id);
    expect(opIds).toContain(mB.mission_id);
  });

  it("Item 3: getMission membuang hanya lease_token_hash, kolom non-rahasia utuh", async () => {
    const e = await setupTwoProjects();
    const mission = await j(await api("/v1/missions", {
      method: "POST", key: e.operatorKey,
      body: { project_id: e.projectId, title: "Mission hash", objective: "hash" },
    }));
    const taskId = await createTask(e.operatorKey, e.projectId, { mission_id: mission.mission_id });
    const claim = await j(await api("/v1/nodes/CTR-02/claim", { method: "POST", key: e.researchKey, body: {} }));
    expect(claim.task_id).toBeDefined();

    const res = await api(`/v1/missions/${mission.mission_id}`, { key: e.operatorKey });
    expect(res.status).toBe(200);
    const body = await j(res);
    const task = body.tasks.find((t: any) => t.id === taskId);
    expect(task).toBeDefined();
    expect(task).not.toHaveProperty("lease_token_hash");
    expect(JSON.stringify(body)).not.toContain("lease_token_hash");
    // Kolom non-rahasia tetap dikembalikan utuh (revisi audit WSL2).
    expect(task).toHaveProperty("result_json");
    expect(task).toHaveProperty("context_hash");
    expect(task).toHaveProperty("result_hash");
    expect(typeof task.context_hash).toBe("string");
    expect(task.context_hash.length).toBeGreaterThan(0);
  });

  it("Item 4: memory governance dan referensi lintas project ditutup", async () => {
    const e = await setupTwoProjects();

    const mA = await j(await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, title: "Memory A", content: "Content A governance",
    }));
    const mB = await j(await propose(e.researchBKey, {
      project_id: PROJECT_B, workstream: "ws_beta", source_task_id: e.taskB, title: "Memory B", content: "Content B governance",
    }));
    expect((await api(`/v1/memory/${mA.memory_id}/promote`, { method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test" } })).status).toBe(200);

    // Planner project A tidak boleh promote candidate project B.
    expect((await api(`/v1/memory/${mB.memory_id}/promote`, { method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test" } })).status).toBe(403);
    // Supersede lintas project ditolak.
    expect([403, 422]).toContain((await api(`/v1/memory/${mA.memory_id}/supersede`, {
      method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test", new_memory_id: mB.memory_id },
    })).status);
    // Feedback lintas project ditolak.
    expect([403, 404, 422]).toContain((await api(`/v1/memory/${mB.memory_id}/feedback`, {
      method: "POST", key: e.researchKey, body: { task_id: e.taskA, outcome: "helped_task" },
    })).status);
    // Relation lintas project ditolak.
    expect([403, 422]).toContain((await api("/v1/memory/relations", {
      method: "POST", key: e.plannerKey,
      body: { from_memory_id: mA.memory_id, to_memory_id: mB.memory_id, relation_type: "supports" },
    })).status);

    // Candidate shared_skill tidak dikembalikan ke node biasa.
    const sharedCand = await j(await propose(e.researchBKey, {
      project_id: null, scope: "shared_skill", workstream: "ws_beta", source_task_id: e.taskB,
      title: "Generic shared candidate", content: "Generic candidate content",
    }));
    expect([403, 404]).toContain((await api(`/v1/memory/${sharedCand.memory_id}`, { key: e.researchKey })).status);

    // Propose project A dengan source_task project B ditolak.
    expect([403, 422]).toContain((await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskB, title: "Cross source", content: "Cross source content",
    })).status);

    // Artefak project B sebagai referensi silang ditolak di propose, proposal, qa-review, mission input.
    await insertArtifact("art_fixture_b", PROJECT_B, e.taskB);
    const artB = { artifact_id: "art_fixture_b" };
    expect([403, 422]).toContain((await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, source_artifact_id: artB.artifact_id,
      title: "Cross artifact", content: "Cross artifact content",
    })).status);

    await insertArtifact("art_fixture_a", e.projectId, e.taskA);
    const artA = { artifact_id: "art_fixture_a" };
    expect([403, 422]).toContain((await api("/v1/optimization-proposals", {
      method: "POST", key: e.researchKey,
      body: {
        project_id: e.projectId, proposal_type: "EFFICIENCY_GAIN", title: "Cross proposal",
        sop_target_key: "sop-x", summary: "cross", quality_delta: 1,
        before_artifact_id: artA.artifact_id, after_artifact_id: artB.artifact_id,
      },
    })).status);

    const missionA = await j(await api("/v1/missions", {
      method: "POST", key: e.operatorKey,
      body: { project_id: e.projectId, title: "Mission input cross", objective: "x" },
    }));
    expect([403, 422]).toContain((await api(`/v1/missions/${missionA.mission_id}/inputs`, {
      method: "POST", key: e.plannerKey,
      body: {
        task_id: e.taskB, source_type: "GOOGLE_DRIVE", kind: "gdrive_file", title: "cross input",
        drive_url: "https://drive.google.com/file/d/1234567890abcdef/view",
      },
    })).status);

    // QA review dengan sample artifact project lain ditolak.
    const claim = await j(await api("/v1/nodes/CTR-02/claim", { method: "POST", key: e.researchKey, body: {} }));
    await api(`/v1/tasks/${claim.task_id}/complete`, {
      method: "POST", key: e.researchKey, headers: { "X-Lease-Token": claim.lease_token },
      body: { fencing_token: claim.fencing_token, result: { ok: true } },
    });
    expect([403, 422]).toContain((await api(`/v1/tasks/${claim.task_id}/qa-review`, {
      method: "POST", key: e.qaAKey,
      body: { decision: "APPROVED", quality_score: 95, sample_artifact_id: artB.artifact_id },
    })).status);
  });

  it("Item 5: workstream fail-closed, Zod strict, shared_skill opt-in, dedup dan LIKE escape", async () => {
    const e = await setupTwoProjects();

    const mProj = await j(await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, title: "Alpha scoped rule",
      content: "Scoped alpha content zeta", workstream: "ws_alpha",
    }));
    await api(`/v1/memory/${mProj.memory_id}/promote`, { method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test" } });

    const mShared = await j(await propose(e.researchKey, {
      project_id: null, scope: "shared_skill", source_task_id: e.taskA, title: "Generic zeta skill",
      content: "Generic zeta content", workstream: "ws_shared",
    }));
    await api(`/v1/memory/${mShared.memory_id}/promote`, { method: "POST", key: e.operatorKey, body: {} });

    // Field asing ditolak 400, bukan dibuang diam-diam.
    expect((await api("/v1/memory/search", {
      method: "POST", key: e.researchKey,
      body: { project_id: e.projectId, query: "zeta", workstream_typo: "ws_alpha" },
    })).status).toBe(400);
    expect((await api("/v1/memory/search", {
      method: "POST", key: e.researchKey,
      body: { project_id: e.projectId, query: "zeta", filters: { run_id: "run_1", bogus: true } },
    })).status).toBe(400);

    // Filter workstream aktif tanpa opt-in: shared_skill tidak bocor.
    const scopedRes = await api("/v1/memory/search", {
      method: "POST", key: e.researchKey,
      body: { project_id: e.projectId, query: "zeta", workstream: "ws_alpha" },
    });
    expect(scopedRes.status).toBe(200);
    const scoped = await j(scopedRes);
    expect(scoped.items.map((x: any) => x.id)).toEqual([mProj.memory_id]);

    // Opt-in eksplisit pun tetap tunduk filter workstream.
    const scopedOptIn = await j(await api("/v1/memory/search", {
      method: "POST", key: e.researchKey,
      body: { project_id: e.projectId, query: "zeta", workstream: "ws_alpha", include_shared_skill: true },
    }));
    expect(scopedOptIn.items.map((x: any) => x.id)).toEqual([mProj.memory_id]);

    // Payload helper v5.7.0 yang sah (include_shared_skill eksplisit, tanpa workstream) tetap jalan.
    const helperShape = await api("/v1/memory/search", {
      method: "POST", key: e.researchKey,
      body: {
        project_id: e.projectId, query: "zeta", include_shared_skill: true, top_k: 5, detail_level: "compact",
      },
    });
    expect(helperShape.status).toBe(200);
    expect((await j(helperShape)).items.map((x: any) => x.id)).toContain(mShared.memory_id);

    // Dedup sadar workstream/run: konten sama di workstream lain adalah entri baru.
    const dup1 = await j(await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, run_id: "run_1", workstream: "ws_alpha",
      title: "Dup title", content: "Identical dedup content",
    }));
    const dup2Res = await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, run_id: "run_2", workstream: "ws_beta",
      title: "Dup title", content: "Identical dedup content",
    });
    expect(dup2Res.status).toBe(201);
    expect((await j(dup2Res)).memory_id).not.toBe(dup1.memory_id);

    // Wildcard LIKE di-escape: query "%" hanya cocok literal, bukan semua baris.
    const mPct = await j(await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, title: "Coverage 100% rule",
      content: "Percent literal content", workstream: "ws_alpha",
    }));
    await api(`/v1/memory/${mPct.memory_id}/promote`, { method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test" } });
    const pctSearch = await j(await api("/v1/memory/search", {
      method: "POST", key: e.researchKey,
      body: { project_id: e.projectId, query: "%", include_shared_skill: false },
    }));
    expect(pctSearch.items.map((x: any) => x.id)).toEqual([mPct.memory_id]);
  });

  it("Item 6: backfill Vectorize selaras status active dan tidak menandai indexed palsu", async () => {
    const e = await setupTwoProjects();
    const mem = await j(await propose(e.researchKey, {
      project_id: e.projectId, source_task_id: e.taskA, title: "Backfill rule", content: "Backfill content",
    }));
    await api(`/v1/memory/${mem.memory_id}/promote`, { method: "POST", key: e.plannerKey, body: { approval_note: "ACC GAYUH WA test" } });

    const stub = env.CONTROL_PLANE.get(env.CONTROL_PLANE.idFromName("global-control-plane-v1"));
    const upserted: any[] = [];
    const deleted: string[] = [];
    let revokeOnUpsert = false;
    await (runInDurableObject as any)(stub, async (instance: any, state: any) => {
      const mockVectorize = {
        upsert: async (vectors: any[]) => {
          upserted.push(...vectors);
          if (revokeOnUpsert) {
            state.storage.sql.exec(`UPDATE memory_entries SET status = 'revoked' WHERE id = ?`, mem.memory_id);
          }
          return { count: vectors.length };
        },
        query: async () => ({ matches: [] }),
        deleteByIds: async (ids: string[]) => { deleted.push(...ids); return { count: ids.length }; },
      };
      const mockAi = { run: async (m: string, input: any) => ({ data: input.text.map(() => new Array(1024).fill(0.01)) }) };
      const baseEnv = { ...instance.env, MEMORY_SEARCH_MODE: "vectorize", AI: mockAi, MEMORY_VECTORIZE: mockVectorize };

      // Index belum siap: upserted 0 dan index_status tidak boleh 'indexed'.
      state.storage.sql.exec(`UPDATE memory_entries SET index_status = 'pending' WHERE id = ?`, mem.memory_id);
      instance.env = { ...baseEnv, VECTORIZE_INDEX_READY: "false" };
      const notReady = await instance.backfillVectorizeV2("op_android_main", {});
      expect(notReady.body.upserted).toBe(0);
      let row = state.storage.sql.exec(`SELECT index_status FROM memory_entries WHERE id = ?`, mem.memory_id).one();
      expect(row.index_status).not.toBe("indexed");

      // Index siap: metadata status harus 'active', bukan 'APPROVED'.
      instance.env = { ...baseEnv, VECTORIZE_INDEX_READY: "true" };
      const ready = await instance.backfillVectorizeV2("op_android_main", {});
      expect(ready.body.upserted).toBeGreaterThanOrEqual(1);
      const vec = upserted.find((v) => v.id === mem.memory_id);
      expect(vec.metadata.status).toBe("active");
      row = state.storage.sql.exec(`SELECT index_status FROM memory_entries WHERE id = ?`, mem.memory_id).one();
      expect(row.index_status).toBe("indexed");

      // Entri yang revoked selama await upsert tidak hidup kembali sebagai indexed.
      state.storage.sql.exec(`UPDATE memory_entries SET status = 'active', index_status = 'pending' WHERE id = ?`, mem.memory_id);
      revokeOnUpsert = true;
      await instance.backfillVectorizeV2("op_android_main", {});
      row = state.storage.sql.exec(`SELECT status, index_status FROM memory_entries WHERE id = ?`, mem.memory_id).one();
      expect(row.status).toBe("revoked");
      expect(row.index_status).not.toBe("indexed");
      expect(deleted).toContain(mem.memory_id);
    });
  });

  it("Item 7: seed-mvp rate limit + schema strict, onError tersanitasi", async () => {
    // Kegagalan bootstrap beruntun dari satu IP kena rate limit 429.
    const attackerIp = "203.0.113.10";
    let lastStatus = 0;
    for (let i = 0; i < 11; i++) {
      const res = await SELF.fetch("https://example.com/v1/admin/seed-mvp", {
        method: "POST",
        headers: { "X-Bootstrap-Token": "wrong-token", "Content-Type": "application/json", "CF-Connecting-IP": attackerIp },
        body: JSON.stringify({}),
      });
      lastStatus = res.status;
    }
    expect(lastStatus).toBe(429);

    // Urutan rate limit sebelum token (revisi audit WSL2): token yang BENAR
    // dari IP yang sudah ter-limit tetap ditolak 429 + Retry-After.
    const correctButLimited = await SELF.fetch("https://example.com/v1/admin/seed-mvp", {
      method: "POST",
      headers: { "X-Bootstrap-Token": "test-bootstrap-token-32chars-minimum", "Content-Type": "application/json", "CF-Connecting-IP": attackerIp },
      body: JSON.stringify({}),
    });
    expect(correctButLimited.status).toBe(429);
    expect(correctButLimited.headers.get("Retry-After")).toBeTruthy();

    // IP lain dengan token benar tetap lolos (201 = seed pertama berhasil).
    const otherIp = await SELF.fetch("https://example.com/v1/admin/seed-mvp", {
      method: "POST",
      headers: { "X-Bootstrap-Token": "test-bootstrap-token-32chars-minimum", "Content-Type": "application/json", "CF-Connecting-IP": "203.0.113.20" },
      body: JSON.stringify({}),
    });
    expect(otherIp.status).toBe(201);

    // Schema strict: field asing ditolak 400 walau token benar (IP bersih).
    const strict = await SELF.fetch("https://example.com/v1/admin/seed-mvp", {
      method: "POST",
      headers: { "X-Bootstrap-Token": "test-bootstrap-token-32chars-minimum", "Content-Type": "application/json", "CF-Connecting-IP": "203.0.113.30" },
      body: JSON.stringify({ project_token_budget: 1000, bogus_field: true }),
    });
    expect(strict.status).toBe(400);

    // Seed dari IP lain di atas adalah seed sah yang dipakai lanjut.
    const seededBody = await j(otherIp);
    expect(seededBody.project_id).toBe("prj_mvp_01");
    const seeded = { researchKey: seededBody.nodes["CTR-02"].api_key as string };

    // Error internal tidak membocorkan err.message ke klien.
    const brokenEnv = { ...env, CONTROL_PLANE: undefined } as any;
    const errRes = await worker.fetch(
      new Request("https://example.com/v1/nodes", {
        headers: { Authorization: `Bearer ${seeded.researchKey}` },
      }),
      brokenEnv
    );
    expect(errRes.status).toBe(500);
    const errBody = await j(errRes);
    expect(errBody.error).toBe("INTERNAL_ERROR");
    expect(errBody.detail).toBeUndefined();
    expect(JSON.stringify(errBody)).not.toContain("Cannot read");
  });
});
