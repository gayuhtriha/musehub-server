import { describe, it, expect, beforeEach } from "vitest";
import { SELF } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { signArtifactHmac } from "../packages/protocol/src/index.js";
import memoryEval from "../fixtures/cp0/memory_eval_id_en.json" assert { type: "json" };
import { api, seedMvp } from "./helpers.js";

function toBase64(text: string): string {
  const bytes = new TextEncoder().encode(text);
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]!);
  }
  return btoa(bin);
}

describe("03 - Artifacts (Phase 0 BLOB + HMAC) & Global Vector Memory v1.2", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 25: Phase 0 artifact upload enforces 2 MB limit (413) and text MIME allowlist (415)", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Artifact task" },
    });
    const { task_id } = (await cr.json()) as any;
    const cl25 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(cl25.status).toBe(200);

    // Valid markdown artifact
    const okRes = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        task_id,
        kind: "report",
        title: "audit.md",
        mime_type: "text/markdown",
        content_base64: toBase64("# Audit Report\nAll clear."),
        summary: "Short summary",
      },
    });
    expect(okRes.status).toBe(201);
    const okData = (await okRes.json()) as any;
    expect(okData.storage_backend).toBe("do_blob");

    // Unsupported MIME -> 415 UNSUPPORTED_MEDIA_TYPE_PHASE0
    const badMime = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        task_id,
        kind: "report",
        title: "doc.pdf",
        mime_type: "application/pdf",
        content_base64: toBase64("%PDF-1.4"),
        summary: "PDF test",
      },
    });
    expect(badMime.status).toBe(415);
    expect(((await badMime.json()) as any).error).toBe("UNSUPPORTED_MEDIA_TYPE_PHASE0");

    // >2 MB -> 413 ARTIFACT_TOO_LARGE_PHASE0
    const over2Mb = new Uint8Array(2 * 1024 * 1024 + 64).fill(65);
    let bin = "";
    for (let i = 0; i < over2Mb.length; i += 8192) {
      bin += String.fromCharCode(...over2Mb.subarray(i, i + 8192));
    }
    const tooBig = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        task_id,
        kind: "report",
        title: "huge.txt",
        mime_type: "text/plain",
        content_base64: btoa(bin),
        summary: "Too big",
      },
    });
    expect(tooBig.status).toBe(413);
    expect(((await tooBig.json()) as any).error).toBe("ARTIFACT_TOO_LARGE_PHASE0");
  });

  it("Test 26: HMAC signed download URL works, rejects tampering/expiry, and supports PREV secret", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Download test" },
    });
    const { task_id } = (await cr.json()) as any;
    const cl26 = await api("/v1/nodes/CTR-02/claim", { method: "POST", key: researchKey });
    expect(cl26.status).toBe(200);

    const up = await api("/v1/artifacts", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        task_id,
        kind: "note",
        title: "hello.txt",
        mime_type: "text/plain",
        content_base64: toBase64("Hello MuseHub!"),
        summary: "Greeting",
      },
    });
    const { artifact_id: artifactId } = (await up.json()) as any;

    const meta = await api(`/v1/artifacts/${artifactId}`, { key: operatorKey });
    expect(meta.status).toBe(200);
    const metaJson = (await meta.json()) as any;
    expect(metaJson.download_url).toContain(`/v1/artifacts/${artifactId}/download?`);

    // Valid download without API key
    const dl = await SELF.fetch(`https://example.com${metaJson.download_url}`);
    expect(dl.status).toBe(200);
    expect(dl.headers.get("X-Content-Type-Options")).toBe("nosniff");
    expect(await dl.text()).toBe("Hello MuseHub!");

    // Tampered signature -> 403
    const tampered = await SELF.fetch(`https://example.com${metaJson.download_url}tamper`);
    expect(tampered.status).toBe(403);

    // Expired timestamp -> 403
    const expired = await SELF.fetch(
      `https://example.com/v1/artifacts/${artifactId}/download?exp=1000&sig=deadbeef`
    );
    expect(expired.status).toBe(403);

    // Previous secret rotation support
    const futureExp = Math.floor(Date.now() / 1000) + 120;
    const prevSig = await signArtifactHmac(
      "prev-artifact-signing-secret-32chars-min",
      artifactId,
      projectId,
      futureExp
    );
    const prevDl = await SELF.fetch(
      `https://example.com/v1/artifacts/${artifactId}/download?exp=${futureExp}&sig=${prevSig}`
    );
    expect(prevDl.status).toBe(200);
  });

  it("Test 28: Global Vector Memory v1.2 lifecycle (propose -> promote -> feedback -> relations -> supersede -> revoke)", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Memory task" },
    });
    const { task_id } = (await cr.json()) as any;

    // 1. Propose candidate memory
    const p1 = await api("/v1/memory/propose", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        workstream: "backend",
        scope: "project",
        memory_type: "lesson_learned",
        title: "Use transactionSync in DO",
        summary_compact: "Avoid await inside transactionSync",
        content: "Always compute crypto.subtle outside transactionSync in ControlPlaneDO.",
        source_task_id: task_id,
        confidence: 0.9,
      },
    });
    expect(p1.status).toBe(201);
    const m1 = (await p1.json()) as any; m1.id = m1.memory_id;
    expect(m1.status).toBe("candidate");

    // Candidate must NOT appear in search
    const sCand = await api("/v1/memory/search", {
      method: "POST",
      key: researchKey,
      body: { project_id: projectId, query: "transactionSync", top_k: 5 },
    });
    expect(sCand.status).toBe(200);
    expect(((await sCand.json()) as any).items.length).toBe(0);

    // Worker cannot promote (403)
    const workerProm = await api(`/v1/memory/${m1.id}/promote`, {
      method: "POST",
      key: researchKey,
      body: {},
    });
    expect(workerProm.status).toBe(403);

    // Planner promotes -> active
    const prom = await api(`/v1/memory/${m1.id}/promote`, {
      method: "POST",
      key: plannerKey,
      body: { approval_note: "ACC GAYUH WA test" },
    });
    expect(prom.status).toBe(200);
    expect(((await prom.json()) as any).status).toBe("active");

    // Search now finds active memory
    const sAct = await api("/v1/memory/search", {
      method: "POST",
      key: researchKey,
      body: { project_id: projectId, query: "transactionSync", top_k: 5 },
    });
    const sActData = (await sAct.json()) as any;
    expect(sActData.items.length).toBe(1);
    expect(sActData.items[0].id).toBe(m1.id);

    // Feedback updates usefulness_score
    const fb = await api(`/v1/memory/${m1.id}/feedback`, {
      method: "POST",
      key: researchKey,
      body: { task_id, outcome: "helped_task", note: "Prevented race" },
    });
    expect(fb.status).toBe(200);

    // Propose & promote m2, link relation, then supersede m1 -> m2
    const p2 = await api("/v1/memory/propose", {
      method: "POST",
      key: researchKey,
      body: {
        project_id: projectId,
        workstream: "backend",
        scope: "project",
        memory_type: "lesson_learned",
        title: "Use transactionSync v2",
        summary_compact: "Updated DO transactionSync guidance",
        content: "Compute crypto.subtle and R2 put outside transactionSync.",
        source_task_id: task_id,
        confidence: 0.95,
      },
    });
    const m2 = (await p2.json()) as any; m2.id = m2.memory_id;
    await api(`/v1/memory/${m2.id}/promote`, { method: "POST", key: plannerKey, body: { approval_note: "ACC GAYUH WA test" } });

    const rel = await api("/v1/memory/relations", {
      method: "POST",
      key: plannerKey,
      body: { from_memory_id: m2.id, to_memory_id: m1.id, relation_type: "supersedes" },
    });
    expect(rel.status).toBe(201);

    const sup = await api(`/v1/memory/${m1.id}/supersede`, {
      method: "POST",
      key: plannerKey,
      body: { approval_note: "ACC GAYUH WA test", new_memory_id: m2.id, reason: "Replaced by v2" },
    });
    expect(sup.status).toBe(200);

    // Revoke m2 (operator only)
    const rev = await api(`/v1/memory/${m2.id}/revoke`, { method: "POST", key: operatorKey });
    expect(rev.status).toBe(200);
    const sAfter = await (
      await api("/v1/memory/search", {
        method: "POST",
        key: researchKey,
        body: { project_id: projectId, query: "transactionSync", top_k: 5 },
      })
    ).json() as any;
    expect(sAfter.items.length).toBe(0);
  });

  it("Test 29: shared_skill rejects project-specific IDs and allows sanitized generic skills", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    const cr = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Skill source" },
    });
    const { task_id } = (await cr.json()) as any;

    const badSkill = await api("/v1/memory/propose", {
      method: "POST",
      key: plannerKey,
      body: {
        project_id: null,
        workstream: "ops",
        scope: "shared_skill",
        memory_type: "skill",
        title: "Bad skill referencing CTR-02",
        summary_compact: "Should fail sanitization",
        content: "Always assign research tasks to CTR-02 on prj_default.",
        source_task_id: task_id,
        confidence: 0.9,
      },
    });
    expect(badSkill.status).toBe(201);
    const badMem = (await badSkill.json()) as any;
    const badProm = await api(`/v1/memory/${badMem.memory_id}/promote`, {
      method: "POST",
      key: operatorKey,
      body: {},
    });
    expect(badProm.status).toBe(422);

    const goodSkill = await api("/v1/memory/propose", {
      method: "POST",
      key: plannerKey,
      body: {
        project_id: null,
        workstream: "ops",
        scope: "shared_skill",
        memory_type: "skill",
        title: "Generic retry backoff",
        summary_compact: "Use exponential backoff on transient 5xx",
        content: "Wait 2s, 4s, 8s before retrying transient upstream 5xx responses.",
        source_task_id: task_id,
        confidence: 0.95,
      },
    });
    expect(goodSkill.status).toBe(201);
    const gs = (await goodSkill.json()) as any; gs.id = gs.memory_id;
    await api(`/v1/memory/${gs.id}/promote`, { method: "POST", key: operatorKey, body: {} });

    const s = await (
      await api("/v1/memory/search", {
        method: "POST",
        key: researchKey,
        body: { project_id: projectId, query: "exponential backoff", include_shared_skill: true, top_k: 5 },
      })
    ).json() as any;
    expect(s.items.some((x: any) => x.id === gs.id)).toBe(true);
  });

  it("Test 30: Bilingual ID-EN memory evaluation (16 cases in memory_eval_id_en.json)", async () => {
    const { operatorKey, plannerKey, researchKey, projectId } = await seedMvp();
    const idMap = new Map<string, string>();

    for (const c of memoryEval.cases) {
      const prop = await api("/v1/memory/propose", {
        method: "POST",
        key: operatorKey,
        body: {
          project_id: c.scope === "shared_skill" ? null : projectId,
          workstream: c.workstream,
          scope: c.scope,
          memory_type: "fact",
          title: c.title,
          summary_compact: c.summary_compact,
          content: c.content,
          confidence: 0.9,
        },
      });
      expect(prop.status).toBe(201);
      const created = (await prop.json()) as any;
      idMap.set(c.id, created.memory_id);
      const prom = await api(`/v1/memory/${created.memory_id}/promote`, {
        method: "POST",
        key: operatorKey,
        body: {},
      });
      expect(prom.status).toBe(200);
    }

    let idHits = 0;
    let enHits = 0;
    for (const c of memoryEval.cases) {
      const expectedId = idMap.get(c.id)!;
      const rId = (await (
        await api("/v1/memory/search", {
          method: "POST",
          key: researchKey,
          body: { project_id: projectId, query: c.query_id, include_shared_skill: true, top_k: 5 },
        })
      ).json()) as any;
      if (rId.items.some((x: any) => x.id === expectedId)) idHits++;

      const rEn = (await (
        await api("/v1/memory/search", {
          method: "POST",
          key: researchKey,
          body: { project_id: projectId, query: c.query_en, include_shared_skill: true, top_k: 5 },
        })
      ).json()) as any;
      if (rEn.items.some((x: any) => x.id === expectedId)) enHits++;
    }

    expect(idHits).toBeGreaterThanOrEqual(12);
    expect(enHits).toBeGreaterThanOrEqual(12);
  });
});
