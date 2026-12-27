import { describe, it, expect, beforeEach } from "vitest";
import { SELF } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { signArtifactHmac } from "../packages/protocol/src/index.js";
import memoryEval from "../fixtures/cp0/memory_eval_id_en.json" assert { type: "json" };
import { api, seedMvp } from "./helpers.js";

describe("Practical Working Mode — Memory Governance", () => {
  it("allows propose & search without project_id and without source_task_id", async () => {
    const { plannerKey, researchKey } = await seedMvp();

    const pProj = await api("/v1/memory/propose", {
      method: "POST",
      key: researchKey,
      body: {
        workstream: "ehginideh",
        scope: "project",
        memory_type: "decision",
        title: "Alur ACC Konten ehginideh",
        summary_compact: "Semua konten wajib ACC GAYUH sebelum publish",
        content: "Sumber: ACC GAYUH WA | Berlaku: 2026-12-27. Semua konten ehginideh wajib ACC GAYUH.",
      },
    });
    expect(pProj.status).toBe(201);
    const projBody = (await pProj.json()) as any;
    expect(projBody.status).toBe("candidate");
    expect(projBody.governance_reminder).toContain("CANDIDATE");

    const pGlobal = await api("/v1/memory/propose", {
      method: "POST",
      key: plannerKey,
      body: {
        workstream: "global",
        scope: "shared_skill",
        memory_type: "decision",
        title: "Aturan Ringkas Studio",
        summary_compact: "Eksekusi langsung tanpa birokrasi task ID",
        content: "Sumber: ACC GAYUH WA | Berlaku: 2026-12-27. Kerja cepat, keputusan besar lewat kurator ke WA.",
      },
    });
    expect(pGlobal.status).toBe(201);
    const globalBody = (await pGlobal.json()) as any;

    // Planner without approval_note -> 400
    const noNote = await api(`/v1/memory/${projBody.memory_id}/promote`, {
      method: "POST",
      key: plannerKey,
      body: {},
    });
    expect(noNote.status).toBe(400);
    expect(((await noNote.json()) as any).error).toBe("APPROVAL_NOTE_REQUIRED");

    // Promote both project & shared_skill with approval_note
    const okProj = await api(`/v1/memory/${projBody.memory_id}/promote`, {
      method: "POST",
      key: plannerKey,
      body: { approval_note: "ACC GAYUH WA 2026-12-27" },
    });
    expect(okProj.status).toBe(200);

    const okGlobal = await api(`/v1/memory/${globalBody.memory_id}/promote`, {
      method: "POST",
      key: plannerKey,
      body: { approval_note: "ACC GAYUH WA 2026-12-27" },
    });
    expect(okGlobal.status).toBe(200);

    // Search WITHOUT project_id
    const sRes = await api("/v1/memory/search", {
      method: "POST",
      key: researchKey,
      body: { query: "ACC Konten ehginideh", workstream: "ehginideh" },
    });
    expect(sRes.status).toBe(200);
    const sBody = (await sRes.json()) as any;
    expect(sBody.items.some((x: any) => x.id === projBody.memory_id)).toBe(true);
  });

  it("supports GET /v1/memory list with proposer/dates, planner revoke, and valid_until filtering", async () => {
    const { plannerKey, researchKey } = await seedMvp();

    const expProp = await api("/v1/memory/propose", {
      method: "POST",
      key: researchKey,
      body: {
        workstream: "promo",
        scope: "project",
        memory_type: "fact",
        title: "Promo Tahun Lalu",
        summary_compact: "Promo sudah berakhir",
        content: "Diskon lama yang harus tersaring valid_until.",
        valid_until: "2020-01-01",
      },
    });
    expect(expProp.status).toBe(201);
    const expMem = (await expProp.json()) as any;

    // Planner lists candidates and sees author_node_id + proposed_by + valid_until
    const listCand = await api("/v1/memory?status=candidate&workstream=promo", {
      method: "GET",
      key: plannerKey,
    });
    expect(listCand.status).toBe(200);
    const listCandBody = (await listCand.json()) as any;
    const found = listCandBody.items.find((x: any) => x.id === expMem.memory_id);
    expect(found).toBeTruthy();
    expect(found.proposed_by).toBeTruthy();
    expect(found.created_at).toBeTruthy();
    expect(found.valid_until).toBe("2020-01-01T23:59:59.999Z");
    expect(found.is_expired).toBe(true);

    // Promote expired item -> search MUST NOT return it
    expect(
      (
        await api(`/v1/memory/${expMem.memory_id}/promote`, {
          method: "POST",
          key: plannerKey,
          body: { approval_note: "ACC GAYUH WA test" },
        })
      ).status
    ).toBe(200);

    const searchExp = await api("/v1/memory/search", {
      method: "POST",
      key: researchKey,
      body: { query: "Promo Tahun Lalu", workstream: "promo" },
    });
    expect(((await searchExp.json()) as any).items.length).toBe(0);

    // Worker cannot revoke (403) nor list revoked (403)
    expect(
      (
        await api(`/v1/memory/${expMem.memory_id}/revoke`, {
          method: "POST",
          key: researchKey,
          body: { approval_note: "ACC GAYUH WA" },
        })
      ).status
    ).toBe(403);
    expect((await api("/v1/memory?status=revoked", { method: "GET", key: researchKey })).status).toBe(403);

    // Planner revoke without approval_note -> 400, with approval_note -> 200
    expect(
      (
        await api(`/v1/memory/${expMem.memory_id}/revoke`, {
          method: "POST",
          key: plannerKey,
          body: {},
        })
      ).status
    ).toBe(400);
    const revOk = await api(`/v1/memory/${expMem.memory_id}/revoke`, {
      method: "POST",
      key: plannerKey,
      body: { approval_note: "ACC GAYUH WA clean slate", reason: "Promo kedaluwarsa" },
    });
    expect(revOk.status).toBe(200);
    expect(((await revOk.json()) as any).status).toBe("revoked");
  });
});
