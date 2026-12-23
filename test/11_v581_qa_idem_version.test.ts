import { beforeEach, describe, expect, it } from "vitest";
import { env, runInDurableObject } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp } from "./helpers.js";

const j = async (r: Response) => (await r.json()) as any;

function stub() {
  return env.CONTROL_PLANE.get(
    env.CONTROL_PLANE.idFromName("global-control-plane-v1")
  ) as any;
}

describe("v5.8.1 regressions: QA review migration, auto idempotency key, version", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("migrates legacy NOT NULL task_qa_reviews without losing data and operator QA review returns 200 with null reviewer", async () => {
    const e = await seedMvp();
    const created = await api("/v1/tasks", {
      method: "POST",
      key: e.operatorKey,
      body: {
        project_id: e.projectId,
        target_role: "research",
        objective: "Legacy QA reviewer migration task",
      },
    });
    expect(created.status).toBe(201);
    const taskId = (await j(created)).task_id as string;

    const claimed = await j(
      await api("/v1/nodes/CTR-02/claim", {
        method: "POST",
        key: e.researchKey,
        body: {},
      })
    );
    expect(claimed.task_id).toBe(taskId);

    const completed = await api(`/v1/tasks/${taskId}/complete`, {
      method: "POST",
      key: e.researchKey,
      headers: { "X-Lease-Token": claimed.lease_token },
      body: { fencing_token: claimed.fencing_token, result: { ok: true } },
    });
    expect(completed.status).toBe(200);

    await (runInDurableObject as any)(stub(), async (instance: any, state: any) => {
      const sql = state.storage.sql;
      sql.exec(`DROP TABLE task_qa_reviews`);
      sql.exec(`
        CREATE TABLE task_qa_reviews (
          id TEXT PRIMARY KEY,
          project_id TEXT NOT NULL REFERENCES projects(id) ON DELETE CASCADE,
          mission_id TEXT REFERENCES missions(id) ON DELETE SET NULL,
          task_id TEXT NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
          reviewer_node_id TEXT NOT NULL REFERENCES nodes(id),
          decision TEXT NOT NULL CHECK (decision IN ('APPROVED', 'REJECTED', 'REVISION_REQUESTED')),
          quality_score REAL NOT NULL CHECK (quality_score >= 0 AND quality_score <= 100),
          rubric_json TEXT NOT NULL DEFAULT '{}',
          notes TEXT NOT NULL DEFAULT '',
          sample_artifact_id TEXT REFERENCES artifacts(id) ON DELETE SET NULL,
          created_at TEXT NOT NULL
        );
      `);
      sql.exec(
        `INSERT INTO task_qa_reviews (
           id, project_id, mission_id, task_id, reviewer_node_id, decision,
           quality_score, rubric_json, notes, sample_artifact_id, created_at
         ) VALUES ('qar_legacy_1', ?, NULL, ?, 'CTR-02', 'APPROVED', 88, '{}', 'legacy preserved', NULL, '2026-01-01T00:00:00Z')`,
        e.projectId,
        taskId
      );

      expect(() => instance.migrateSchemaSync()).not.toThrow();
      expect(() => instance.migrateSchemaSync()).not.toThrow();

      const cols = sql
        .exec(`PRAGMA table_info(task_qa_reviews)`)
        .toArray() as Array<{ name: string; notnull: number }>;
      expect(cols.find((c) => c.name === "reviewer_node_id")?.notnull).toBe(0);

      const legacyRow = sql
        .exec(`SELECT * FROM task_qa_reviews WHERE id = 'qar_legacy_1'`)
        .toArray()[0] as any;
      expect(legacyRow).toBeDefined();
      expect(legacyRow.reviewer_node_id).toBe("CTR-02");
      expect(legacyRow.notes).toBe("legacy preserved");
      expect(legacyRow.decision).toBe("APPROVED");

      const indexes = sql
        .exec(
          `SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'task_qa_reviews'`
        )
        .toArray()
        .map((r: any) => r.name);
      expect(indexes).toContain("idx_qa_reviews_mission");
      expect(indexes).toContain("idx_qa_reviews_task");
    });

    const review = await api(`/v1/tasks/${taskId}/qa-review`, {
      method: "POST",
      key: e.operatorKey,
      body: { decision: "APPROVED", quality_score: 95 },
    });
    expect(review.status).toBe(200);
    const reviewBody = await j(review);

    await (runInDurableObject as any)(stub(), async (_instance: any, state: any) => {
      const row = state.storage.sql
        .exec(`SELECT reviewer_node_id, decision FROM task_qa_reviews WHERE id = ?`, reviewBody.review_id)
        .toArray()[0] as any;
      expect(row).toBeDefined();
      expect(row.reviewer_node_id).toBeNull();
      expect(row.decision).toBe("APPROVED");
    });
  });

  it("auto idempotency_key with uppercase node id passes, but secret prefixes still return 422", async () => {
    const e = await seedMvp();
    const autoKey = "msg-CTR-02-1798038000000-a1b2c3d4";
    const ok = await api("/v1/node-messages", {
      method: "POST",
      key: e.researchKey,
      body: {
        project_id: e.projectId,
        to_node: "CTR-01",
        kind: "PROGRESS",
        idempotency_key: autoKey,
        summary: "auto idempotency key",
        payload: {},
      },
    });
    expect(ok.status).toBe(201);

    for (const secretKey of [
      "sk-proj-abcdefghijklmnopqrstuvwx123456",
      "ghp_a1B2c3D4e5F6g7H8i9J0k1L2m3N4o5P6q7R8",
      "mh_n_abcdefghijklmnopqrstuvwx123456",
    ]) {
      const rejected = await api("/v1/node-messages", {
        method: "POST",
        key: e.researchKey,
        body: {
          project_id: e.projectId,
          to_node: "CTR-01",
          kind: "PROGRESS",
          idempotency_key: secretKey,
          summary: "secret idempotency key",
          payload: {},
        },
      });
      expect(rejected.status).toBe(422);
      expect((await j(rejected)).error).toBe("SECRET_DETECTED");
    }
  });
});
