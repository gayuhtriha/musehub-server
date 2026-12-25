import { beforeEach, describe, expect, it } from "vitest";
import { env, runInDurableObject } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp, type SeededEnv } from "./helpers.js";

const j = async (r: Response) => (await r.json()) as any;
const PROJECT_B = "project_claim_eligibility_b";

function stub() {
  return env.CONTROL_PLANE.get(
    env.CONTROL_PLANE.idFromName("global-control-plane-v1")
  ) as any;
}

async function withSql<T>(fn: (sql: any) => T): Promise<T> {
  let out!: T;
  await (runInDurableObject as any)(stub(), async (_instance: any, state: any) => {
    out = fn(state.storage.sql);
  });
  return out;
}

async function insertProject(projectId: string): Promise<void> {
  await withSql((sql) => {
    sql.exec(
      `INSERT OR IGNORE INTO projects (id, name, status, token_budget, token_reserved, token_used, artifact_bytes_used, policy_json, created_at, updated_at)
       VALUES (?, ?, 'active', 1000000, 0, 0, 0, '{}', datetime('now'), datetime('now'))`,
      projectId,
      projectId
    );
  });
}

async function createTask(
  key: string,
  body: Record<string, unknown>
): Promise<{ task_id: string; context_hash: string; status: string }> {
  const res = await api("/v1/tasks", {
    method: "POST",
    key,
    body: { target_role: "research", objective: "Claim eligibility task", ...body },
  });
  expect(res.status).toBe(201);
  return j(res);
}

async function dryRun(
  e: SeededEnv,
  taskId?: string,
  key = e.researchKey
): Promise<Response> {
  const query = taskId ? `?task_id=${encodeURIComponent(taskId)}` : "";
  return api(`/v1/nodes/CTR-02/claim-eligibility${query}`, { key });
}

describe("Claim eligibility evaluation, reason headers, and dry-run endpoint", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("dry-run reports the four required reason codes without mutating DB state", async () => {
    const e = await seedMvp();
    await insertProject(PROJECT_B);

    const crossProject = await createTask(e.operatorKey, {
      project_id: PROJECT_B,
      objective: "Cross project task",
    });
    const wrongRole = await createTask(e.operatorKey, {
      project_id: e.projectId,
      target_role: "architecture",
      objective: "Architecture task",
    });
    const wrongSkill = await createTask(e.operatorKey, {
      project_id: e.projectId,
      required_skills: ["remotion", "ffmpeg"],
      objective: "Skill gated task",
    });
    const upstream = await createTask(e.operatorKey, {
      project_id: e.projectId,
      objective: "Upstream task",
    });
    const dependent = await createTask(e.operatorKey, {
      project_id: e.projectId,
      objective: "Dependent task",
      depends_on: [upstream.task_id],
    });
    expect(dependent.status).toBe("blocked");
    await withSql((sql) => {
      sql.exec(`UPDATE tasks SET status = 'queued' WHERE id = ?`, dependent.task_id);
    });

    const before = await withSql((sql) => ({
      node: sql
        .exec(`SELECT last_claim_at, scale_state, status FROM nodes WHERE id = 'CTR-02'`)
        .one(),
      tasks: sql
        .exec(
          `SELECT id, status, assigned_node_id, attempt_count, fencing_token, lease_token_hash
           FROM tasks ORDER BY id`
        )
        .toArray(),
    }));

    const cases: Array<[string, string, string]> = [
      [crossProject.task_id, "NODE_NOT_IN_PROJECT", e.operatorKey],
      [wrongRole.task_id, "ROLE_MISMATCH", e.researchKey],
      [wrongSkill.task_id, "SKILL_MISMATCH", e.researchKey],
      [dependent.task_id, "DEPENDENCY_UNSATISFIED", e.researchKey],
    ];
    for (const [taskId, reasonCode, key] of cases) {
      const res = await dryRun(e, taskId, key);
      expect(res.status).toBe(200);
      const body = await j(res);
      expect(body.eligible).toBe(false);
      expect(body.reason_code).toBe(reasonCode);
      expect(typeof body.detail).toBe("string");
      expect(body.queued_checked).toBe(1);
    }

    const after = await withSql((sql) => ({
      node: sql
        .exec(`SELECT last_claim_at, scale_state, status FROM nodes WHERE id = 'CTR-02'`)
        .one(),
      tasks: sql
        .exec(
          `SELECT id, status, assigned_node_id, attempt_count, fencing_token, lease_token_hash
           FROM tasks ORDER BY id`
        )
        .toArray(),
    }));
    expect(after).toEqual(before);
  });

  it("normal empty claim returns NO_QUEUED_TASKS / top reason headers and strict claim returns reason_code + detail", async () => {
    const e = await seedMvp();

    const emptyClaim = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {},
    });
    expect(emptyClaim.status).toBe(204);
    expect(emptyClaim.headers.get("X-MuseHub-Claim-Reason")).toBe("NO_QUEUED_TASKS");
    expect(emptyClaim.headers.get("X-MuseHub-Queued-Checked")).toBe("0");

    const emptyDry = await dryRun(e);
    expect(emptyDry.status).toBe(200);
    const emptyDryBody = await j(emptyDry);
    expect(emptyDryBody.eligible).toBe(false);
    expect(emptyDryBody.reason_code).toBe("NO_QUEUED_TASKS");
    expect(emptyDryBody.queued_checked).toBe(0);

    await insertProject(PROJECT_B);
    const crossProject = await createTask(e.operatorKey, {
      project_id: PROJECT_B,
      objective: "Cross project top queued task",
      priority: 90,
    });

    const headerClaim = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {},
    });
    expect(headerClaim.status).toBe(204);
    expect(headerClaim.headers.get("X-MuseHub-Claim-Reason")).toBe("NODE_NOT_IN_PROJECT");
    expect(headerClaim.headers.get("X-MuseHub-Queued-Checked")).toBe("1");

    const strict = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {
        task_id: crossProject.task_id,
        expected_context_hash: crossProject.context_hash,
      },
    });
    expect(strict.status).toBe(409);
    const strictBody = await j(strict);
    expect(strictBody.error).toBe("TASK_NOT_CLAIMABLE");
    expect(strictBody.reason_code).toBe("NODE_NOT_IN_PROJECT");
    expect(typeof strictBody.detail).toBe("string");
  });

  it("dry-run reports eligible task without mutating it, and claim still succeeds", async () => {
    const e = await seedMvp();
    const task = await createTask(e.operatorKey, {
      project_id: e.projectId,
      objective: "Claimable task",
    });

    const dryWithTask = await dryRun(e, task.task_id);
    expect(dryWithTask.status).toBe(200);
    const dryBody = await j(dryWithTask);
    expect(dryBody).toMatchObject({
      node_id: "CTR-02",
      task_id: task.task_id,
      eligible: true,
      reason_code: null,
      queued_checked: 1,
    });

    const dryScan = await dryRun(e);
    expect(dryScan.status).toBe(200);
    expect(await j(dryScan)).toMatchObject({
      eligible: true,
      task_id: task.task_id,
    });

    const unchanged = await withSql((sql) => ({
      node: sql.exec(`SELECT last_claim_at, status FROM nodes WHERE id = 'CTR-02'`).one(),
      task: sql
        .exec(
          `SELECT status, assigned_node_id, attempt_count, fencing_token, lease_token_hash
           FROM tasks WHERE id = ?`,
          task.task_id
        )
        .one(),
    }));
    expect(unchanged.node.last_claim_at).toBeNull();
    expect(unchanged.node.status).toBe("idle");
    expect(unchanged.task).toEqual({
      status: "queued",
      assigned_node_id: null,
      attempt_count: 0,
      fencing_token: 0,
      lease_token_hash: null,
    });

    const claim = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {},
    });
    expect(claim.status).toBe(200);
    expect((await j(claim)).task_id).toBe(task.task_id);
  });

  it("normal empty claim surfaces SKILL_MISMATCH for the top queued task", async () => {
    const e = await seedMvp();
    await createTask(e.operatorKey, {
      project_id: e.projectId,
      required_skills: ["remotion"],
      objective: "Unclaimable skill task",
    });

    const res = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {},
    });
    expect(res.status).toBe(204);
    expect(res.headers.get("X-MuseHub-Claim-Reason")).toBe("SKILL_MISMATCH");
    expect(res.headers.get("X-MuseHub-Queued-Checked")).toBe("1");
  });
});
