import { describe, it, expect, beforeEach } from "vitest";
import { env, runInDurableObject } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import { api, seedMvp } from "./helpers.js";

describe("05 - Dynamic Nodes, Flexible Roles, Migration & Disabled Guard", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Test 38: Operator can register custom role node (social_media), reject duplicate 409, and reject non-operator 403", async () => {
    const { operatorKey, researchKey, projectId } = await seedMvp();

    // Non-operator rejected with 403
    const nonOp = await api("/v1/admin/nodes", {
      method: "POST",
      key: researchKey,
      body: { node_id: "CTR-03", role: "social_media", label: "Social Media" },
    });
    expect(nonOp.status).toBe(403);
    expect(((await nonOp.json()) as any).error).toBe("OPERATOR_AUTH_REQUIRED");

    // Operator creates CTR-03
    const cr = await api("/v1/admin/nodes", {
      method: "POST",
      key: operatorKey,
      body: {
        node_id: "CTR-03",
        role: "social_media",
        label: "Social Media",
        project_ids: [projectId],
      },
    });
    expect(cr.status).toBe(201);
    const node = (await cr.json()) as any;
    expect(node.node_id).toBe("CTR-03");
    expect(node.role).toBe("social_media");
    expect(node.label).toBe("Social Media");
    expect(node.api_key.startsWith("mh_n_")).toBe(true);

    // Duplicate returns 409
    const dup = await api("/v1/admin/nodes", {
      method: "POST",
      key: operatorKey,
      body: { node_id: "CTR-03", role: "social_media" },
    });
    expect(dup.status).toBe(409);

    // Dashboard summary includes label
    const sum = await (await api("/v1/dashboard/summary", { key: operatorKey })).json() as any;
    const ctr03 = sum.nodes.find((n: any) => n.id === "CTR-03");
    expect(ctr03).toBeTruthy();
    expect(ctr03.label).toBe("Social Media");
  });

  it("Test 39: Custom role node claims matching target_role task and blocks disabled node on claim & heartbeat", async () => {
    const { operatorKey, projectId } = await seedMvp();
    const crNode = await api("/v1/admin/nodes", {
      method: "POST",
      key: operatorKey,
      body: { node_id: "CTR-03", role: "social_media", label: "Social Media" },
    });
    const { api_key: ctr03Key } = (await crNode.json()) as any;

    const crTask = await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        target_role: "social_media",
        objective: "Draft Instagram carousel",
      },
    });
    expect(crTask.status).toBe(201);
    const { task_id } = (await crTask.json()) as any;

    const claim = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: ctr03Key });
    expect(claim.status).toBe(200);
    const claimData = (await claim.json()) as any;
    expect(claimData.task_id).toBe(task_id);

    // Non-operator cannot PATCH node
    const patchNonOp = await api("/v1/admin/nodes/CTR-03", {
      method: "PATCH",
      key: ctr03Key,
      body: { status: "disabled" },
    });
    expect(patchNonOp.status).toBe(403);

    // Operator disables CTR-03
    const patch = await api("/v1/admin/nodes/CTR-03", {
      method: "PATCH",
      key: operatorKey,
      body: { role: "copywriting", label: "Copywriter", status: "disabled" },
    });
    expect(patch.status).toBe(200);
    const patchJson = (await patch.json()) as any;
    expect(patchJson.role).toBe("copywriting");
    expect(patchJson.label).toBe("Copywriter");
    expect(patchJson.status).toBe("disabled");

    // Disabled node rejected on claim & heartbeat with 403
    const claimDis = await api("/v1/nodes/CTR-03/claim", { method: "POST", key: ctr03Key });
    expect(claimDis.status).toBe(403);
    expect(((await claimDis.json()) as any).error).toBe("NODE_DISABLED");

    const hbDis = await api(`/v1/tasks/${task_id}/heartbeat`, {
      method: "POST",
      key: ctr03Key,
      headers: { "X-Lease-Token": claimData.lease_token },
      body: { fencing_token: claimData.fencing_token, extend_secs: 600 },
    });
    expect(hbDis.status).toBe(403);
    expect(((await hbDis.json()) as any).error).toBe("NODE_DISABLED");
  });

  it("Test 40: shared_skill sanitization blocks dynamic custom node IDs registered in DB", async () => {
    const { operatorKey, plannerKey, projectId } = await seedMvp();
    await api("/v1/admin/nodes", {
      method: "POST",
      key: operatorKey,
      body: { node_id: "worker-social-99", role: "social_media" },
    });

    const p = await api("/v1/memory/propose", {
      method: "POST",
      key: operatorKey,
      body: {
        project_id: projectId,
        workstream: "ops",
        scope: "shared_skill",
        memory_type: "skill",
        title: "Mentions custom node",
        summary_compact: "Should fail",
        content: "Route social posts through worker-social-99 always.",
        confidence: 0.9,
      },
    });
    const mem = (await p.json()) as any;
    const prom = await api(`/v1/memory/${mem.memory_id}/promote`, {
      method: "POST",
      key: operatorKey,
      body: {},
    });
    expect(prom.status).toBe(422);
  });

  it("Test 41: Legacy SQLite schema with CHECK(role IN ...) migrates safely without losing data", async () => {
    const { operatorKey, projectId } = await seedMvp();
    await api("/v1/tasks", {
      method: "POST",
      key: operatorKey,
      body: { project_id: projectId, target_role: "research", objective: "Pre-migration task" },
    });
    const id = env.CONTROL_PLANE.idFromName("global-control-plane-v1");
    const stub = env.CONTROL_PLANE.get(id);
    await (runInDurableObject as any)(stub, async (instance: any, state: any) => {
      // Simulate legacy nodes and tasks tables with CHECK constraints and no label column
      state.storage.sql.exec(`PRAGMA foreign_keys = OFF`);
      state.storage.sql.exec(`
        CREATE TABLE nodes_legacy (
          id TEXT PRIMARY KEY,
          role TEXT NOT NULL CHECK (role IN ('planner', 'research', 'architecture', 'qa', 'failover')),
          status TEXT NOT NULL CHECK (status IN ('online', 'idle', 'busy', 'cooldown', 'offline', 'disabled')),
          protocol_version INTEGER NOT NULL DEFAULT 1,
          skill_version TEXT NOT NULL DEFAULT 'v1',
          quota_state TEXT NOT NULL DEFAULT 'ok',
          api_key_hash TEXT NOT NULL,
          api_key_prefix TEXT NOT NULL,
          key_rotated_at TEXT,
          last_seen_at TEXT,
          cooldown_until TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
      `);
      state.storage.sql.exec(`
        INSERT INTO nodes_legacy SELECT id, role, status, protocol_version, skill_version, quota_state, api_key_hash, api_key_prefix, key_rotated_at, last_seen_at, cooldown_until, created_at, updated_at FROM nodes;
      `);
      state.storage.sql.exec(`DROP TABLE nodes;`);
      state.storage.sql.exec(`ALTER TABLE nodes_legacy RENAME TO nodes;`);
      state.storage.sql.exec(`
        CREATE TABLE tasks_legacy (
          id TEXT PRIMARY KEY,
          project_id TEXT NOT NULL,
          parent_task_id TEXT,
          idempotency_key TEXT UNIQUE,
          protocol_version INTEGER NOT NULL DEFAULT 1,
          context_hash TEXT NOT NULL,
          allow_cache INTEGER NOT NULL DEFAULT 0,
          cache_expires_at TEXT,
          target_role TEXT NOT NULL CHECK (target_role IN ('planner', 'research', 'architecture', 'qa', 'failover')),
          failover_eligible INTEGER NOT NULL DEFAULT 0,
          assigned_node_id TEXT,
          status TEXT NOT NULL,
          side_effect_risk TEXT NOT NULL,
          priority INTEGER NOT NULL DEFAULT 50,
          objective TEXT NOT NULL,
          context_json TEXT NOT NULL DEFAULT '{}',
          acceptance_json TEXT NOT NULL DEFAULT '[]',
          constraints_json TEXT NOT NULL DEFAULT '[]',
          output_limit_words INTEGER NOT NULL DEFAULT 800,
          token_budget INTEGER NOT NULL DEFAULT 0,
          reserved_tokens INTEGER NOT NULL DEFAULT 0,
          token_used INTEGER NOT NULL DEFAULT 0,
          lease_duration_secs INTEGER NOT NULL DEFAULT 900,
          max_runtime_secs INTEGER NOT NULL DEFAULT 3600,
          started_at TEXT,
          attempt_count INTEGER NOT NULL DEFAULT 0,
          max_attempts INTEGER NOT NULL DEFAULT 3,
          fencing_token INTEGER NOT NULL DEFAULT 0,
          lease_token_hash TEXT,
          lease_expires_at TEXT,
          result_hash TEXT,
          result_json TEXT,
          available_at TEXT NOT NULL,
          deadline_at TEXT,
          created_at TEXT NOT NULL,
          updated_at TEXT NOT NULL
        );
      `);
      state.storage.sql.exec(`INSERT INTO tasks_legacy SELECT id, project_id, parent_task_id, idempotency_key, protocol_version, context_hash, allow_cache, cache_expires_at, target_role, failover_eligible, assigned_node_id, status, side_effect_risk, priority, objective, context_json, acceptance_json, constraints_json, output_limit_words, token_budget, reserved_tokens, token_used, lease_duration_secs, max_runtime_secs, started_at, attempt_count, max_attempts, fencing_token, lease_token_hash, lease_expires_at, result_hash, result_json, available_at, deadline_at, created_at, updated_at FROM tasks;`);
      state.storage.sql.exec(`DROP TABLE tasks;`);
      state.storage.sql.exec(`ALTER TABLE tasks_legacy RENAME TO tasks;`);
      state.storage.sql.exec(`PRAGMA foreign_keys = ON`);

      // Run migration twice to verify idempotency
      instance.migrateSchemaSync();
      instance.migrateSchemaSync();

      const rows = state.storage.sql.exec(`SELECT id, label FROM nodes`).toArray();
      expect(rows.length).toBeGreaterThanOrEqual(3);
      expect(rows.some((r: any) => r.id === "CTR-01" && r.label === "Planner")).toBe(true);
    });
  });

  it("Test 42: Node heartbeat updates last_heartbeat_at and separates admin status from liveness", async () => {
    const { operatorKey, researchKey, plannerKey } = await seedMvp();

    // Before heartbeat, nodes have admin status 'active' and liveness 'offline'
    const sumBefore = (await (await api("/v1/dashboard/summary", { key: operatorKey })).json()) as any;
    const ctr02Before = sumBefore.nodes.find((n: any) => n.id === "CTR-02");
    expect(ctr02Before.status).toBe("active");
    expect(ctr02Before.liveness).toBe("offline");

    // Identity mismatch rejected with 403
    const mismatch = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: plannerKey,
      body: {},
    });
    expect(mismatch.status).toBe(403);

    // Valid node heartbeat updates last_heartbeat_at and sets liveness 'online'
    const hb = await api("/v1/nodes/CTR-02/heartbeat", {
      method: "POST",
      key: researchKey,
      body: { quota_state: "ok" },
    });
    expect(hb.status).toBe(200);
    const hbJson = (await hb.json()) as any;
    expect(hbJson.status).toBe("active");
    expect(hbJson.liveness).toBe("online");
    expect(typeof hbJson.last_heartbeat_at).toBe("string");

    const sumAfter = (await (await api("/v1/dashboard/summary", { key: operatorKey })).json()) as any;
    const ctr02After = sumAfter.nodes.find((n: any) => n.id === "CTR-02");
    expect(ctr02After.status).toBe("active");
    expect(ctr02After.liveness).toBe("online");
    expect(ctr02After.last_heartbeat_at).toBe(hbJson.last_heartbeat_at);
  });
});
