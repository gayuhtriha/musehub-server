import { beforeEach, describe, expect, it } from "vitest";
import { env, runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { clearRateLimitBucketsForTest } from "../src/worker.js";
import {
  containsSecretStrict,
  guardSecretFields,
} from "../packages/protocol/src/index.js";
import { api, seedMvp, type SeededEnv } from "./helpers.js";

const j = async (r: Response) => (await r.json()) as any;
const PROJECT_B = "project_t02_b";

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

async function createNode(
  operatorKey: string,
  nodeId: string,
  role: string,
  projectIds: string[]
): Promise<string> {
  const res = await api("/v1/admin/nodes", {
    method: "POST",
    key: operatorKey,
    body: { node_id: nodeId, role, label: nodeId, project_ids: projectIds },
  });
  expect(res.status).toBe(201);
  return (await j(res)).api_key as string;
}

async function createHighRiskTask(
  key: string,
  projectId: string,
  objective = "Deploy external change"
): Promise<{ task_id: string; approval_id: string; status: string }> {
  const res = await api("/v1/tasks", {
    method: "POST",
    key,
    body: {
      project_id: projectId,
      target_role: "research",
      objective,
      side_effect_risk: "external_write",
    },
  });
  expect(res.status).toBe(201);
  return j(res);
}

async function sendMessage(
  key: string,
  projectId: string,
  body: Record<string, unknown>
): Promise<Response> {
  return api("/v1/node-messages", {
    method: "POST",
    key,
    body: {
      project_id: projectId,
      to_node: "CTR-01",
      kind: "PROGRESS",
      idempotency_key: `idem-${Math.random().toString(36).slice(2)}`,
      summary: "progress update",
      payload: {},
      ...body,
    },
  });
}

async function getWakeEpoch(
  key: string,
  id: string,
  query = ""
): Promise<{ status: number; body: any; etag: string | null; headers: Headers }> {
  const res = await api(`/v1/wake/${encodeURIComponent(id)}${query}`, { key });
  const text = await res.text();
  let body: any = null;
  try {
    body = text ? JSON.parse(text) : null;
  } catch {
    body = text;
  }
  return { status: res.status, body, etag: res.headers.get("etag"), headers: res.headers };
}

async function delay(ms: number): Promise<void> {
  await new Promise((resolve) => setTimeout(resolve, ms));
}

describe("Tiket #2 Phase 3: node_messages, selective wake, secret guard, strict claim, approval single source", () => {
  beforeEach(() => {
    clearRateLimitBucketsForTest();
  });

  it("Mailbox happy path, idempotency replay/conflict, inbox pagination, ack & revoke states", async () => {
    const e: SeededEnv = await seedMvp();

    const first = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "mail-1",
      summary: "First progress",
      payload: { step: 1 },
    });
    expect(first.status).toBe(201);
    const firstBody = await j(first);
    expect(firstBody.message.state).toBe("pending");
    expect(firstBody.message.kind).toBe("PROGRESS");
    expect(firstBody.wake.bumped).toBe(false);

    // Replay with same payload but WITHOUT thread_id -> idempotent 200, no wake bump metadata.
    const replay = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "mail-1",
      summary: "First progress",
      payload: { step: 1 },
    });
    expect(replay.status).toBe(200);
    const replayBody = await j(replay);
    expect(replayBody.idempotent_replay).toBe(true);
    expect(replayBody.message.id).toBe(firstBody.message.id);
    expect(replayBody.wake).toBeUndefined();

    // Same key different content -> conflict.
    const conflict = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "mail-1",
      summary: "Changed progress",
      payload: { step: 2 },
    });
    expect(conflict.status).toBe(409);
    expect((await j(conflict)).error).toBe("IDEMPOTENCY_CONFLICT");

    // Additional messages for pagination.
    for (let i = 2; i <= 4; i++) {
      const r = await sendMessage(e.researchKey, e.projectId, {
        idempotency_key: `mail-${i}`,
        summary: `Progress ${i}`,
        payload: { step: i },
      });
      expect(r.status).toBe(201);
    }

    const page1Res = await api("/v1/node-messages/inbox?limit=2", {
      key: e.plannerKey,
    });
    expect(page1Res.status).toBe(200);
    const page1 = await j(page1Res);
    expect(page1.items.length).toBe(2);
    expect(typeof page1.next_cursor).toBe("string");

    const page2 = await j(
      await api(
        `/v1/node-messages/inbox?limit=2&cursor=${encodeURIComponent(page1.next_cursor)}`,
        { key: e.plannerKey }
      )
    );
    expect(page2.items.length).toBe(2);
    const seen = [...page1.items, ...page2.items].map((m: any) => m.id);
    expect(new Set(seen).size).toBe(4);

    // Ack by recipient -> 200; second ack -> already_acked true.
    const ack1 = await api(`/v1/node-messages/${firstBody.message.id}/ack`, {
      method: "POST",
      key: e.plannerKey,
    });
    expect(ack1.status).toBe(200);
    const ack1Body = await j(ack1);
    expect(ack1Body.message.state).toBe("acked");
    const ackAgain = await api(`/v1/node-messages/${firstBody.message.id}/ack`, {
      method: "POST",
      key: e.plannerKey,
    });
    expect(ackAgain.status).toBe(200);
    expect((await j(ackAgain)).already_acked).toBe(true);

    // Revoke a pending message by sender; second revoke -> already_revoked.
    const targetId = page1.items.find((m: any) => m.id !== firstBody.message.id)?.id
      ?? page2.items[0].id;
    const revoke = await api(`/v1/node-messages/${targetId}/revoke`, {
      method: "POST",
      key: e.researchKey,
      body: { reason: "no longer needed" },
    });
    expect(revoke.status).toBe(200);
    expect((await j(revoke)).message.state).toBe("revoked");
    const revokeAgain = await api(`/v1/node-messages/${targetId}/revoke`, {
      method: "POST",
      key: e.researchKey,
      body: { reason: "again" },
    });
    expect(revokeAgain.status).toBe(200);
    expect((await j(revokeAgain)).already_revoked).toBe(true);

    // Revoke acked -> 409 MESSAGE_ALREADY_ACKED.
    const revokeAcked = await api(`/v1/node-messages/${firstBody.message.id}/revoke`, {
      method: "POST",
      key: e.researchKey,
      body: { reason: "too late" },
    });
    expect(revokeAcked.status).toBe(409);
    expect((await j(revokeAcked)).error).toBe("MESSAGE_ALREADY_ACKED");

    // Ack revoked -> 409 MESSAGE_REVOKED.
    const ackRevoked = await api(`/v1/node-messages/${targetId}/ack`, {
      method: "POST",
      key: e.plannerKey,
    });
    expect(ackRevoked.status).toBe(409);
    expect((await j(ackRevoked)).error).toBe("MESSAGE_REVOKED");
  });

  it("Selective wake epochs, ETag/304, operator mailbox, role compatibility, metadata & wake_attempts", async () => {
    const e = await seedMvp();

    // Node cannot poll another node's wake endpoint.
    const mismatch = await getWakeEpoch(e.researchKey, "CTR-01");
    expect(mismatch.status).toBe(403);
    expect(mismatch.body.error).toBe("NODE_ID_MISMATCH");

    // Operator mailbox is operator-only.
    const opNode = await getWakeEpoch(e.researchKey, "@operator");
    expect(opNode.status).toBe(403);
    expect(opNode.body.error).toBe("OPERATOR_AUTH_REQUIRED");

    const opWake = await getWakeEpoch(e.operatorKey, "@operator");
    expect(opWake.status).toBe(200);
    expect(opWake.body.node_id).toBe("@operator");

    // Legacy role mode remains compatible.
    const roleWake = await getWakeEpoch(e.researchKey, "research", "?scope=role");
    expect(roleWake.status).toBe(200);
    expect(roleWake.body.role).toBe("research");

    // Wake metadata + wake_attempts behavior.
    const wakeHook = await getWakeEpoch(
      e.plannerKey,
      "CTR-01",
      "?wake_mode=hook&origin_surface=cli"
    );
    expect(wakeHook.status).toBe(200);
    expect(wakeHook.etag).toBeTruthy();
    const meta = await withSql((sql) => ({
      node: sql
        .exec(
          `SELECT wake_mode, wake_origin_surface, last_wake_attempt_at FROM nodes WHERE id = 'CTR-01'`
        )
        .toArray()[0],
      attempts: sql.exec(`SELECT COUNT(*) AS cnt FROM wake_attempts`).one().cnt,
    }));
    expect(meta.node.wake_mode).toBe("hook");
    expect(meta.node.wake_origin_surface).toBe("cli");
    expect(meta.node.last_wake_attempt_at).toBeTruthy();
    expect(meta.attempts).toBe(1);

    // Repeating a 304 poll with the same mode does not add wake_attempts rows.
    const etag = wakeHook.etag!;
    for (let i = 0; i < 2; i++) {
      const res = await api("/v1/wake/CTR-01?wake_mode=hook&origin_surface=cli", {
        key: e.plannerKey,
        headers: { "If-None-Match": etag },
      });
      expect(res.status).toBe(304);
      expect(res.headers.get("etag")).toBe(etag);
    }
    const attemptsAfter304 = await withSql(
      (sql) => sql.exec(`SELECT COUNT(*) AS cnt FROM wake_attempts`).one().cnt
    );
    expect(attemptsAfter304).toBe(1);

    // Inbox poll records last_inbox_poll_at.
    const inboxRes = await api("/v1/node-messages/inbox", { key: e.plannerKey });
    expect(inboxRes.status).toBe(200);
    const lastPoll = await withSql(
      (sql) =>
        sql
          .exec(`SELECT last_inbox_poll_at FROM nodes WHERE id = 'CTR-01'`)
          .toArray()[0].last_inbox_poll_at
    );
    expect(lastPoll).toBeTruthy();

    // PROGRESS = 0 bump and ETag stays valid for 304.
    const epochBeforeProgress = (await getWakeEpoch(e.operatorKey, "CTR-01")).body.epoch;
    const progress = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "wake-progress",
      summary: "no wake please",
    });
    expect(progress.status).toBe(201);
    expect((await j(progress)).wake.bumped).toBe(false);
    const wakeAfterProgress = await getWakeEpoch(e.operatorKey, "CTR-01");
    expect(wakeAfterProgress.body.epoch).toBe(epochBeforeProgress);
    expect(wakeAfterProgress.etag).toBe(wakeHook.etag);

    // Six wake-generating kinds bump only the target to_node.
    const epochs = async () => ({
      planner: (await getWakeEpoch(e.operatorKey, "CTR-01")).body.epoch as number,
      research: (await getWakeEpoch(e.operatorKey, "CTR-02")).body.epoch as number,
      operator: (await getWakeEpoch(e.operatorKey, "@operator")).body.epoch as number,
    });

    // 1) ASSIGN (planner -> research)
    let before = await epochs();
    const assign = await sendMessage(e.plannerKey, e.projectId, {
      to_node: "CTR-02",
      kind: "ASSIGN",
      idempotency_key: "wake-assign",
      summary: "assigned work",
      payload: { task: "x" },
    });
    expect(assign.status).toBe(201);
    expect((await j(assign)).wake.bumped).toBe(true);
    let after = await epochs();
    expect(after.research).toBe(before.research + 1);
    expect(after.planner).toBe(before.planner);
    expect(after.operator).toBe(before.operator);

    // 2) APPROVAL_REQ (research -> @operator, manual without approval_id)
    before = await epochs();
    const appReq = await sendMessage(e.researchKey, e.projectId, {
      to_node: "@operator",
      kind: "APPROVAL_REQ",
      idempotency_key: "wake-approval-req",
      summary: "need approval",
    });
    expect(appReq.status).toBe(201);
    expect((await j(appReq)).wake.bumped).toBe(true);
    after = await epochs();
    expect(after.operator).toBe(before.operator + 1);
    expect(after.planner).toBe(before.planner);
    expect(after.research).toBe(before.research);

    // 3) QUESTION (research -> planner)
    before = await epochs();
    const question = await sendMessage(e.researchKey, e.projectId, {
      kind: "QUESTION",
      idempotency_key: "wake-question",
      summary: "any issue?",
    });
    expect(question.status).toBe(201);
    const qBody = await j(question);
    after = await epochs();
    expect(after.planner).toBe(before.planner + 1);
    expect(after.research).toBe(before.research);
    expect(after.operator).toBe(before.operator);

    // 4) DECISION (operator replies to QUESTION -> research)
    before = await epochs();
    const decision = await sendMessage(e.operatorKey, e.projectId, {
      to_node: "CTR-02",
      kind: "DECISION",
      reply_to_id: qBody.message.id,
      idempotency_key: "wake-decision",
      summary: "answer",
      payload: { decision: "answer", note: "proceed" },
    });
    expect(decision.status).toBe(201);
    expect((await j(decision)).wake.bumped).toBe(true);
    after = await epochs();
    expect(after.research).toBe(before.research + 1);
    expect(after.planner).toBe(before.planner);
    expect(after.operator).toBe(before.operator);

    // 5) HANDOFF_DONE (research -> planner)
    before = await epochs();
    const handoff = await sendMessage(e.researchKey, e.projectId, {
      kind: "HANDOFF_DONE",
      idempotency_key: "wake-handoff",
      summary: "handoff",
    });
    expect(handoff.status).toBe(201);
    after = await epochs();
    expect(after.planner).toBe(before.planner + 1);
    expect(after.research).toBe(before.research);
    expect(after.operator).toBe(before.operator);

    // 6) FAILED (research -> planner)
    before = await epochs();
    const failed = await sendMessage(e.researchKey, e.projectId, {
      kind: "FAILED",
      idempotency_key: "wake-failed",
      summary: "failed run",
    });
    expect(failed.status).toBe(201);
    after = await epochs();
    expect(after.planner).toBe(before.planner + 1);
    expect(after.research).toBe(before.research);
    expect(after.operator).toBe(before.operator);

    // ack/revoke = 0 bump.
    const toAck = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "wake-ack-msg",
      summary: "will ack",
    });
    const toAckBody = await j(toAck);
    before = await epochs();
    expect(
      (await api(`/v1/node-messages/${toAckBody.message.id}/ack`, {
        method: "POST",
        key: e.plannerKey,
      })).status
    ).toBe(200);
    after = await epochs();
    expect(after).toEqual(before);

    const toRevoke = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "wake-revoke-msg",
      summary: "will revoke",
    });
    const toRevokeBody = await j(toRevoke);
    expect(
      (await api(`/v1/node-messages/${toRevokeBody.message.id}/revoke`, {
        method: "POST",
        key: e.researchKey,
        body: { reason: "cancel" },
      })).status
    ).toBe(200);
    const afterRevoke = await epochs();
    expect(afterRevoke).toEqual(before);
  });

  it("Cross-project/node isolation, AuthZ matrix, and anti-loop reset by operator", async () => {
    const e = await seedMvp();
    await insertProject(PROJECT_B);
    const researchBKey = await createNode(
      e.operatorKey,
      "CTR-RB2",
      "research",
      [PROJECT_B]
    );

    // Cross-project sender -> 403 PROJECT_ACCESS_DENIED.
    const cross = await sendMessage(researchBKey, e.projectId, {
      idempotency_key: "iso-cross",
      summary: "cross project",
    });
    expect(cross.status).toBe(403);
    expect((await j(cross)).error).toBe("PROJECT_ACCESS_DENIED");

    // Node inbox cannot request another node_id -> 403 NODE_ID_MISMATCH.
    const mismatch = await api("/v1/node-messages/inbox?node_id=CTR-01", {
      key: e.researchKey,
    });
    expect(mismatch.status).toBe(403);
    expect((await j(mismatch)).error).toBe("NODE_ID_MISMATCH");

    // Non-planner cannot send ASSIGN -> 403 KIND_NOT_ALLOWED_FOR_SENDER.
    const assign = await sendMessage(e.researchKey, e.projectId, {
      kind: "ASSIGN",
      idempotency_key: "iso-assign",
      summary: "not allowed",
    });
    expect(assign.status).toBe(403);
    expect((await j(assign)).error).toBe("KIND_NOT_ALLOWED_FOR_SENDER");

    // Recipient cannot revoke sender's message -> 403 NOT_SENDER.
    const sent = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "iso-revoke",
      summary: "sender owns revoke",
    });
    const sentBody = await j(sent);
    const notSender = await api(`/v1/node-messages/${sentBody.message.id}/revoke`, {
      method: "POST",
      key: e.plannerKey,
      body: { reason: "recipient attempt" },
    });
    expect(notSender.status).toBe(403);
    expect((await j(notSender)).error).toBe("NOT_SENDER");

    // Operator acking a node-addressed message -> 403 NOT_RECIPIENT.
    const notRecipient = await api(`/v1/node-messages/${sentBody.message.id}/ack`, {
      method: "POST",
      key: e.operatorKey,
    });
    expect(notRecipient.status).toBe(403);
    expect((await j(notRecipient)).error).toBe("NOT_RECIPIENT");

    // Anti-loop: 4th unanswered QUESTION in thread -> 409 MAX_AUTO_TURNS_EXCEEDED.
    const q1 = await sendMessage(e.researchKey, e.projectId, {
      kind: "QUESTION",
      idempotency_key: "loop-q1",
      summary: "question 1",
    });
    expect(q1.status).toBe(201);
    const q1Body = await j(q1);
    const threadId = q1Body.thread_id as string;

    for (let i = 2; i <= 3; i++) {
      const q = await sendMessage(e.researchKey, e.projectId, {
        kind: "QUESTION",
        thread_id: threadId,
        idempotency_key: `loop-q${i}`,
        summary: `question ${i}`,
      });
      expect(q.status).toBe(201);
    }
    const q4 = await sendMessage(e.researchKey, e.projectId, {
      kind: "QUESTION",
      thread_id: threadId,
      idempotency_key: "loop-q4",
      summary: "question 4",
    });
    expect(q4.status).toBe(409);
    const q4Body = await j(q4);
    expect(q4Body.error).toBe("MAX_AUTO_TURNS_EXCEEDED");
    expect(q4Body.max_auto_turns).toBe(3);
    expect(q4Body.escalate_to).toBe("GAYUH");

    // Operator reply resets the counter.
    const opReply = await sendMessage(e.operatorKey, e.projectId, {
      to_node: "CTR-02",
      kind: "DECISION",
      reply_to_id: q1Body.message.id,
      idempotency_key: "loop-op-reset",
      summary: "operator answered",
      payload: { decision: "answer" },
    });
    expect(opReply.status).toBe(201);
    const q5 = await sendMessage(e.researchKey, e.projectId, {
      kind: "QUESTION",
      thread_id: threadId,
      idempotency_key: "loop-q5",
      summary: "question after reset",
    });
    expect(q5.status).toBe(201);
  });

  it("Secret guard unit vectors (block + no false positives) and endpoint enforcement with no persistence", async () => {
    // Unit vectors.
    const blocked = [
      "sk-proj-abcdefghijklmnopqrstuvwx123456",
      "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.sig",
      "-----BEGIN PRIVATE KEY-----\nMIIEvQIBADANBgkqhkiG9w0BAQEFAASC\n-----END PRIVATE KEY-----",
      "postgres://user:pass@host.example/db",
      "ya29." + "A".repeat(24),
      "rk_live_" + "A".repeat(20),
      "api_key=abcd1234",
    ];
    for (const s of blocked) {
      expect(containsSecretStrict(s), s).toBe(true);
    }
    const objHit = guardSecretFields({ nested: { password: "hunter2" } });
    expect(objHit.ok).toBe(false);
    if (!objHit.ok) {
      expect(objHit.code).toBe("SECRET_DETECTED");
      expect(objHit.field).toContain("password");
    }

    const allowed = [
      "task-implementation-done",
      "TASK-02",
      "ask-for-approval",
      "a".repeat(64),
    ];
    for (const s of allowed) {
      expect(containsSecretStrict(s), s).toBe(false);
      expect(guardSecretFields({ s }).ok).toBe(true);
    }

    const e = await seedMvp();

    // Node message summary secret -> 422 and no persisted data.
    const badSummary = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "secret-summary",
      summary: "leak sk-proj-abcdefghijklmnopqrstuvwx123456",
    });
    expect(badSummary.status).toBe(422);
    const badSummaryBody = await j(badSummary);
    expect(badSummaryBody.error).toBe("SECRET_DETECTED");
    expect(badSummaryBody.field).toBe("summary");

    // Node message payload object secret -> 422.
    const badPayload = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "secret-payload",
      summary: "payload secret",
      payload: { nested: { api_key: "abcd1234" } },
    });
    expect(badPayload.status).toBe(422);
    expect((await j(badPayload)).field).toContain("payload");

    const countAfterMessages = await withSql(
      (sql) => sql.exec(`SELECT COUNT(*) AS cnt FROM node_messages`).one().cnt
    );
    expect(countAfterMessages).toBe(0);

    // Revoke reason secret -> 422 and state remains pending.
    const okMsg = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "secret-revoke-msg",
      summary: "normal message",
    });
    const okMsgBody = await j(okMsg);
    const badRevoke = await api(
      `/v1/node-messages/${okMsgBody.message.id}/revoke`,
      {
        method: "POST",
        key: e.researchKey,
        body: { reason: "postgres://user:pass@host.example/db" },
      }
    );
    expect(badRevoke.status).toBe(422);
    expect((await j(badRevoke)).error).toBe("SECRET_DETECTED");
    const stateAfter = await withSql(
      (sql) =>
        sql
          .exec(`SELECT state FROM node_messages WHERE id = ?`, okMsgBody.message.id)
          .one().state
    );
    expect(stateAfter).toBe("pending");

    // Memory propose secret (workstream field newly guarded) -> 422, nothing saved.
    const badPropose = await api("/v1/memory/propose", {
      method: "POST",
      key: e.researchKey,
      body: {
        project_id: e.projectId,
        workstream: "api_key=abcd1234",
        scope: "project",
        memory_type: "fact",
        title: "Normal title",
        summary_compact: "Normal summary",
        content: "Normal content",
        source_task_id: "tsk_x",
      },
    });
    expect(badPropose.status).toBe(422);
    const badProposeBody = await j(badPropose);
    expect(badProposeBody.error).toBe("SECRET_DETECTED");
    expect(badProposeBody.field).toBe("workstream");

    // Memory supersede secret reason -> 422.
    const badSupersede = await api("/v1/memory/mem_a/supersede", {
      method: "POST",
      key: e.researchKey,
      body: {
        new_memory_id: "mem_b",
        reason: "sk-proj-abcdefghijklmnopqrstuvwx123456",
      },
    });
    expect(badSupersede.status).toBe(422);
    expect((await j(badSupersede)).field).toBe("reason");

    // Memory feedback secret note -> 422.
    const badFeedback = await api("/v1/memory/mem_a/feedback", {
      method: "POST",
      key: e.researchKey,
      body: {
        task_id: "tsk_x",
        outcome: "helped_task",
        note: "Bearer eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.payload.sig",
      },
    });
    expect(badFeedback.status).toBe(422);
    expect((await j(badFeedback)).field).toBe("note");

    const memoryCount = await withSql(
      (sql) => sql.exec(`SELECT COUNT(*) AS cnt FROM memory_entries`).one().cnt
    );
    expect(memoryCount).toBe(0);

    // Approvals decide note secret -> 422, approval remains pending.
    const high = await createHighRiskTask(e.plannerKey, e.projectId);
    const badDecide = await api(`/v1/approvals/${high.approval_id}/decide`, {
      method: "POST",
      key: e.operatorKey,
      body: { decision: "approve", note: "sk-proj-abcdefghijklmnopqrstuvwx123456" },
    });
    expect(badDecide.status).toBe(422);
    const badDecideBody = await j(badDecide);
    expect(badDecideBody.error).toBe("SECRET_DETECTED");
    expect(badDecideBody.field).toBe("note");
    const approvalStatus = await withSql(
      (sql) =>
        sql
          .exec(
            `SELECT status FROM approvals WHERE id = ?`,
            high.approval_id
          )
          .one().status
    );
    expect(approvalStatus).toBe("pending");

    // UTF-8 multi-byte payload > 4096 bytes -> 413 PAYLOAD_TOO_LARGE.
    const tooLarge = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "too-large",
      summary: "big payload",
      payload: { text: "é".repeat(2100) },
    });
    expect(tooLarge.status).toBe(413);
    expect((await j(tooLarge)).error).toBe("PAYLOAD_TOO_LARGE");
  });

  it("Retention: pending & revoked are never deleted; acked >14d and old wake_attempts are cleaned", async () => {
    const e = await seedMvp();
    const now = Date.now();
    const iso = (msAgo: number) => new Date(now - msAgo).toISOString();
    const min = 60_000;
    const hour = 3_600_000;
    const day = 86_400_000;

    const rows = [
      { id: "nm_pending_31m", state: "pending", created: iso(31 * min), acked: null, revoked: null },
      { id: "nm_pending_25h", state: "pending", created: iso(25 * hour), acked: null, revoked: null },
      { id: "nm_revoked_old", state: "revoked", created: iso(20 * day), acked: null, revoked: iso(15 * day) },
      { id: "nm_acked_old", state: "acked", created: iso(20 * day), acked: iso(15 * day), revoked: null },
      { id: "nm_acked_fresh", state: "acked", created: iso(2 * day), acked: iso(2 * day), revoked: null },
    ];

    await withSql((sql) => {
      let seq = 1;
      for (const r of rows) {
        sql.exec(
          `INSERT INTO node_messages (
             id, thread_id, seq, project_id, workstream_id, from_node, from_role, to_node,
             kind, idempotency_key, summary, payload_json, artifact_refs_json, sha256,
             state, created_at, acked_at, acked_by, revoked_at, revoked_by, revoke_reason
           ) VALUES (?, ?, ?, ?, ?, 'CTR-02', 'research', 'CTR-01', 'PROGRESS', ?, 'retention', '{}', '[]', ?, ?, ?, ?, ?, ?, ?, ?)`,
          r.id,
          `thr_ret_${seq}`,
          seq,
          e.projectId,
          e.projectId,
          `ret-${seq}`,
          "0".repeat(64),
          r.state,
          r.created,
          r.acked,
          r.acked ? "CTR-01" : null,
          r.revoked,
          r.revoked ? "CTR-02" : null,
          r.revoked ? "cancel" : null
        );
        seq++;
      }
      sql.exec(
        `INSERT INTO wake_attempts (id, node_id, wake_mode, origin_surface, outcome, epoch, created_at)
         VALUES ('wka_old', 'CTR-01', 'cron', 'test', 'changed', 1, ?),
                ('wka_new', 'CTR-01', 'cron', 'test', 'changed', 1, ?)`,
        iso(15 * day),
        iso(1 * day)
      );
    });

    // Ensure the alarm fires in the test runtime.
    await (runInDurableObject as any)(stub(), async (_i: any, state: any) => {
      await state.storage.setAlarm(Date.now() + 1);
    });
    await runDurableObjectAlarm(stub());
    await delay(20);

    const ids = await withSql((sql) =>
      sql
        .exec(`SELECT id FROM node_messages ORDER BY id`)
        .toArray()
        .map((r: any) => r.id)
    );
    expect(ids).toContain("nm_pending_31m");
    expect(ids).toContain("nm_pending_25h");
    expect(ids).toContain("nm_revoked_old");
    expect(ids).toContain("nm_acked_fresh");
    expect(ids).not.toContain("nm_acked_old");

    const attempts = await withSql((sql) =>
      sql
        .exec(`SELECT id FROM wake_attempts ORDER BY id`)
        .toArray()
        .map((r: any) => r.id)
    );
    expect(attempts).toContain("wka_new");
    expect(attempts).not.toContain("wka_old");
  });

  it("Strict context_hash claim: legacy, mismatch no side effects, success, unclaimable/cross-project, validation", async () => {
    const e = await seedMvp();

    const createTask = async (objective: string, projectId = e.projectId) => {
      const res = await api("/v1/tasks", {
        method: "POST",
        key: e.operatorKey,
        body: { project_id: projectId, target_role: "research", objective },
      });
      expect(res.status).toBe(201);
      return j(res);
    };

    // Legacy empty body mode remains 200.
    const taskLegacy = await createTask("Legacy claim");
    const legacyRes = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
    });
    expect(legacyRes.status).toBe(200);
    expect((await j(legacyRes)).task_id).toBe(taskLegacy.task_id);

    // Free CTR-02 after legacy claim so strict tests exercise the claim paths.
    await withSql((sql) => {
      sql.exec(`UPDATE tasks SET status = 'completed' WHERE id = ?`, taskLegacy.task_id);
      sql.exec(`UPDATE nodes SET status = 'idle' WHERE id = 'CTR-02'`);
    });

    // Strict mismatch -> 409 CONTEXT_HASH_MISMATCH, no lease/status/fencing changes.
    const taskStrict = await createTask("Strict claim");
    const wrongHash = taskStrict.context_hash === "0".repeat(64) ? "1".repeat(64) : "0".repeat(64);
    const mismatch = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: { task_id: taskStrict.task_id, expected_context_hash: wrongHash },
    });
    expect(mismatch.status).toBe(409);
    expect((await j(mismatch)).error).toBe("CONTEXT_HASH_MISMATCH");
    const unchanged = await withSql((sql) =>
      sql
        .exec(
          `SELECT status, assigned_node_id, lease_token_hash, fencing_token FROM tasks WHERE id = ?`,
          taskStrict.task_id
        )
        .one()
    );
    expect(unchanged.status).toBe("queued");
    expect(unchanged.assigned_node_id).toBeNull();
    expect(unchanged.lease_token_hash).toBeNull();
    expect(unchanged.fencing_token).toBe(0);

    // Non-existent / cross-project tasks -> 409 TASK_NOT_CLAIMABLE while node is idle.
    const missing = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: { task_id: "tsk_does_not_exist", expected_context_hash: "a".repeat(64) },
    });
    expect(missing.status).toBe(409);
    expect((await j(missing)).error).toBe("TASK_NOT_CLAIMABLE");

    await insertProject(PROJECT_B);
    const taskB = await createTask("Project B task", PROJECT_B);
    const cross = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {
        task_id: taskB.task_id,
        expected_context_hash: taskB.context_hash,
      },
    });
    expect(cross.status).toBe(409);
    expect((await j(cross)).error).toBe("TASK_NOT_CLAIMABLE");

    // Invalid body -> 400 VALIDATION_ERROR.
    const invalid = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: { task_id: "x", expected_context_hash: "not-a-hash" },
    });
    expect(invalid.status).toBe(400);
    expect((await j(invalid)).error).toBe("VALIDATION_ERROR");

    // Strict matching hash -> 200 with context_hash.
    const ok = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {
        task_id: taskStrict.task_id,
        expected_context_hash: taskStrict.context_hash.toUpperCase(),
      },
    });
    expect(ok.status).toBe(200);
    const okBody = await j(ok);
    expect(okBody.task_id).toBe(taskStrict.task_id);
    expect(okBody.context_hash).toBe(taskStrict.context_hash);

    // Already claimed (after freeing the node) -> 409 TASK_NOT_CLAIMABLE.
    await withSql((sql) => {
      sql.exec(`UPDATE tasks SET status = 'completed' WHERE id = ?`, taskStrict.task_id);
      sql.exec(`UPDATE nodes SET status = 'idle' WHERE id = 'CTR-02'`);
    });
    const already = await api("/v1/nodes/CTR-02/claim", {
      method: "POST",
      key: e.researchKey,
      body: {
        task_id: taskStrict.task_id,
        expected_context_hash: taskStrict.context_hash,
      },
    });
    expect(already.status).toBe(409);
    expect((await j(already)).error).toBe("TASK_NOT_CLAIMABLE");
  });

  it("Single approval source: mirror, ack/revoke gate, decide via endpoint, decide via mailbox, operator-only, expiry revoke, pre-T02 no mirror", async () => {
    const e = await seedMvp();

    // Auto mirror APPROVAL_REQ to @operator + wake bump.
    const wakeOpBefore = (await getWakeEpoch(e.operatorKey, "@operator")).body.epoch;
    const wakePlannerBefore = (await getWakeEpoch(e.operatorKey, "CTR-01")).body.epoch;
    const high = await createHighRiskTask(e.plannerKey, e.projectId, "Approve endpoint path");
    const wakeOpAfter = (await getWakeEpoch(e.operatorKey, "@operator")).body.epoch;
    expect(wakeOpAfter).toBe(wakeOpBefore + 1);

    const opInbox = await j(
      await api("/v1/node-messages/inbox?node_id=@operator", { key: e.operatorKey })
    );
    const mirror = opInbox.items.find(
      (m: any) => m.kind === "APPROVAL_REQ" && m.approval_id === high.approval_id
    );
    expect(mirror).toBeTruthy();
    expect(mirror.to_node).toBe("@operator");
    expect(mirror.from_node).toBe("CTR-01");
    expect(mirror.from_role).toBe("planner");
    expect(mirror.state).toBe("pending");
    const mirrorRow = await withSql((sql) =>
      sql
        .exec(`SELECT idempotency_key, seq, thread_id FROM node_messages WHERE id = ?`, mirror.id)
        .one()
    );
    expect(mirrorRow.idempotency_key).toBe(`apr:${high.approval_id}`);
    expect(mirrorRow.seq).toBe(1);
    expect(mirrorRow.thread_id).toBeTruthy();

    // Ack APPROVAL_REQ before decision -> 409.
    const ackReq = await api(`/v1/node-messages/${mirror.id}/ack`, {
      method: "POST",
      key: e.operatorKey,
    });
    expect(ackReq.status).toBe(409);
    expect((await j(ackReq)).error).toBe("APPROVAL_REQ_REQUIRES_DECISION");

    // Revoke while approval gate pending -> 409.
    const revokeGate = await api(`/v1/node-messages/${mirror.id}/revoke`, {
      method: "POST",
      key: e.operatorKey,
      body: { reason: "trying to bypass gate" },
    });
    expect(revokeGate.status).toBe(409);
    expect((await j(revokeGate)).error).toBe("APPROVAL_GATE_PENDING");

    // Decide via /v1/approvals/:id/decide -> DECISION written, req acked, planner wake bumped.
    const decide = await api(`/v1/approvals/${high.approval_id}/decide`, {
      method: "POST",
      key: e.operatorKey,
      body: { decision: "approve", note: "LGTM" },
    });
    expect(decide.status).toBe(200);
    const decideBody = await j(decide);
    expect(decideBody.status).toBe("used");
    expect(decideBody.task_status).toBe("queued");

    const wakePlannerAfter = (await getWakeEpoch(e.operatorKey, "CTR-01")).body.epoch;
    expect(wakePlannerAfter).toBe(wakePlannerBefore + 1);

    const mirrorRows = await withSql((sql) =>
      sql
        .exec(
          `SELECT * FROM node_messages WHERE approval_id = ? AND kind = 'APPROVAL_REQ'`,
          high.approval_id
        )
        .toArray()
    );
    expect(mirrorRows.length).toBe(1);
    expect(mirrorRows[0].state).toBe("acked");
    const decisionRows = await withSql((sql) =>
      sql
        .exec(
          `SELECT * FROM node_messages WHERE approval_id = ? AND kind = 'DECISION'`,
          high.approval_id
        )
        .toArray()
    );
    expect(decisionRows.length).toBe(1);
    expect(decisionRows[0].reply_to_id).toBe(mirror.id);
    expect(decisionRows[0].to_node).toBe("CTR-01");
    expect(decisionRows[0].from_node).toBe("@operator");
    expect(decisionRows[0].from_role).toBe("operator");
    expect(decisionRows[0].summary).toBe("LGTM");

    // Second attempt via /v1/node-messages DECISION -> 409.
    const secondViaMailbox = await sendMessage(e.operatorKey, e.projectId, {
      kind: "DECISION",
      reply_to_id: mirror.id,
      idempotency_key: "apr-second-attempt",
      summary: "again",
      payload: { decision: "approve" },
    });
    expect(secondViaMailbox.status).toBe(409);

    // Decide via POST /v1/node-messages DECISION updates approvals + task + acks req.
    const high2 = await createHighRiskTask(e.plannerKey, e.projectId, "Approve mailbox path");
    const inbox2 = await j(
      await api("/v1/node-messages/inbox?node_id=@operator", { key: e.operatorKey })
    );
    const mirror2 = inbox2.items.find(
      (m: any) => m.kind === "APPROVAL_REQ" && m.approval_id === high2.approval_id
    );
    expect(mirror2).toBeTruthy();

    const mailboxDecision = await sendMessage(e.operatorKey, e.projectId, {
      kind: "DECISION",
      reply_to_id: mirror2.id,
      idempotency_key: "decide-via-mailbox-1",
      summary: "approved in mailbox",
      payload: { decision: "approve", note: "mailbox note" },
    });
    expect(mailboxDecision.status).toBe(201);
    const mailboxBody = await j(mailboxDecision);
    expect(mailboxBody.message.kind).toBe("DECISION");
    expect(mailboxBody.message.reply_to_id).toBe(mirror2.id);
    expect(mailboxBody.thread_id).toBe(mirror2.thread_id);
    expect(mailboxBody.wake.to_node).toBe("CTR-01");
    expect(mailboxBody.wake.bumped).toBe(true);
    expect(mailboxBody.approval).toEqual({
      approval_id: high2.approval_id,
      status: "used",
      task_id: high2.task_id,
      task_status: "queued",
    });

    const afterMailbox = await withSql((sql) => ({
      approval: sql
        .exec(`SELECT status FROM approvals WHERE id = ?`, high2.approval_id)
        .one(),
      task: sql
        .exec(`SELECT status FROM tasks WHERE id = ?`, high2.task_id)
        .one(),
      req: sql
        .exec(`SELECT state FROM node_messages WHERE id = ?`, mirror2.id)
        .one(),
    }));
    expect(afterMailbox.approval.status).toBe("used");
    expect(afterMailbox.task.status).toBe("queued");
    expect(afterMailbox.req.state).toBe("acked");

    // Second attempt via /v1/approvals/:id/decide -> 409 APPROVAL_ALREADY_DECIDED.
    const secondViaEndpoint = await api(
      `/v1/approvals/${high2.approval_id}/decide`,
      {
        method: "POST",
        key: e.operatorKey,
        body: { decision: "approve" },
      }
    );
    expect(secondViaEndpoint.status).toBe(409);
    expect((await j(secondViaEndpoint)).error).toBe("APPROVAL_ALREADY_DECIDED");

    // Normal node cannot send DECISION on APPROVAL_REQ -> 403 OPERATOR_AUTH_REQUIRED.
    const high3 = await createHighRiskTask(e.plannerKey, e.projectId, "Node forbidden decision");
    const inbox3 = await j(
      await api("/v1/node-messages/inbox?node_id=@operator", { key: e.operatorKey })
    );
    const mirror3 = inbox3.items.find(
      (m: any) => m.kind === "APPROVAL_REQ" && m.approval_id === high3.approval_id
    );
    expect(mirror3).toBeTruthy();
    const nodeDecision = await sendMessage(e.researchKey, e.projectId, {
      kind: "DECISION",
      reply_to_id: mirror3.id,
      idempotency_key: "node-decide-forbidden",
      summary: "node tries",
      payload: { decision: "approve" },
    });
    expect(nodeDecision.status).toBe(403);
    expect((await j(nodeDecision)).error).toBe("OPERATOR_AUTH_REQUIRED");

    // Expired approval via alarm -> mirror auto revoked.
    const highExp = await createHighRiskTask(e.plannerKey, e.projectId, "Expire path");
    const inboxExp = await j(
      await api("/v1/node-messages/inbox?node_id=@operator", { key: e.operatorKey })
    );
    const mirrorExp = inboxExp.items.find(
      (m: any) => m.kind === "APPROVAL_REQ" && m.approval_id === highExp.approval_id
    );
    expect(mirrorExp).toBeTruthy();
    await withSql((sql) => {
      sql.exec(
        `UPDATE approvals SET expires_at = '2020-01-01T00:00:00Z' WHERE id = ?`,
        highExp.approval_id
      );
    });
    await runDurableObjectAlarm(stub());
    await delay(20);
    const expiredMirror = await withSql((sql) =>
      sql
        .exec(`SELECT * FROM node_messages WHERE id = ?`, mirrorExp.id)
        .one()
    );
    expect(expiredMirror.state).toBe("revoked");
    expect(expiredMirror.revoked_by).toBe("system");
    expect(expiredMirror.revoke_reason).toBe("approval_expired");

    // Pre-T02 production shape: pending approval without APPROVAL_REQ mirror decides 200 without crash.
    const highNoMirror = await createHighRiskTask(e.plannerKey, e.projectId, "Legacy no mirror");
    await withSql((sql) => {
      sql.exec(
        `DELETE FROM node_messages WHERE approval_id = ? AND kind = 'APPROVAL_REQ'`,
        highNoMirror.approval_id
      );
    });
    const legacyDecide = await api(
      `/v1/approvals/${highNoMirror.approval_id}/decide`,
      {
        method: "POST",
        key: e.operatorKey,
        body: { decision: "reject", note: "legacy reject" },
      }
    );
    expect(legacyDecide.status).toBe(200);
    const legacyBody = await j(legacyDecide);
    expect(legacyBody).toEqual({
      approval_id: highNoMirror.approval_id,
      status: "rejected",
      task_id: highNoMirror.task_id,
      task_status: "cancelled",
    });
  });

  it("migrateT02Sync is idempotent on seeded state and preserves existing data", async () => {
    const e = await seedMvp();
    const msg = await sendMessage(e.researchKey, e.projectId, {
      idempotency_key: "migrate-idem",
      summary: "kept",
    });
    expect(msg.status).toBe(201);
    const high = await createHighRiskTask(e.plannerKey, e.projectId);

    const before = await withSql((sql) => ({
      messages: sql.exec(`SELECT COUNT(*) AS cnt FROM node_messages`).one().cnt,
      approvals: sql.exec(`SELECT COUNT(*) AS cnt FROM approvals`).one().cnt,
      epochs: sql.exec(`SELECT COUNT(*) AS cnt FROM node_wake_epochs`).one().cnt,
    }));

    await (runInDurableObject as any)(stub(), async (instance: any) => {
      expect(() => instance.migrateT02Sync()).not.toThrow();
      expect(() => instance.migrateT02Sync()).not.toThrow();
    });

    const after = await withSql((sql) => ({
      messages: sql.exec(`SELECT COUNT(*) AS cnt FROM node_messages`).one().cnt,
      approvals: sql.exec(`SELECT COUNT(*) AS cnt FROM approvals`).one().cnt,
      epochs: sql.exec(`SELECT COUNT(*) AS cnt FROM node_wake_epochs`).one().cnt,
      kept: sql
        .exec(`SELECT summary FROM node_messages WHERE idempotency_key = 'migrate-idem'`)
        .toArray()[0]?.summary,
      approval: sql
        .exec(`SELECT status FROM approvals WHERE id = ?`, high.approval_id)
        .one().status,
    }));
    expect(after.messages).toBe(before.messages);
    expect(after.approvals).toBe(before.approvals);
    expect(after.epochs).toBe(before.epochs);
    expect(after.kept).toBe("kept");
    expect(after.approval).toBe("pending");
  });
});
