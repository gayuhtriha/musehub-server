import { addSecondsRfc3339, nowRfc3339, parseRfc3339Ms, toRfc3339Utc } from "@musehub/protocol";

export function uid(prefix: string): string {
  const bytes = new Uint8Array(8);
  crypto.getRandomValues(bytes);
  let hex = "";
  for (let i = 0; i < bytes.length; i++) {
    hex += bytes[i]!.toString(16).padStart(2, "0");
  }
  return `${prefix}_${hex}`;
}

export function currentBucketHour(isoNow: string): string {
  // YYYY-MM-DDTHH:00:00Z
  return `${isoNow.slice(0, 13)}:00:00Z`;
}

export function encodeCursor(createdAt: string, id: string): string {
  return btoa(`${createdAt}|${id}`);
}

export function decodeCursor(cursor?: string | null): { createdAt: string; id: string } | null {
  if (!cursor) return null;
  try {
    const raw = atob(cursor);
    const idx = raw.indexOf("|");
    if (idx <= 0) return null;
    return { createdAt: raw.slice(0, idx), id: raw.slice(idx + 1) };
  } catch {
    return null;
  }
}

export function encodeApprovalCursor(expiresAt: string, id: string): string {
  return btoa(`${expiresAt}|${id}`);
}

export function bumpWakeEpochSync(sql: SqlStorage, role: string, nowIso: string): void {
  sql.exec(
    `INSERT INTO wake_epochs (role, epoch, updated_at) VALUES (?, 1, ?)
     ON CONFLICT(role) DO UPDATE SET epoch = epoch + 1, updated_at = excluded.updated_at`,
    role,
    nowIso
  );
}

export function bumpNodeWakeEpochSync(sql: SqlStorage, nodeId: string, messageId: string | null, kind: string | null, nowIso: string): void {
  sql.exec(
    `INSERT INTO node_wake_epochs (node_id, epoch, last_message_id, last_kind, updated_at) VALUES (?, 1, ?, ?, ?)
     ON CONFLICT(node_id) DO UPDATE SET epoch = epoch + 1, last_message_id = excluded.last_message_id, last_kind = excluded.last_kind, updated_at = excluded.updated_at`,
    nodeId,
    messageId,
    kind,
    nowIso
  );
}

export function insertTaskEventSync(
  sql: SqlStorage,
  params: {
    taskId: string;
    nodeId?: string | null;
    operatorId?: string | null;
    eventType: string;
    detail?: Record<string, unknown>;
    nowIso: string;
  }
): void {
  sql.exec(
    `INSERT INTO task_events (id, task_id, node_id, operator_id, event_type, detail_json, created_at)
     VALUES (?, ?, ?, ?, ?, ?, ?)`,
    uid("evt"),
    params.taskId,
    params.nodeId ?? null,
    params.operatorId ?? null,
    params.eventType,
    JSON.stringify(params.detail ?? {}),
    params.nowIso
  );
}

export function computeRuntimeCapIso(
  startedAtIso: string,
  maxRuntimeSecs: number,
  deadlineAtIso?: string | null
): string {
  const maxRunIso = addSecondsRfc3339(startedAtIso, maxRuntimeSecs);
  if (!deadlineAtIso) return maxRunIso;
  const maxRunMs = parseRfc3339Ms(maxRunIso);
  const deadlineMs = parseRfc3339Ms(deadlineAtIso);
  return Number.isFinite(deadlineMs) && deadlineMs < maxRunMs
    ? toRfc3339Utc(deadlineMs)
    : maxRunIso;
}

export function minIso(a: string, b: string): string {
  return parseRfc3339Ms(a) <= parseRfc3339Ms(b) ? a : b;
}

export function ftsEscapeQuery(query: string): string {
  const tokens = query
    .trim()
    .split(/\s+/)
    .map((t) => t.replace(/["'*:^()-]/g, ""))
    .filter((t) => t.length >= 2)
    .slice(0, 12);
  if (tokens.length === 0) return "";
  return tokens.map((t) => `"${t}"`).join(" OR ");
}

export { nowRfc3339, addSecondsRfc3339, parseRfc3339Ms, toRfc3339Utc };
