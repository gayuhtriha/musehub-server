import { env, runInDurableObject, SELF } from "cloudflare:test";

export interface SeededEnv {
  operatorKey: string;
  plannerKey: string;
  researchKey: string;
  failoverKey: string;
  projectId: string;
}

export async function seedMvp(projectTokenBudget = 1_000_000): Promise<SeededEnv> {
  const res = await SELF.fetch("https://example.com/v1/admin/seed-mvp", {
    method: "POST",
    headers: {
      "X-Bootstrap-Token": "test-bootstrap-token-32chars-minimum",
      "Content-Type": "application/json",
    },
    body: JSON.stringify({ project_token_budget: projectTokenBudget }),
  });
  if (!res.ok) {
    throw new Error(`seedMvp failed: ${res.status} ${await res.text()}`);
  }
  const data = (await res.json()) as {
    operator: { id: string; api_key: string };
    project_id: string;
    nodes: Record<string, { role: string; api_key: string }>;
  };
  return {
    operatorKey: data.operator.api_key,
    plannerKey: data.nodes["CTR-01"]!.api_key,
    researchKey: data.nodes["CTR-02"]!.api_key,
    failoverKey: data.nodes["CTR-05"]!.api_key,
    projectId: data.project_id,
  };
}

export async function api(
  path: string,
  options: {
    method?: string;
    key?: string;
    body?: unknown;
    headers?: Record<string, string>;
  } = {}
): Promise<Response> {
  const headers: Record<string, string> = { ...(options.headers ?? {}) };
  if (options.key) {
    headers["Authorization"] = `Bearer ${options.key}`;
  }
  let bodyStr: string | undefined;
  if (options.body !== undefined) {
    if (!headers["Content-Type"] && !headers["content-type"]) {
      headers["Content-Type"] = "application/json";
    }
    bodyStr = typeof options.body === "string" ? options.body : JSON.stringify(options.body);
  }
  return SELF.fetch(`https://example.com${path}`, {
    method: options.method ?? "GET",
    headers,
    body: bodyStr,
  });
}

// Bersihkan alarm DO yang masih terjadwal sebelum isolated storage stack frame
// di-pop oleh vitest-pool-workers. Tanpa ini, alarm yang tertinggal dapat
// terpicu saat teardown/file SQLite sudah ditutup.
export async function clearControlPlaneAlarms(): Promise<void> {
  const stub = env.CONTROL_PLANE.get(env.CONTROL_PLANE.idFromName("global-control-plane-v1"));
  await (runInDurableObject as any)(stub, async (_instance: any, state: any) => {
    await state.storage.deleteAlarm();
  });
}
