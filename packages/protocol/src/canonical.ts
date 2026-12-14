const encoder = new TextEncoder();

export function canonicalJsonStringify(value: unknown): string {
  if (value === null || value === undefined) return "null";
  if (typeof value === "boolean" || typeof value === "number") {
    return JSON.stringify(value);
  }
  if (typeof value === "string") {
    return JSON.stringify(value);
  }
  if (Array.isArray(value)) {
    return `[${value.map((item) => canonicalJsonStringify(item)).join(",")}]`;
  }
  if (typeof value === "object") {
    const obj = value as Record<string, unknown>;
    const keys = Object.keys(obj)
      .filter((k) => obj[k] !== undefined)
      .sort();
    const parts = keys.map(
      (k) => `${JSON.stringify(k)}:${canonicalJsonStringify(obj[k])}`
    );
    return `{${parts.join(",")}}`;
  }
  return "null";
}

export function bytesToHex(bytes: ArrayBuffer | Uint8Array): string {
  const arr = bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes);
  let hex = "";
  for (let i = 0; i < arr.length; i++) {
    hex += arr[i]!.toString(16).padStart(2, "0");
  }
  return hex;
}

export function hexToBytes(hex: string): Uint8Array | null {
  if (hex.length % 2 !== 0 || !/^[0-9a-fA-F]+$/.test(hex)) return null;
  const out = new Uint8Array(hex.length / 2);
  for (let i = 0; i < out.length; i++) {
    out[i] = parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

export async function sha256Hex(input: string | ArrayBuffer | Uint8Array): Promise<string> {
  const data =
    typeof input === "string"
      ? encoder.encode(input)
      : input instanceof Uint8Array
      ? input
      : new Uint8Array(input);
  const digest = await crypto.subtle.digest("SHA-256", data);
  return bytesToHex(digest);
}

export async function canonicalContextHash(input: {
  project_id: string;
  run_id?: string | null;
  target_role: string;
  objective: string;
  context?: unknown;
  acceptance?: unknown;
  constraints?: unknown;
}): Promise<string> {
  const payload: Record<string, unknown> = {
    project_id: input.project_id,
    target_role: input.target_role,
    objective: input.objective,
    context: input.context ?? {},
    acceptance: input.acceptance ?? [],
    constraints: input.constraints ?? [],
  };
  if (input.run_id) {
    payload.run_id = input.run_id;
  }
  const canonical = canonicalJsonStringify(payload);
  return sha256Hex(canonical);
}

export async function canonicalResultHash(result: unknown): Promise<string> {
  return sha256Hex(canonicalJsonStringify(result ?? {}));
}

async function importHmacKey(secret: string): Promise<CryptoKey> {
  return crypto.subtle.importKey(
    "raw",
    encoder.encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["sign", "verify"]
  );
}

export async function signArtifactHmac(
  secret: string,
  artifactId: string,
  projectId: string,
  expUnixSec: number
): Promise<string> {
  const key = await importHmacKey(secret);
  const msg = encoder.encode(`${artifactId}:${projectId}:${expUnixSec}`);
  const sig = await crypto.subtle.sign("HMAC", key, msg);
  return bytesToHex(sig);
}

export async function verifyArtifactHmac(
  secrets: string[],
  artifactId: string,
  projectId: string,
  expUnixSec: number,
  sigHex: string
): Promise<boolean> {
  const sigBytes = hexToBytes(sigHex);
  if (!sigBytes) return false;
  const msg = encoder.encode(`${artifactId}:${projectId}:${expUnixSec}`);
  for (const secret of secrets) {
    if (!secret) continue;
    const key = await importHmacKey(secret);
    const ok = await crypto.subtle.verify("HMAC", key, sigBytes, msg);
    if (ok) return true;
  }
  return false;
}

export function toRfc3339Utc(epochMs: number): string {
  const d = new Date(Math.floor(epochMs / 1000) * 1000);
  return d.toISOString().replace(/\.\d{3}Z$/, "Z");
}

export function nowRfc3339(): string {
  return toRfc3339Utc(Date.now());
}

export function addSecondsRfc3339(baseIso: string, seconds: number): string {
  const ms = Date.parse(baseIso);
  return toRfc3339Utc(ms + seconds * 1000);
}

export function parseRfc3339Ms(iso: string): number {
  return Date.parse(iso);
}
