import { sha256Hex } from "@musehub/protocol";

export function constantTimeEqual(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) {
    diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  }
  return diff === 0;
}

function randomBase36(len: number): string {
  const chars = "abcdefghijklmnopqrstuvwxyz0123456789";
  const bytes = new Uint8Array(len);
  crypto.getRandomValues(bytes);
  let out = "";
  for (let i = 0; i < len; i++) {
    out += chars[bytes[i]! % chars.length];
  }
  return out;
}

export async function generateApiKey(kind: "node" | "operator"): Promise<{
  rawKey: string;
  prefix: string;
  keyHash: string;
}> {
  const tag = kind === "node" ? "mh_n" : "mh_op";
  const prefix = `${tag}_${randomBase36(8)}`;
  const secret = randomBase36(32);
  const rawKey = `${prefix}_${secret}`;
  const keyHash = await sha256Hex(rawKey);
  return { rawKey, prefix, keyHash };
}

export function extractPrefixFromKey(rawKey: string): string {
  const parts = rawKey.split("_");
  if (parts.length >= 3) {
    return `${parts[0]}_${parts[1]}_${parts[2]}`;
  }
  return rawKey.slice(0, 14);
}

export async function generateOpaqueToken(prefix: string): Promise<{
  token: string;
  hash: string;
}> {
  const token = `${prefix}_${randomBase36(24)}`;
  const hash = await sha256Hex(token);
  return { token, hash };
}

export function base64ToUint8Array(b64: string): Uint8Array {
  const bin = atob(b64);
  const bytes = new Uint8Array(bin.length);
  for (let i = 0; i < bin.length; i++) {
    bytes[i] = bin.charCodeAt(i);
  }
  return bytes;
}

export function uint8ArrayToBase64(bytes: Uint8Array): string {
  let bin = "";
  for (let i = 0; i < bytes.length; i++) {
    bin += String.fromCharCode(bytes[i]!);
  }
  return btoa(bin);
}
