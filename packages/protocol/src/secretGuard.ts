import { detectSecrets } from "./policy.js";

const SK_AFTER_LETTER = /(?<=[A-Za-z])sk-/gi;

const SENSITIVE_OBJECT_KEY =
  /^(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|private[_-]?key)$/i;

const EXTRA_SECRET_PATTERNS: RegExp[] = [
  /\b[a-z][a-z0-9+.-]{1,15}:\/\/[^\s:@/]+:[^\s@/]{3,}@/i,
  /\bya29\.[A-Za-z0-9_-]{20,}/,
  /\b[rp]k_(?:live|test)_[A-Za-z0-9]{16,}/,
  /\bSG\.[A-Za-z0-9_-]{16,}\.[A-Za-z0-9_-]{16,}/,
  /\bshp(?:at|ca|pa|ss)_[a-f0-9]{32}/i,
  /\b(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?token|auth[_-]?token|client[_-]?secret|private[_-]?key)\b["']?\s*[:=]\s*["']?(?=[^\s"',;]*\d)[^\s"',;]{8,}/i,
];

export function containsSecretStrict(text: string): boolean {
  if (!text) return false;
  const neutralized = text.replace(SK_AFTER_LETTER, "s\u0000k-");
  if (detectSecrets(neutralized)) return true;
  return EXTRA_SECRET_PATTERNS.some((re) => re.test(text));
}

function collectStrings(
  value: unknown,
  path: string,
  out: Array<{ field: string; text: string; forceFlag?: boolean }>,
  depth = 0
): void {
  if (depth > 8) return;
  if (typeof value === "string") {
    out.push({ field: path, text: value });
  } else if (Array.isArray(value)) {
    value.forEach((v, i) => collectStrings(v, `${path}[${i}]`, out, depth + 1));
  } else if (value && typeof value === "object") {
    for (const [k, v] of Object.entries(value as Record<string, unknown>)) {
      if (containsSecretStrict(k)) out.push({ field: `${path}.<key>`, text: k, forceFlag: true });
      if (SENSITIVE_OBJECT_KEY.test(k) && typeof v === "string" && v.trim().length >= 4) {
        out.push({ field: `${path}.${k}`, text: v, forceFlag: true });
        continue;
      }
      collectStrings(v, `${path}.${k}`, out, depth + 1);
    }
  }
}

export type SecretGuardResult = { ok: true } | { ok: false; code: "SECRET_DETECTED"; field: string };

export function guardSecretFields(fields: Record<string, unknown>): SecretGuardResult {
  const strings: Array<{ field: string; text: string; forceFlag?: boolean }> = [];
  for (const [name, value] of Object.entries(fields)) {
    if (value === undefined || value === null) continue;
    collectStrings(value, name, strings);
  }
  for (const s of strings) {
    if (s.forceFlag || containsSecretStrict(s.text)) {
      return { ok: false, code: "SECRET_DETECTED", field: s.field };
    }
  }
  return { ok: true };
}
