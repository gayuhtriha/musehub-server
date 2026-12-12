// Single-pass linear secret & policy scanner (zero exponential backtracking)

const TOKEN_PREFIXES = [
  "sk-",
  "ghp_",
  "github_pat_",
  "xoxb-",
  "xoxp-",
  "AIza",
  "AKIA",
  "mh_n_",
  "mh_op_",
] as const;

const HEADER_PREFIXES = [
  "bearer ",
  "basic ",
  "cookie=",
  "x-api-key:",
  "x-lease-token:",
  "authorization:",
  "-----begin ",
] as const;

function isTokenChar(code: number): boolean {
  return (
    (code >= 48 && code <= 57) || // 0-9
    (code >= 65 && code <= 90) || // A-Z
    (code >= 97 && code <= 122) || // a-z
    code === 95 || // _
    code === 45 || // -
    code === 46 || // .
    code === 61 || // =
    code === 43 || // +
    code === 47 // /
  );
}

function decodePctLinear(input: string): string {
  if (!input.includes("%")) return input;
  try {
    return decodeURIComponent(input.replace(/\+/g, " "));
  } catch {
    return input;
  }
}

function scanSinglePass(text: string): { found: boolean; redacted: string } {
  const normalized = decodePctLinear(text);
  const len = normalized.length;
  const lower = normalized.toLowerCase();
  const out: string[] = [];
  let i = 0;
  let found = false;

  while (i < len) {
    let matchedPrefixLen = 0;
    let isHeaderSecret = false;

    for (const p of TOKEN_PREFIXES) {
      if (normalized.startsWith(p, i)) {
        // Ensure token has sufficient length (>= 12 chars after prefix or total >= 16)
        let j = i + p.length;
        while (j < len && isTokenChar(normalized.charCodeAt(j))) j++;
        if (j - i >= 16) {
          matchedPrefixLen = j - i;
          break;
        }
      }
    }

    if (matchedPrefixLen === 0) {
      for (const hp of HEADER_PREFIXES) {
        if (lower.startsWith(hp, i)) {
          let j = i + hp.length;
          while (j < len && normalized.charCodeAt(j) === 32) j++;
          const valStart = j;
          while (
            j < len &&
            normalized.charCodeAt(j) !== 10 &&
            normalized.charCodeAt(j) !== 13 &&
            normalized.charCodeAt(j) !== 59 &&
            (hp !== "bearer " && hp !== "basic " && hp !== "cookie="
              ? true
              : normalized.charCodeAt(j) !== 32)
          ) {
            j++;
          }
          if (j - valStart >= 8) {
            matchedPrefixLen = j - i;
            isHeaderSecret = true;
            break;
          }
        }
      }
    }

    if (matchedPrefixLen > 0) {
      found = true;
      out.push(isHeaderSecret ? "[REDACTED_CREDENTIAL]" : "[REDACTED_SECRET]");
      i += matchedPrefixLen;
    } else {
      out.push(normalized[i]!);
      i++;
    }
  }

  return { found, redacted: out.join("") };
}

export function detectSecrets(text: string): boolean {
  if (!text) return false;
  return scanSinglePass(text).found || scanSinglePass(text.replace(/[\r\n]+/g, " ")).found;
}

export function redactSecrets(text: string): string {
  if (!text) return "";
  return scanSinglePass(text).redacted;
}

export interface PolicyCheckResult {
  ok: boolean;
  code?: "SECRET_DETECTED";
  field?: string;
}

export function inspectPayloadForSecrets(fields: Record<string, string>): PolicyCheckResult {
  for (const [field, val] of Object.entries(fields)) {
    if (detectSecrets(val)) {
      return { ok: false, code: "SECRET_DETECTED", field };
    }
  }
  return { ok: true };
}

export function validateSharedSkillSanitization(
  text: string,
  projectNames: string[] = [],
  nodeIds: string[] = []
): { ok: boolean; reason?: string } {
  const internalIdMatch = /\b((?:prj|tsk|art|mem)_[a-z0-9_-]+|ctr-\d+)\b/i.exec(text);
  if (internalIdMatch) {
    return {
      ok: false,
      reason: `shared_skill tidak boleh menyebut ID internal (${internalIdMatch[0]})`,
    };
  }
  const lower = text.toLowerCase();
  for (const nid of nodeIds) {
    const cleanId = nid.trim().toLowerCase();
    if (cleanId.length >= 2) {
      const escaped = cleanId.replace(/[.*+?^${}()|[\]\\]/g, "\\$&");
      if (new RegExp(`\\b${escaped}\\b`, "i").test(text)) {
        return {
          ok: false,
          reason: `shared_skill tidak boleh menyebut ID node (${nid})`,
        };
      }
    }
  }
  for (const name of projectNames) {
    const clean = name.trim().toLowerCase();
    if (clean.length >= 4 && lower.includes(clean)) {
      return {
        ok: false,
        reason: `shared_skill tidak boleh menyebut nama project spesifik (${name})`,
      };
    }
  }
  return { ok: true };
}
