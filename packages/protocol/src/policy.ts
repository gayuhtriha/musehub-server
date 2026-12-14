// Single-pass linear secret & policy scanner (zero exponential backtracking)

const TOKEN_PREFIXES = [
  "sk-",
  "sk_live_",
  "sk_test_",
  "ghp_",
  "gho_",
  "ghs_",
  "github_pat_",
  "glpat-",
  "npm_",
  "xoxb-",
  "xoxp-",
  "xoxa-",
  "AIza",
  "AKIA",
  "ASIA",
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

const JWT_REGEX = /\beyJ[A-Za-z0-9_-]{8,}\.eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b/g;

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

function shannonEntropy(str: string): number {
  const counts = new Map<string, number>();
  for (let i = 0; i < str.length; i++) {
    const ch = str[i]!;
    counts.set(ch, (counts.get(ch) ?? 0) + 1);
  }
  let ent = 0;
  for (const c of counts.values()) {
    const p = c / str.length;
    ent -= p * Math.log2(p);
  }
  return ent;
}

function isHighEntropyToken(word: string): boolean {
  if (word.length < 32 || word.length > 128) return false;
  if (/^[a-f0-9]+$/i.test(word)) return false; // Exclude pure hex SHA-256 / MD5 hashes
  if (/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(word)) return false; // Exclude UUIDs
  if (/^(.)\1+$/.test(word)) return false;
  let hasUpper = false;
  let hasLower = false;
  let hasDigit = false;
  for (let i = 0; i < word.length; i++) {
    const c = word.charCodeAt(i);
    if (c >= 65 && c <= 90) hasUpper = true;
    else if (c >= 97 && c <= 122) hasLower = true;
    else if (c >= 48 && c <= 57) hasDigit = true;
  }
  if (!(hasUpper && hasLower && hasDigit)) return false;
  return shannonEntropy(word) >= 3.5;
}

function tryDecodeBase64Token(word: string): string | null {
  if (word.length < 24 || word.length > 512) return null;
  if (!/^[A-Za-z0-9+/_-]+={0,2}$/.test(word)) return null;
  try {
    const std = word.replace(/-/g, "+").replace(/_/g, "/");
    const padded = std.length % 4 === 0 ? std : std + "=".repeat(4 - (std.length % 4));
    const bin = atob(padded);
    // Only inspect if mostly printable ASCII
    let printable = 0;
    for (let i = 0; i < bin.length; i++) {
      const c = bin.charCodeAt(i);
      if (c >= 32 && c <= 126) printable++;
    }
    if (bin.length >= 16 && printable / bin.length >= 0.85) {
      return bin;
    }
  } catch {
    // Not valid base64
  }
  return null;
}

function scanSinglePass(text: string, allowBase64Decode = true): { found: boolean; redacted: string } {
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

  let redacted = out.join("");

  // Check JWTs
  JWT_REGEX.lastIndex = 0;
  if (JWT_REGEX.test(redacted)) {
    found = true;
    redacted = redacted.replace(JWT_REGEX, "[REDACTED_SECRET]");
  }

  // Check high-entropy tokens and base64-wrapped secrets on token boundaries
  redacted = redacted.replace(/[A-Za-z0-9+/_=-]{24,512}/g, (token) => {
    if (allowBase64Decode) {
      const decoded = tryDecodeBase64Token(token);
      if (decoded && scanSinglePass(decoded, false).found) {
        found = true;
        return "[REDACTED_SECRET]";
      }
    }
    if (isHighEntropyToken(token)) {
      found = true;
      return "[REDACTED_SECRET]";
    }
    return token;
  });

  return { found, redacted };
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
  const internalIdMatch = /\b((?:prj|tsk|art|mem|run|msn|apr)_[a-z0-9_-]+|ctr-\d+)\b/i.exec(text);
  if (internalIdMatch) {
    return {
      ok: false,
      reason: `shared_skill tidak boleh menyebut ID internal (${internalIdMatch[0]})`,
    };
  }
  const emailMatch = /\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b/i.exec(text);
  if (emailMatch) {
    return {
      ok: false,
      reason: `shared_skill tidak boleh memuat alamat email (${emailMatch[0]})`,
    };
  }
  const phoneMatch = /(?:\+62|08)[\s.-]?(?:\d[\s.-]?){7,13}\d|\+\d{1,3}[\s.-]?\d{2,4}[\s.-]?\d{3,4}[\s.-]?\d{3,5}/.exec(text);
  if (phoneMatch) {
    return {
      ok: false,
      reason: `shared_skill tidak boleh memuat nomor telepon (${phoneMatch[0]})`,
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
