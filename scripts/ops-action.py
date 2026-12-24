#!/usr/bin/env python3
"""CLI operasional MuseHub Control Plane (operator, stdlib-only).

Kontrak keamanan:
- API key operator HANYA dibaca dari env MUSEHUB_OPERATOR_KEY atau prompt
  getpass; tidak pernah diterima lewat argumen CLI dan tidak pernah dicetak.
- Semua request memakai User-Agent yang kompatibel WAF Cloudflare.
- Redirect ditolak agar header Authorization tidak pernah terbawa ke host lain.
"""

import argparse
import getpass
import json
import math
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

DEFAULT_BASE_URL = "https://musehub-server.contentfactorywa.workers.dev"
USER_AGENT = (
    "Mozilla/5.0 (compatible; Google-Agent; "
    "+https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
)
TIMEOUT_SECS = 30


class ApiError(RuntimeError):
    def __init__(self, status: int, body: Any) -> None:
        super().__init__(f"HTTP {status}")
        self.status = status
        self.body = body


class NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[override]
        raise RuntimeError("redirect refused; verify --base-url / MUSEHUB_URL")


def _normalize_base_url(raw: str) -> str:
    value = raw.strip().rstrip("/")
    parsed = urllib.parse.urlsplit(value)
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("base URL harus http(s)://host tanpa path tambahan")
    if parsed.query or parsed.fragment:
        raise ValueError("base URL tidak boleh memuat query/fragment")
    return value


def _api_key() -> str:
    key = os.environ.get("MUSEHUB_OPERATOR_KEY", "").strip()
    if key:
        return key
    try:
        key = getpass.getpass("MUSEHUB_OPERATOR_KEY: ").strip()
    except (EOFError, KeyboardInterrupt):
        raise RuntimeError("MUSEHUB_OPERATOR_KEY tidak tersedia")
    if not key:
        raise RuntimeError("MUSEHUB_OPERATOR_KEY kosong")
    return key


def _request_json(
    base_url: str,
    method: str,
    path: str,
    *,
    auth: bool = False,
    api_key: Optional[str] = None,
    payload: Optional[Dict[str, Any]] = None,
) -> Tuple[int, Any]:
    url = base_url + path
    data = None
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
    }
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if auth:
        if not api_key:
            raise RuntimeError("API key operator wajib untuk request ini")
        headers["Authorization"] = f"Bearer {api_key}"

    opener = urllib.request.build_opener(NoRedirectHandler())
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with opener.open(req, timeout=TIMEOUT_SECS) as resp:
            status = resp.status
            raw = resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        status = exc.code
        raw = exc.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as exc:
        raise RuntimeError(f"request gagal: {exc.reason}") from exc

    body: Any
    if raw.strip():
        try:
            body = json.loads(raw)
        except json.JSONDecodeError:
            body = {"raw": raw}
    else:
        body = None

    if not (200 <= status < 300):
        raise ApiError(status, body)
    return status, body


def _print_json(data: Any) -> None:
    print(json.dumps(data, ensure_ascii=False, indent=2))


def _quote_segment(value: str) -> str:
    return urllib.parse.quote(value, safe="")


def _parse_score(raw: str) -> float:
    try:
        score = float(raw)
    except ValueError:
        raise argparse.ArgumentTypeError("score harus angka 0-100")
    if not math.isfinite(score) or score < 0 or score > 100:
        raise argparse.ArgumentTypeError("score harus berada di rentang 0-100")
    return score


def cmd_cluster_audit(args: argparse.Namespace, base_url: str) -> int:
    _, health = _request_json(base_url, "GET", "/v1/health")
    _, version = _request_json(base_url, "GET", "/v1/version")

    key = _api_key()
    _, nodes_body = _request_json(base_url, "GET", "/v1/nodes", auth=True, api_key=key)
    raw_nodes = nodes_body.get("items", []) if isinstance(nodes_body, dict) else []
    nodes: List[Dict[str, Any]] = []
    for node in raw_nodes:
        nodes.append(
            {
                "id": node.get("node_id") or node.get("id"),
                "role": node.get("role"),
                "liveness": node.get("liveness"),
                "helper_version": node.get("helper_version"),
                "helper_sha256": node.get("helper_sha256"),
            }
        )

    pending = 0
    cursor: Optional[str] = None
    seen_cursors = set()
    while True:
        query = {"status": "pending", "limit": "100"}
        if cursor:
            query["cursor"] = cursor
        path = "/v1/approvals?" + urllib.parse.urlencode(query)
        _, approvals = _request_json(base_url, "GET", path, auth=True, api_key=key)
        if not isinstance(approvals, dict):
            break
        pending += len(approvals.get("items", []))
        next_cursor = approvals.get("next_cursor")
        if not next_cursor or next_cursor in seen_cursors:
            break
        seen_cursors.add(next_cursor)
        cursor = str(next_cursor)

    expected = args.expected_sha.strip().lower() if args.expected_sha else None
    mismatch_ids: List[str] = []
    if expected is not None:
        for node in nodes:
            actual = str(node.get("helper_sha256") or "").strip().lower()
            if actual != expected:
                mismatch_ids.append(str(node.get("id")))

    sha_match: Optional[bool] = None
    if expected is not None:
        sha_match = len(mismatch_ids) == 0 and len(nodes) > 0

    result = {
        "base_url": base_url,
        "health": health,
        "version": version,
        "nodes": nodes,
        "pending_approvals": pending,
        "expected_sha": expected,
        "sha_match": sha_match,
        "mismatched_nodes": mismatch_ids if expected is not None else [],
    }
    _print_json(result)
    if expected is not None and not sha_match:
        return 1
    return 0


def cmd_revoke_memory(args: argparse.Namespace, base_url: str) -> int:
    memory_path = f"/v1/memory/{_quote_segment(args.memory_id)}"
    revoke_path = memory_path + "/revoke"

    if args.dry_run:
        plan: Dict[str, Any] = {
            "dry_run": True,
            "method": "POST",
            "path": revoke_path,
            "payload": None,
            "reason": args.reason,
        }
        if args.workstream and args.verify_query:
            plan["verify"] = {
                "method": "POST",
                "path": "/v1/memory/search",
                "workstream": args.workstream,
                "query": args.verify_query,
                "expect": f"hits(memory_id={args.memory_id}) == 0",
            }
        _print_json(plan)
        return 0

    key = _api_key()
    metadata: Dict[str, Any] = {}
    try:
        _, meta_body = _request_json(
            base_url, "GET", memory_path, auth=True, api_key=key
        )
        if isinstance(meta_body, dict):
            metadata = meta_body
    except ApiError:
        metadata = {}

    # Endpoint revoke aktual hanya menerima memoryId + operator auth (tanpa body).
    # --reason tetap wajib di CLI sebagai catatan audit operator.
    _, revoked = _request_json(
        base_url, "POST", revoke_path, auth=True, api_key=key, payload=None
    )

    index_status: Optional[str] = None
    after: Dict[str, Any] = {}
    try:
        _, after_body = _request_json(
            base_url, "GET", memory_path, auth=True, api_key=key
        )
        if isinstance(after_body, dict):
            after = after_body
            index_status = after_body.get("index_status")
    except ApiError:
        after = {}

    if isinstance(revoked, dict):
        index_status = index_status or revoked.get("index_status")

    result: Dict[str, Any] = {
        "memory_id": args.memory_id,
        "reason": args.reason,
        "status": revoked.get("status") if isinstance(revoked, dict) else None,
        "index_status": index_status if index_status is not None else "not_reported",
        "revoke_response": revoked,
    }

    verify_failed = False
    if args.workstream and args.verify_query:
        project_id = (
            args.project_id
            or metadata.get("project_id")
            or after.get("project_id")
            or "prj_mvp_01"
        )
        search_payload: Dict[str, Any] = {
            "project_id": project_id,
            "query": args.verify_query,
            "workstream": args.workstream,
            "include_shared_skill": True,
            "top_k": 20,
            "detail_level": "compact",
        }
        _, search_body = _request_json(
            base_url,
            "POST",
            "/v1/memory/search",
            auth=True,
            api_key=key,
            payload=search_payload,
        )
        items = search_body.get("items", []) if isinstance(search_body, dict) else []
        target_hits = sum(
            1
            for item in items
            if isinstance(item, dict) and item.get("id") == args.memory_id
        )
        verify_failed = target_hits != 0
        result["verification"] = {
            "project_id": project_id,
            "workstream": args.workstream,
            "query": args.verify_query,
            "hits": target_hits,
            "total_items": len(items),
            "passed": target_hits == 0,
        }

    _print_json(result)
    if verify_failed:
        sys.stderr.write("verifikasi gagal: memory_id masih muncul di hasil search\n")
        return 1
    return 0


def cmd_qa_review(args: argparse.Namespace, base_url: str) -> int:
    task_path = f"/v1/tasks/{_quote_segment(args.task_id)}/qa-review"
    payload: Dict[str, Any] = {
        "decision": args.decision,
        "quality_score": args.score,
        "notes": args.notes,
    }
    if args.artifact:
        payload["sample_artifact_id"] = args.artifact

    if args.dry_run:
        _print_json(
            {
                "dry_run": True,
                "method": "POST",
                "path": task_path,
                "payload": payload,
            }
        )
        return 0

    key = _api_key()
    status, body = _request_json(
        base_url, "POST", task_path, auth=True, api_key=key, payload=payload
    )
    if isinstance(body, dict):
        result = {"http_status": status, **body}
    else:
        result = {"http_status": status, "response": body}
    _print_json(result)
    return 0


def cmd_cancel_task(args: argparse.Namespace, base_url: str) -> int:
    task_path = f"/v1/tasks/{_quote_segment(args.task_id)}/cancel"
    payload: Dict[str, Any] = {"reason": args.reason}

    if args.dry_run:
        _print_json(
            {
                "dry_run": True,
                "method": "POST",
                "path": task_path,
                "payload": payload,
            }
        )
        return 0

    key = _api_key()
    status, body = _request_json(
        base_url, "POST", task_path, auth=True, api_key=key, payload=payload
    )
    if isinstance(body, dict):
        result = {"http_status": status, **body}
    else:
        result = {"http_status": status, "response": body}
    _print_json(result)
    return 0


def _add_base_url_option(parser: argparse.ArgumentParser, *, suppress_default: bool) -> None:
    parser.add_argument(
        "--base-url",
        default=argparse.SUPPRESS if suppress_default else None,
        help="Override base URL (default: env MUSEHUB_URL atau URL produksi)",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Aksi operasional operator MuseHub Control Plane"
    )
    _add_base_url_option(parser, suppress_default=False)
    sub = parser.add_subparsers(dest="command", required=True)

    p_audit = sub.add_parser("cluster-audit", help="Audit health/version/node/approval")
    _add_base_url_option(p_audit, suppress_default=True)
    p_audit.add_argument("--expected-sha", default=None, help="SHA-256 helper yang diharapkan")
    p_audit.set_defaults(func=cmd_cluster_audit)

    p_revoke = sub.add_parser("revoke-memory", help="Revoke memori (operator)")
    _add_base_url_option(p_revoke, suppress_default=True)
    p_revoke.add_argument("memory_id")
    p_revoke.add_argument("--reason", required=True)
    p_revoke.add_argument("--workstream", default=None)
    p_revoke.add_argument("--verify-query", default=None)
    p_revoke.add_argument(
        "--project-id",
        default=None,
        help="Opsional untuk verifikasi search (default: dari metadata memori)",
    )
    p_revoke.add_argument("--dry-run", action="store_true")
    p_revoke.set_defaults(func=cmd_revoke_memory)

    p_qa = sub.add_parser("qa-review", help="Kirim keputusan QA atas task")
    _add_base_url_option(p_qa, suppress_default=True)
    p_qa.add_argument("task_id")
    p_qa.add_argument(
        "--decision",
        required=True,
        choices=["APPROVED", "REJECTED", "REVISION_REQUESTED"],
    )
    p_qa.add_argument("--score", required=True, type=_parse_score)
    p_qa.add_argument("--notes", required=True)
    p_qa.add_argument("--artifact", default=None)
    p_qa.add_argument("--dry-run", action="store_true")
    p_qa.set_defaults(func=cmd_qa_review)

    p_cancel = sub.add_parser("cancel-task", help="Batalkan task")
    _add_base_url_option(p_cancel, suppress_default=True)
    p_cancel.add_argument("task_id")
    p_cancel.add_argument("--reason", required=True)
    p_cancel.add_argument("--dry-run", action="store_true")
    p_cancel.set_defaults(func=cmd_cancel_task)

    return parser


def _reject_credential_args(argv: List[str]) -> bool:
    forbidden = {
        "--api-key",
        "--apikey",
        "--api_key",
        "--operator-key",
        "--operator_key",
        "--token",
    }
    for arg in argv:
        name = arg.split("=", 1)[0].strip().lower()
        if name in forbidden:
            sys.stderr.write(
                "API key tidak boleh diberikan lewat argumen CLI; "
                "gunakan env MUSEHUB_OPERATOR_KEY atau prompt getpass.\n"
            )
            return True
    return False


def main(argv: Optional[List[str]] = None) -> int:
    raw_argv = list(sys.argv[1:] if argv is None else argv)
    if _reject_credential_args(raw_argv):
        return 2
    parser = build_parser()
    args = parser.parse_args(raw_argv)

    raw_base = getattr(args, "base_url", None) or os.environ.get("MUSEHUB_URL") or DEFAULT_BASE_URL
    try:
        base_url = _normalize_base_url(raw_base)
    except ValueError as exc:
        sys.stderr.write(f"base URL tidak valid: {exc}\n")
        return 2

    try:
        return int(args.func(args, base_url))
    except ApiError as exc:
        sys.stderr.write(
            json.dumps(
                {"error": "api_request_failed", "status": exc.status, "detail": exc.body},
                ensure_ascii=False,
            )
            + "\n"
        )
        return 1
    except RuntimeError as exc:
        sys.stderr.write(f"{exc}\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
