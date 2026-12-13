#!/usr/bin/env python3
"""
MuseHub Node Helper (Control Plane v5.5.5 + Global Vector Memory v1.2)
Pure Python 3 standard-library client for Worker Nodes (CTR-01..CTR-05).

Features:
- Exclusive fcntl.flock locking around checkpoint state
- Atomic checkpoint writes with strict chmod 0600
- Full lease_token isolation (redacted as [REDACTED_IN_CHECKPOINT] on stdout)
- Corrupt checkpoint detection without guessing state
- Automatic pending_submission reconciliation on complete/fail timeout
- Silent exit 0 (0 bytes stdout) on 204, 409 node_busy, and 429 during claim
"""

from __future__ import annotations

import argparse
import base64
import fcntl
import json
import os
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

USER_AGENT = (
    "Mozilla/5.0 (compatible; Google-Agent; "
    "+https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
)
REDACTED = "[REDACTED_IN_CHECKPOINT]"


class CorruptCheckpointError(RuntimeError):
    pass


def load_env_file_if_needed(env_path: Optional[str] = None) -> None:
    has_url = os.environ.get("MUSEHUB_API_URL") or os.environ.get("MUSEHUB_SERVER_URL")
    has_key = os.environ.get("MUSEHUB_NODE_KEY") or os.environ.get("MUSEHUB_API_KEY")
    has_id = os.environ.get("MUSEHUB_NODE_ID")
    if has_url and has_key and has_id:
        return
    p = Path(env_path or os.environ.get("MUSEHUB_ENV_FILE", "/etc/musehub/node.env"))
    if not p.is_file():
        return
    for raw_line in p.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        k = k.strip()
        v = v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v


def get_config() -> Tuple[str, str, str, Path]:
    load_env_file_if_needed()
    api_url = (os.environ.get("MUSEHUB_API_URL") or os.environ.get("MUSEHUB_SERVER_URL") or "").rstrip("/")
    node_id = os.environ.get("MUSEHUB_NODE_ID", "").strip()
    node_key = (os.environ.get("MUSEHUB_NODE_KEY") or os.environ.get("MUSEHUB_API_KEY") or "").strip()
    state_dir_env = os.environ.get("MUSEHUB_STATE_DIR", "")
    if state_dir_env:
        state_dir = Path(state_dir_env)
    else:
        default_var = Path("/var/lib/musehub")
        if os.access("/var/lib", os.W_OK):
            state_dir = default_var
        else:
            state_dir = Path.home() / ".local" / "state" / "musehub"

    if not api_url or not node_id or not node_key:
        raise RuntimeError(
            "Missing MUSEHUB_API_URL, MUSEHUB_NODE_ID, or MUSEHUB_NODE_KEY"
        )
    return api_url, node_id, node_key, state_dir


def redact_for_stdout(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: Dict[str, Any] = {}
        for k, v in obj.items():
            if k == "lease_token" and v is not None:
                out[k] = REDACTED
            else:
                out[k] = redact_for_stdout(v)
        return out
    if isinstance(obj, list):
        return [redact_for_stdout(x) for x in obj]
    return obj


class CheckpointStore:
    def __init__(self, state_dir: Path, node_id: str) -> None:
        self.state_dir = state_dir
        self.state_dir.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.state_dir, 0o700)
        except OSError:
            pass
        self.lock_path = self.state_dir / f"{node_id}.lock"
        self.ckpt_path = self.state_dir / f"{node_id}.checkpoint.json"
        self._lock_fp = open(self.lock_path, "a+", encoding="utf-8")
        fcntl.flock(self._lock_fp.fileno(), fcntl.LOCK_EX)

    def close(self) -> None:
        try:
            fcntl.flock(self._lock_fp.fileno(), fcntl.LOCK_UN)
        finally:
            self._lock_fp.close()

    def read(self) -> Dict[str, Any]:
        if not self.ckpt_path.exists():
            return {}
        raw = self.ckpt_path.read_text(encoding="utf-8").strip()
        if not raw:
            raise CorruptCheckpointError(
                f"Checkpoint file {self.ckpt_path} is empty/corrupt"
            )
        try:
            data = json.loads(raw)
        except json.JSONDecodeError as exc:
            raise CorruptCheckpointError(
                f"Checkpoint file {self.ckpt_path} contains invalid JSON: {exc}"
            ) from exc
        if not isinstance(data, dict):
            raise CorruptCheckpointError(
                f"Checkpoint file {self.ckpt_path} root must be JSON object"
            )
        return data

    def write_atomic(self, data: Dict[str, Any]) -> None:
        fd, tmp_name = tempfile.mkstemp(
            dir=str(self.state_dir), prefix=f".{self.ckpt_path.name}.tmp."
        )
        try:
            os.chmod(tmp_name, 0o600)
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                json.dump(data, f, indent=2)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp_name, self.ckpt_path)
            os.chmod(self.ckpt_path, 0o600)
        except Exception:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise


def http_json(
    method: str,
    url: str,
    node_key: Optional[str] = None,
    body: Optional[Dict[str, Any]] = None,
    lease_token: Optional[str] = None,
    timeout: int = 30,
) -> Tuple[int, Dict[str, Any]]:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "application/json",
    }
    if node_key:
        headers["Authorization"] = f"Bearer {node_key}"
    if lease_token:
        headers["X-Lease-Token"] = lease_token
    data_bytes = None
    if body is not None:
        headers["Content-Type"] = "application/json"
        data_bytes = json.dumps(body).encode("utf-8")

    req = urllib.request.Request(url, data=data_bytes, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            status = resp.getcode()
            raw = resp.read().decode("utf-8", errors="replace")
            parsed = json.loads(raw) if raw.strip() else {}
            return status, parsed
    except urllib.error.HTTPError as err:
        raw = err.read().decode("utf-8", errors="replace")
        try:
            parsed = json.loads(raw) if raw.strip() else {}
        except json.JSONDecodeError:
            parsed = {"raw": raw}
        return err.code, parsed


def reconcile_pending(
    store: CheckpointStore, api_url: str, node_key: str
) -> Dict[str, Any]:
    state = store.read()
    pending = state.get("pending_submission")
    if not pending:
        return state

    sub_type = pending.get("type")
    task_id = pending.get("task_id")
    lease_token = pending.get("lease_token")
    payload = pending.get("payload")
    if not task_id or not lease_token or sub_type not in ("complete", "fail"):
        raise CorruptCheckpointError("pending_submission in checkpoint is malformed")

    endpoint = f"{api_url}/v1/tasks/{task_id}/{sub_type}"
    status, resp = http_json(
        "POST", endpoint, node_key=node_key, body=payload, lease_token=lease_token
    )
    if status in (200, 409):
        store.write_atomic({})
        return {}
    raise RuntimeError(
        f"Failed to reconcile pending_submission ({sub_type} {task_id}): HTTP {status}"
    )


def cmd_claim(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, state_dir = get_config()
    store = CheckpointStore(state_dir, node_id)
    try:
        state = reconcile_pending(store, api_url, node_key)
        if state.get("active_lease"):
            return 0

        status, resp = http_json(
            "POST", f"{api_url}/v1/nodes/{node_id}/claim", node_key=node_key
        )
        if status == 204 or status == 429:
            return 0
        if status == 409 and resp.get("code") == "node_busy":
            return 0
        if status != 200:
            sys.stderr.write(json.dumps({"error": "claim_failed", "status": status, "detail": resp}) + "\n")
            return 1

        new_state = {
            "active_lease": {
                "task_id": resp["task_id"],
                "project_id": resp["project_id"],
                "role": resp.get("role"),
                "fencing_token": resp["fencing_token"],
                "lease_token": resp["lease_token"],
                "lease_expires_at": resp["lease_expires_at"],
            }
        }
        store.write_atomic(new_state)
        redacted_json = json.dumps(redact_for_stdout(resp), ensure_ascii=False)
        on_task_cmd = getattr(args, "on_task_cmd", None)
        if on_task_cmd:
            proc = subprocess.run(
                on_task_cmd,
                input=redacted_json,
                text=True,
                shell=True,
            )
            return proc.returncode
        print(redacted_json)
        return 0
    finally:
        store.close()


def cmd_node_heartbeat(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, _ = get_config()
    body = {}
    if getattr(args, "quota_state", None):
        body["quota_state"] = args.quota_state
    status, resp = http_json(
        "POST",
        f"{api_url}/v1/nodes/{node_id}/heartbeat",
        node_key=node_key,
        body=body,
    )
    if status != 200:
        raise RuntimeError(f"node-heartbeat failed ({status}): {resp}")
    print(json.dumps(redact_for_stdout(resp), ensure_ascii=False))
    return 0


def cmd_heartbeat(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, state_dir = get_config()
    store = CheckpointStore(state_dir, node_id)
    try:
        state = store.read()
        lease = state.get("active_lease")
        if not lease:
            sys.stderr.write("No active_lease in checkpoint\n")
            return 1
        status, resp = http_json(
            "POST",
            f"{api_url}/v1/tasks/{lease['task_id']}/heartbeat",
            node_key=node_key,
            lease_token=lease["lease_token"],
            body={
                "fencing_token": lease["fencing_token"],
                "extend_secs": args.extend_secs,
                **({"progress_note": args.note} if args.note else {}),
            },
        )
        if status != 200:
            sys.stderr.write(json.dumps({"error": "heartbeat_failed", "status": status, "detail": resp}) + "\n")
            return 1
        if "lease_expires_at" in resp:
            lease["lease_expires_at"] = resp["lease_expires_at"]
            store.write_atomic(state)
        print(json.dumps(redact_for_stdout(resp), ensure_ascii=False))
        return 0
    finally:
        store.close()


def cmd_complete(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, state_dir = get_config()
    if args.result_file:
        result_obj = json.loads(Path(args.result_file).read_text(encoding="utf-8"))
    else:
        result_obj = json.loads(args.result_json)

    store = CheckpointStore(state_dir, node_id)
    try:
        state = store.read()
        lease = state.get("active_lease")
        if not lease:
            sys.stderr.write("No active_lease in checkpoint\n")
            return 1

        payload = {
            "fencing_token": lease["fencing_token"],
            "actual_token_used": args.tokens,
            "result": result_obj,
        }
        state["pending_submission"] = {
            "type": "complete",
            "task_id": lease["task_id"],
            "lease_token": lease["lease_token"],
            "payload": payload,
        }
        store.write_atomic(state)

        status, resp = http_json(
            "POST",
            f"{api_url}/v1/tasks/{lease['task_id']}/complete",
            node_key=node_key,
            lease_token=lease["lease_token"],
            body=payload,
        )
        if status == 200:
            store.write_atomic({})
            print(json.dumps(redact_for_stdout(resp), ensure_ascii=False))
            return 0
        sys.stderr.write(json.dumps({"error": "complete_failed", "status": status, "detail": resp}) + "\n")
        return 1
    finally:
        store.close()


def cmd_fail(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, state_dir = get_config()
    store = CheckpointStore(state_dir, node_id)
    try:
        state = store.read()
        lease = state.get("active_lease")
        if not lease:
            sys.stderr.write("No active_lease in checkpoint\n")
            return 1

        payload = {
            "fencing_token": lease["fencing_token"],
            "reason": args.reason,
            "quota_cooldown": args.quota_cooldown,
            "cooldown_secs": args.cooldown_secs,
            "actual_token_used": args.tokens,
        }
        state["pending_submission"] = {
            "type": "fail",
            "task_id": lease["task_id"],
            "lease_token": lease["lease_token"],
            "payload": payload,
        }
        store.write_atomic(state)

        status, resp = http_json(
            "POST",
            f"{api_url}/v1/tasks/{lease['task_id']}/fail",
            node_key=node_key,
            lease_token=lease["lease_token"],
            body=payload,
        )
        if status == 200:
            store.write_atomic({})
            print(json.dumps(redact_for_stdout(resp), ensure_ascii=False))
            return 0
        sys.stderr.write(json.dumps({"error": "fail_failed", "status": status, "detail": resp}) + "\n")
        return 1
    finally:
        store.close()


def cmd_upload_artifact(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, _ = get_config()
    h_status, health = http_json("GET", f"{api_url}/v1/health")
    if h_status != 200:
        sys.stderr.write(f"Health check failed: HTTP {h_status}\n")
        return 1
    caps = health.get("capabilities", {})
    allowed_mimes = set(caps.get("allowed_artifact_mimes", []))
    max_bytes = int(caps.get("max_artifact_bytes", 2097152))

    raw_bytes = Path(args.file).read_bytes()
    if len(raw_bytes) > max_bytes:
        sys.stderr.write(
            f"Artifact exceeds server max_artifact_bytes ({len(raw_bytes)} > {max_bytes})\n"
        )
        return 1
    if allowed_mimes and args.mime_type not in allowed_mimes:
        sys.stderr.write(
            f"MIME type {args.mime_type} not in allowed_artifact_mimes: {sorted(allowed_mimes)}\n"
        )
        return 1

    b64 = base64.b64encode(raw_bytes).decode("ascii")
    status, resp = http_json(
        "POST",
        f"{api_url}/v1/artifacts",
        node_key=node_key,
        body={
            "project_id": args.project_id,
            "task_id": args.task_id,
            "kind": args.kind,
            "title": args.title,
            "version": args.version,
            "mime_type": args.mime_type,
            "content_base64": b64,
            "summary": args.summary,
        },
    )
    if status != 201:
        sys.stderr.write(json.dumps({"error": "upload_failed", "status": status, "detail": resp}) + "\n")
        return 1
    print(json.dumps(resp, ensure_ascii=False))
    return 0


def cmd_memory_search(args: argparse.Namespace) -> int:
    api_url, _, node_key, _ = get_config()
    body: Dict[str, Any] = {
        "project_id": args.project_id,
        "query": args.query,
        "include_shared_skill": not args.no_shared_skill,
        "top_k": args.top_k,
        "detail_level": args.detail_level,
    }
    if args.workstream:
        body["workstream"] = args.workstream
    status, resp = http_json(
        "POST", f"{api_url}/v1/memory/search", node_key=node_key, body=body
    )
    if status != 200:
        sys.stderr.write(json.dumps({"error": "memory_search_failed", "status": status, "detail": resp}) + "\n")
        return 1
    print(json.dumps(resp, ensure_ascii=False))
    return 0


def cmd_memory_propose(args: argparse.Namespace) -> int:
    api_url, _, node_key, _ = get_config()
    content = (
        Path(args.content_file).read_text(encoding="utf-8")
        if args.content_file
        else args.content
    )
    body: Dict[str, Any] = {
        "project_id": None if args.scope == "shared_skill" else args.project_id,
        "workstream": args.workstream,
        "scope": args.scope,
        "memory_type": args.memory_type,
        "title": args.title,
        "summary_compact": args.summary,
        "content": content,
        "source_task_id": args.source_task_id,
        "confidence": args.confidence,
    }
    status, resp = http_json(
        "POST", f"{api_url}/v1/memory/propose", node_key=node_key, body=body
    )
    if status != 201:
        sys.stderr.write(json.dumps({"error": "memory_propose_failed", "status": status, "detail": resp}) + "\n")
        return 1
    print(json.dumps(resp, ensure_ascii=False))
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    _, node_id, _, state_dir = get_config()
    store = CheckpointStore(state_dir, node_id)
    try:
        state = store.read()
        print(json.dumps(redact_for_stdout(state), ensure_ascii=False))
        return 0
    finally:
        store.close()


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description="MuseHub Node Helper v5.5.5")
    sub = p.add_subparsers(dest="command", required=True)

    clm = sub.add_parser("claim", help="Reconcile pending submission and claim next task")
    clm.add_argument("--on-task-cmd", default=None, help="Optional shell command to invoke with task JSON on stdin when HTTP 200")

    nhb = sub.add_parser("node-heartbeat", help="Send node liveness heartbeat without claiming tasks")
    nhb.add_argument("--quota-state", choices=["ok", "low", "cooldown"])
    hb = sub.add_parser("heartbeat", help="Extend active task lease")
    hb.add_argument("--extend-secs", type=int, default=900)
    hb.add_argument("--note", default=None)

    comp = sub.add_parser("complete", help="Complete active task")
    g = comp.add_mutually_exclusive_group(required=True)
    g.add_argument("--result-json")
    g.add_argument("--result-file")
    comp.add_argument("--tokens", type=int, default=0)

    fl = sub.add_parser("fail", help="Fail active task")
    fl.add_argument("--reason", required=True)
    fl.add_argument("--quota-cooldown", action="store_true")
    fl.add_argument("--cooldown-secs", type=int, default=300)
    fl.add_argument("--tokens", type=int, default=0)

    up = sub.add_parser("upload-artifact", help="Upload artifact respecting /v1/health capabilities")
    up.add_argument("--project-id", required=True)
    up.add_argument("--task-id", required=True)
    up.add_argument("--file", required=True)
    up.add_argument("--kind", default="report")
    up.add_argument("--title", required=True)
    up.add_argument("--version", type=int, default=1)
    up.add_argument("--mime-type", required=True)
    up.add_argument("--summary", required=True)

    ms = sub.add_parser("memory-search", help="Search Global Vector Memory")
    ms.add_argument("--project-id", required=True)
    ms.add_argument("--query", required=True)
    ms.add_argument("--workstream", default=None)
    ms.add_argument("--top-k", type=int, default=5)
    ms.add_argument("--detail-level", choices=["compact", "full"], default="compact")
    ms.add_argument("--no-shared-skill", action="store_true")

    mp = sub.add_parser("memory-propose", help="Propose candidate memory")
    mp.add_argument("--project-id", default=None)
    mp.add_argument("--workstream", required=True)
    mp.add_argument("--scope", choices=["project", "shared_skill"], default="project")
    mp.add_argument("--memory-type", default="lesson_learned")
    mp.add_argument("--title", required=True)
    mp.add_argument("--summary", required=True)
    cg = mp.add_mutually_exclusive_group(required=True)
    cg.add_argument("--content")
    cg.add_argument("--content-file")
    mp.add_argument("--source-task-id", required=True)
    mp.add_argument("--confidence", type=float, default=0.8)

    sub.add_parser("status", help="Inspect redacted local checkpoint")
    return p


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    dispatch = {
        "claim": cmd_claim,
        "node-heartbeat": cmd_node_heartbeat,
        "heartbeat": cmd_heartbeat,
        "complete": cmd_complete,
        "fail": cmd_fail,
        "upload-artifact": cmd_upload_artifact,
        "memory-search": cmd_memory_search,
        "memory-propose": cmd_memory_propose,
        "status": cmd_status,
    }
    try:
        return dispatch[args.command](args)
    except CorruptCheckpointError as exc:
        sys.stderr.write(f"CORRUPT_CHECKPOINT: {exc}\n")
        return 2


if __name__ == "__main__":
    sys.exit(main())
