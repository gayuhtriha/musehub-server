#!/usr/bin/env python3
"""
MuseHub Node Helper (Control Plane v5.5.5 + Global Vector Memory v1.2)
Pure Python 3 standard-library client for MuseHub worker nodes.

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
import hashlib
import json
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional, Tuple

USER_AGENT = (
    "Mozilla/5.0 (compatible; Google-Agent; "
    "+https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"
)
HELPER_VERSION = "5.7.0"
REDACTED = "[REDACTED_IN_CHECKPOINT]"
CONNECTOR_AUTH_MARKER = "__MUSEHUB_CUSTOM_CONNECTOR__"


def get_self_sha256() -> str:
    h = hashlib.sha256()
    with open(Path(__file__).resolve(), "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def lease_still_mine(t_resp: Dict[str, Any], lease: Dict[str, Any], node_id: str) -> bool:
    return (
        t_resp.get("status") in ("accepted", "running")
        and t_resp.get("assigned_node_id") == node_id
        and t_resp.get("fencing_token") == lease.get("fencing_token")
    )


class CorruptCheckpointError(RuntimeError):
    pass


def load_env_file_if_needed(env_path: Optional[str] = None) -> None:
    has_url = os.environ.get("MUSEHUB_API_URL") or os.environ.get("MUSEHUB_SERVER_URL")
    has_auth = (
        os.environ.get("MUSEHUB_NODE_KEY")
        or os.environ.get("MUSEHUB_API_KEY")
        or os.environ.get("MUSEHUB_CONNECTOR_NAME")
    )
    has_id = os.environ.get("MUSEHUB_NODE_ID")
    if has_url and has_auth and has_id:
        return
    default_env = Path.home() / ".musehub" / "node.env"
    if not default_env.is_file():
        default_env = Path("/etc/musehub/node.env")
    p = Path(env_path or os.environ.get("MUSEHUB_ENV_FILE", str(default_env)))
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
    connector_name = os.environ.get("MUSEHUB_CONNECTOR_NAME", "").strip()
    node_key = (
        os.environ.get("MUSEHUB_NODE_KEY") or os.environ.get("MUSEHUB_API_KEY") or ""
    ).strip()
    if connector_name and not node_key:
        node_key = CONNECTOR_AUTH_MARKER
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
            "Missing MUSEHUB_API_URL, MUSEHUB_NODE_ID, or node authentication"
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


def _is_initial_network_timeout(exc: BaseException) -> bool:
    if isinstance(exc, (TimeoutError, socket.timeout)):
        return True
    if isinstance(exc, urllib.error.URLError):
        reason = exc.reason
        if isinstance(reason, (TimeoutError, socket.timeout)):
            return True
        return "timed out" in str(reason).lower()
    return False


def _http_request_bytes(
    method: str,
    url: str,
    node_key: Optional[str] = None,
    body: Optional[Dict[str, Any]] = None,
    lease_token: Optional[str] = None,
    timeout: int = 30,
    accept: str = "application/json",
    retry_on_timeout: bool = True,
) -> Tuple[int, bytes, Any]:
    """Send one HTTP request with optional initial-timeout retry.

    When retry_on_timeout is true, one retry covers connector egress warm-up
    failures before an HTTP response is received. Callers disable it for
    non-idempotent resource creation, where a read timeout may mean the server
    already processed the first request. HTTP responses, including errors and
    redirects, are never retried. Redirects are refused so authenticated
    headers cannot be carried to another location.
    """
    data_bytes = None
    if body is not None:
        data_bytes = json.dumps(body).encode("utf-8")

    class NoRedirect(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, *args: Any, **kwargs: Any) -> None:
            raise RuntimeError("redirect refused, verify the MuseHub endpoint")

    opener = urllib.request.build_opener(NoRedirect())

    for attempt in range(2):
        headers = {
            "User-Agent": USER_AGENT,
            "Accept": accept,
        }
        if node_key and node_key != CONNECTOR_AUTH_MARKER:
            headers["Authorization"] = f"Bearer {node_key}"
        if lease_token:
            headers["X-Lease-Token"] = lease_token
        if body is not None:
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(
            url, data=data_bytes, headers=headers, method=method
        )
        if node_key == CONNECTOR_AUTH_MARKER:
            connector_name = os.environ.get("MUSEHUB_CONNECTOR_NAME", "").strip()
            if not connector_name:
                raise RuntimeError("Missing MUSEHUB_CONNECTOR_NAME")
            sys.path.insert(0, "/opt/muse/skills/custom-connector-setup/bin")
            from dynamic_credentials import add_surrogate_to_request

            hostname = urllib.parse.urlparse(url).hostname or ""
            add_surrogate_to_request(
                req, connector_name, allowed_hosts=[hostname]
            )

        try:
            with opener.open(req, timeout=timeout) as resp:
                return resp.getcode(), resp.read(), resp.headers
        except urllib.error.HTTPError as err:
            return err.code, err.read(), err.headers
        except (TimeoutError, socket.timeout, urllib.error.URLError) as exc:
            if retry_on_timeout and attempt == 0 and _is_initial_network_timeout(exc):
                time.sleep(1)
                continue
            raise

    raise RuntimeError("unreachable HTTP retry state")


def http_json(
    method: str,
    url: str,
    node_key: Optional[str] = None,
    body: Optional[Dict[str, Any]] = None,
    lease_token: Optional[str] = None,
    timeout: int = 30,
    retry_on_timeout: bool = True,
) -> Tuple[int, Dict[str, Any]]:
    status, raw_bytes, _ = _http_request_bytes(
        method,
        url,
        node_key=node_key,
        body=body,
        lease_token=lease_token,
        timeout=timeout,
        retry_on_timeout=retry_on_timeout,
    )
    raw = raw_bytes.decode("utf-8", errors="replace")
    try:
        parsed = json.loads(raw) if raw.strip() else {}
    except json.JSONDecodeError:
        parsed = {"raw": raw}
    if not isinstance(parsed, dict):
        parsed = {"value": parsed}
    return status, parsed

def _quarantine_pending(
    store: CheckpointStore,
    pending: Dict[str, Any],
    task_id: str,
    status_label: str,
    detail: Any,
) -> None:
    dead_dir = store.state_dir / "dead_submissions"
    dead_dir.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(dead_dir, 0o700)
    except OSError:
        pass
    ts = int(time.time() * 1000)
    safe_task = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in str(task_id))
    q_path = dead_dir / f"{ts}_{safe_task}_{status_label}.json"
    record = {
        "quarantined_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "status": status_label,
        "detail": detail,
        "pending_submission": pending,
    }
    fd, tmp_name = tempfile.mkstemp(dir=str(dead_dir), prefix=f".{q_path.name}.tmp.")
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=2)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, q_path)
        os.chmod(q_path, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise
    sys.stderr.write(
        json.dumps(
            {
                "warning": "pending_submission_quarantined",
                "task_id": task_id,
                "status": status_label,
                "quarantine_file": str(q_path),
            }
        )
        + "\n"
    )
    store.write_atomic({})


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
    status: Optional[int] = None
    resp: Dict[str, Any] = {}
    net_err: Optional[Exception] = None
    try:
        status, resp = http_json(
            "POST", endpoint, node_key=node_key, body=payload, lease_token=lease_token
        )
    except Exception as exc:
        net_err = exc

    if status is not None and 200 <= status < 300:
        store.write_atomic({})
        return {}

    # Permanent 4xx (except 408 timeout and 429 rate limit) or 409 conflict -> quarantine & unblock
    if status is not None and (status == 409 or (400 <= status < 500 and status not in (408, 429))):
        _quarantine_pending(store, pending, task_id, str(status), resp)
        return {}

    # Transient failure (408, 429, 5xx, or network error)
    now_ts = time.time()
    retry_count = int(pending.get("retry_count", 0)) + 1
    first_failed_at = float(pending.get("first_failed_at") or now_ts)
    status_label = str(status) if status is not None else type(net_err).__name__

    if retry_count >= 5 or (now_ts - first_failed_at) > 900.0:
        _quarantine_pending(
            store,
            pending,
            task_id,
            status_label,
            resp if status is not None else str(net_err),
        )
        return {}

    updated_pending = dict(pending)
    updated_pending["retry_count"] = retry_count
    updated_pending["first_failed_at"] = first_failed_at
    updated_state = dict(state)
    updated_state["pending_submission"] = updated_pending
    store.write_atomic(updated_state)

    retry_after = resp.get("retry_after") if isinstance(resp, dict) else None
    if isinstance(retry_after, (int, float)) and retry_after > 0:
        delay = float(retry_after)
    else:
        delay = random.uniform(0.0, 20.0)
    if delay > 0:
        time.sleep(delay)

    if net_err is not None:
        raise RuntimeError(
            f"Failed to reconcile pending_submission ({sub_type} {task_id}): {net_err}"
        ) from net_err
    raise RuntimeError(
        f"Failed to reconcile pending_submission ({sub_type} {task_id}): HTTP {status}"
    )


def cmd_claim(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, state_dir = get_config()
    store = CheckpointStore(state_dir, node_id)
    store_closed = False
    try:
        state = reconcile_pending(store, api_url, node_key)
        active_lease = state.get("active_lease")
        if active_lease:
            lease_task_id = active_lease.get("task_id") if isinstance(active_lease, dict) else None
            if not lease_task_id:
                store.write_atomic({})
                state = {}
            else:
                t_status, t_resp = http_json(
                    "GET", f"{api_url}/v1/tasks/{lease_task_id}", node_key=node_key
                )
                if t_status == 404 or (
                    t_status == 200 and not lease_still_mine(t_resp, active_lease, node_id)
                ):
                    store.write_atomic({})
                    state = {}
                elif t_status == 200:
                    return 0
                else:
                    raise RuntimeError(
                        f"Failed to verify active_lease task status ({lease_task_id}): HTTP {t_status}"
                    )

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
        store.close()
        store_closed = True

        redacted_json = json.dumps(redact_for_stdout(resp), ensure_ascii=False)
        on_task_cmd = getattr(args, "on_task_cmd", None)
        if on_task_cmd:
            safe_tid = "".join(c if c.isalnum() or c in ("-", "_") else "_" for c in str(resp["task_id"]))
            task_workdir = tempfile.mkdtemp(prefix=f"musehub-task-{safe_tid}-")
            try:
                os.chmod(task_workdir, 0o700)
            except OSError:
                pass
            child_env = os.environ.copy()
            child_env["MUSEHUB_TASK_WORKDIR"] = task_workdir
            child_env["TMPDIR"] = task_workdir
            child_env["TEMP"] = task_workdir
            child_env["TMP"] = task_workdir
            child_env["MUSEHUB_TASK_ID"] = str(resp["task_id"])

            timeout_val = getattr(args, "task_timeout", None)
            if timeout_val is None:
                raw_to = (os.environ.get("MUSEHUB_TASK_TIMEOUT_SECS") or "").strip()
                if raw_to:
                    timeout_val = float(raw_to)
            if timeout_val is not None and timeout_val <= 0:
                timeout_val = None

            try:
                proc = subprocess.Popen(
                    on_task_cmd,
                    stdin=subprocess.PIPE,
                    text=True,
                    shell=True,
                    env=child_env,
                    start_new_session=True,
                )
                try:
                    proc.communicate(input=redacted_json, timeout=timeout_val)
                except subprocess.TimeoutExpired:
                    try:
                        pgid = os.getpgid(proc.pid)
                        os.killpg(pgid, signal.SIGTERM)
                        try:
                            proc.wait(timeout=2)
                        except subprocess.TimeoutExpired:
                            os.killpg(pgid, signal.SIGKILL)
                            proc.wait()
                    except ProcessLookupError:
                        pass
                    sys.stderr.write(
                        json.dumps(
                            {
                                "error": "task_cmd_timeout",
                                "task_id": resp["task_id"],
                                "timeout_secs": timeout_val,
                            }
                        )
                        + "\n"
                    )
                    return 124
                return int(proc.returncode or 0)
            finally:
                shutil.rmtree(task_workdir, ignore_errors=True)
        print(redacted_json)
        return 0
    finally:
        if not store_closed:
            store.close()


def _parse_skills_env() -> Optional[list]:
    raw = (os.environ.get("SKILLS_JSON") or os.environ.get("MUSEHUB_NODE_SKILLS") or "").strip()
    if not raw:
        return None
    if raw.startswith("["):
        parsed = json.loads(raw)
        if isinstance(parsed, list):
            return [str(s).strip() for s in parsed if str(s).strip()]
    return [s.strip() for s in raw.split(",") if s.strip()]


def cmd_node_heartbeat(args: argparse.Namespace) -> int:
    api_url, node_id, node_key, _ = get_config()
    body: Dict[str, Any] = {
        "helper_version": HELPER_VERSION,
        "helper_sha256": get_self_sha256(),
    }
    if getattr(args, "quota_state", None):
        body["quota_state"] = args.quota_state
    skills = _parse_skills_env()
    if skills is not None:
        body["skills"] = skills
    caps_raw = (os.environ.get("CAPABILITIES_JSON") or "").strip()
    if caps_raw:
        caps = json.loads(caps_raw)
        if isinstance(caps, dict):
            body["capabilities"] = caps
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
                **({"phase": args.phase} if getattr(args, "phase", None) else {}),
                **({"progress_pct": args.progress_pct} if getattr(args, "progress_pct", None) is not None else {}),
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
        retry_on_timeout=False,
    )
    if status != 201:
        sys.stderr.write(json.dumps({"error": "upload_failed", "status": status, "detail": resp}) + "\n")
        return 1
    print(json.dumps(resp, ensure_ascii=False))
    return 0



def cmd_download_artifact(args: argparse.Namespace) -> int:
    api_url, _, node_key, _ = get_config()
    download_url = args.download_url
    metadata: Dict[str, Any] = {}

    if args.artifact_id:
        artifact_id = urllib.parse.quote(args.artifact_id, safe="")
        status, metadata = http_json(
            "GET", f"{api_url}/v1/artifacts/{artifact_id}", node_key=node_key
        )
        if status != 200:
            sys.stderr.write(
                json.dumps(
                    {"error": "artifact_metadata_failed", "status": status, "detail": metadata}
                )
                + "\n"
            )
            return 1
        nested = metadata.get("artifact") if isinstance(metadata.get("artifact"), dict) else {}
        download_url = (
            download_url
            or metadata.get("download_url")
            or metadata.get("signed_download_url")
            or nested.get("download_url")
            or nested.get("signed_download_url")
        )
        if nested:
            metadata = {**nested, **metadata}

    if not download_url:
        sys.stderr.write(
            "Artifact metadata did not include download_url or signed_download_url\n"
        )
        return 1

    expected_sha256 = (
        args.expected_sha256
        or metadata.get("sha256")
        or metadata.get("content_sha256")
        or metadata.get("checksum_sha256")
        or ""
    ).strip().lower()
    if getattr(args, "require_sha256", False) and not expected_sha256:
        sys.stderr.write(
            "Refusing artifact download without an expected SHA-256 from CLI or metadata\n"
        )
        return 1

    resolved_url = urllib.parse.urljoin(api_url.rstrip("/") + "/", download_url)
    api_host = (urllib.parse.urlparse(api_url).hostname or "").lower()
    download_host = (urllib.parse.urlparse(resolved_url).hostname or "").lower()
    if urllib.parse.urlparse(resolved_url).scheme != "https" or download_host != api_host:
        sys.stderr.write("Refusing artifact download outside the configured MuseHub HTTPS host\n")
        return 1

    status, raw_bytes, _ = _http_request_bytes(
        "GET",
        resolved_url,
        node_key=node_key,
        accept="*/*",
    )
    if status != 200:
        detail = raw_bytes.decode("utf-8", errors="replace")[:1000]
        sys.stderr.write(
            json.dumps(
                {"error": "artifact_download_failed", "status": status, "detail": detail}
            )
            + "\n"
        )
        return 1

    actual_sha256 = hashlib.sha256(raw_bytes).hexdigest()
    if expected_sha256 and actual_sha256 != expected_sha256:
        sys.stderr.write(
            json.dumps(
                {
                    "error": "artifact_sha256_mismatch",
                    "expected_sha256": expected_sha256,
                    "actual_sha256": actual_sha256,
                }
            )
            + "\n"
        )
        return 1

    output_path = Path(args.output).expanduser()
    output_path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(output_path.parent), prefix=f".{output_path.name}.tmp."
    )
    try:
        os.chmod(tmp_name, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(raw_bytes)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_name, output_path)
        os.chmod(output_path, 0o600)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise

    print(
        json.dumps(
            {
                "artifact_id": args.artifact_id,
                "output": str(output_path),
                "size_bytes": len(raw_bytes),
                "sha256": actual_sha256,
                "sha256_verified": bool(expected_sha256),
            },
            ensure_ascii=False,
        )
    )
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
        "POST",
        f"{api_url}/v1/memory/propose",
        node_key=node_key,
        body=body,
        retry_on_timeout=False,
    )
    if status != 201:
        sys.stderr.write(json.dumps({"error": "memory_propose_failed", "status": status, "detail": resp}) + "\n")
        return 1
    print(json.dumps(resp, ensure_ascii=False))
    return 0



def cmd_api(args: argparse.Namespace) -> int:
    """Call a MuseHub API path with the configured node authentication.

    Only a path on the configured MuseHub host is accepted. The request uses
    the same surrogate authentication and redirect refusal as every other
    helper request. GET retries an initial network timeout once; mutations do
    not unless --retry-timeout is explicitly supplied.
    """
    api_url, _, node_key, _ = get_config()
    method = args.method.upper()
    path = args.path.strip()

    if (
        not path.startswith("/")
        or path.startswith("//")
        or "\\" in path
        or any(ord(ch) <= 32 for ch in path)
    ):
        sys.stderr.write("API path must be an absolute path on the configured MuseHub host\n")
        return 2

    parsed_path = urllib.parse.urlsplit(path)
    if parsed_path.scheme or parsed_path.netloc:
        sys.stderr.write("API path must not include a scheme or host\n")
        return 2
    query_keys = {
        key.lower()
        for key, _ in urllib.parse.parse_qsl(parsed_path.query, keep_blank_values=True)
    }
    if query_keys.intersection({"lease_token", "api_key", "token", "authorization"}):
        sys.stderr.write("Refusing to send a credential in the API query string\n")
        return 2

    payload: Optional[Dict[str, Any]] = None
    if args.json is not None or args.json_file is not None:
        raw_payload = (
            Path(args.json_file).read_text(encoding="utf-8")
            if args.json_file is not None
            else args.json
        )
        try:
            parsed_payload = json.loads(raw_payload)
        except json.JSONDecodeError as exc:
            sys.stderr.write(f"Invalid JSON payload: {exc}\n")
            return 2
        if not isinstance(parsed_payload, dict):
            sys.stderr.write("JSON payload must be an object\n")
            return 2
        payload = parsed_payload

    resolved_url = urllib.parse.urljoin(api_url.rstrip("/") + "/", path.lstrip("/"))
    api_host = (urllib.parse.urlparse(api_url).hostname or "").lower()
    resolved_host = (urllib.parse.urlparse(resolved_url).hostname or "").lower()
    if (
        urllib.parse.urlparse(resolved_url).scheme != "https"
        or resolved_host != api_host
    ):
        sys.stderr.write("Refusing API request outside the configured MuseHub HTTPS host\n")
        return 2

    status, resp = http_json(
        method,
        resolved_url,
        node_key=node_key,
        body=payload,
        retry_on_timeout=(method == "GET" or getattr(args, "retry_timeout", False)),
    )
    if 200 <= status < 300:
        print(json.dumps(redact_for_stdout(resp), ensure_ascii=False))
        return 0
    sys.stderr.write(
        json.dumps(
            {"error": "api_request_failed", "status": status, "detail": resp},
            ensure_ascii=False,
        )
        + "\n"
    )
    return 1

def cmd_batch_status(args: argparse.Namespace) -> int:
    api_url, _node_id, node_key, _state_dir = get_config()
    task_ids = [t.strip() for t in args.task_ids.split(",") if t.strip()]
    if not task_ids:
        sys.stderr.write("At least one task_id is required\n")
        return 1
    body: dict[str, Any] = {
        "task_ids": task_ids,
        "include_artifacts": bool(args.include_artifacts),
    }
    if args.run_id:
        body["run_id"] = args.run_id
    status, resp = http_json("POST", f"{api_url}/v1/tasks/batch-status", node_key=node_key, body=body)
    if status != 200:
        sys.stderr.write(json.dumps({"error": "batch_status_failed", "status": status, "detail": resp}) + "\n")
        return 1
    print(json.dumps(redact_for_stdout(resp), ensure_ascii=False))
    return 0


def cmd_validate_caption(args: argparse.Namespace) -> int:
    text = Path(args.file).read_text(encoding="utf-8") if args.file else (args.text or "")
    words = [w for w in text.strip().split() if w]
    count = len(words)
    ok = count <= args.max_words
    out = {
        "valid": ok,
        "word_count": count,
        "max_words": args.max_words,
        "overflow_words": max(0, count - args.max_words),
    }
    print(json.dumps(out, ensure_ascii=False))
    return 0 if ok else 2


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
    hb.add_argument("--phase", default=None, help="Optional async phase e.g. rendering, uploading")
    hb.add_argument("--progress-pct", type=int, default=None, help="Optional progress percentage 0-100")

    bs = sub.add_parser("batch-status", help="Fetch batch status for multiple task IDs")
    bs.add_argument("--task-ids", required=True, help="Comma-separated task IDs")
    bs.add_argument("--run-id", default=None, help="Optional run_id filter")
    bs.add_argument("--include-artifacts", action="store_true")

    vc = sub.add_parser("validate-caption", help="Guardrail check for caption word count (default <= 120 words)")
    vc_g = vc.add_mutually_exclusive_group(required=True)
    vc_g.add_argument("--text")
    vc_g.add_argument("--file")
    vc.add_argument("--max-words", type=int, default=120)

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

    dl = sub.add_parser("download-artifact", help="Download artifact and verify SHA-256")
    dl_source = dl.add_mutually_exclusive_group(required=True)
    dl_source.add_argument("--artifact-id")
    dl_source.add_argument("--download-url")
    dl.add_argument("--output", required=True)
    dl.add_argument("--expected-sha256")
    dl.add_argument(
        "--require-sha256",
        action="store_true",
        help="Refuse download when neither CLI nor metadata provides SHA-256",
    )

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

    api = sub.add_parser("api", help="Call a MuseHub API path with node authentication")
    api.add_argument("method", choices=["GET", "POST", "PUT", "PATCH", "DELETE"])
    api.add_argument("path", help="Absolute API path, for example /v1/tasks")
    api_payload = api.add_mutually_exclusive_group()
    api_payload.add_argument("--json", help="JSON object payload")
    api_payload.add_argument("--json-file", help="Path to a JSON object payload file")
    api.add_argument(
        "--retry-timeout",
        action="store_true",
        help="Retry a mutation once after an initial network timeout",
    )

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
        "download-artifact": cmd_download_artifact,
        "memory-search": cmd_memory_search,
        "memory-propose": cmd_memory_propose,
        "api": cmd_api,
        "batch-status": cmd_batch_status,
        "validate-caption": cmd_validate_caption,
        "status": cmd_status,
    }
    try:
        return dispatch[args.command](args)
    except CorruptCheckpointError as exc:
        sys.stderr.write(f"CORRUPT_CHECKPOINT: {exc}\n")
        return 2


if __name__ == "__main__":
    sys.exit(main())
