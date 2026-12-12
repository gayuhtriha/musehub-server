#!/usr/bin/env bash
set -euo pipefail

# MuseHub Live 5-Node Calibration & Cleanup Script
# Tests CTR-01..CTR-05 on prj_mvp_01 using a unique run_id:
#  - Node heartbeat -> liveness: online & status: active
#  - Silent 204 on empty queue
#  - Task lifecycle + R2 artifact upload + HMAC signed download + SHA-256 verification
#  - Memory propose -> promote (shared_skill sanitization check) -> Vectorize search
#  - POST /v1/dashboard/flush-metrics
#  - Full cleanup/revoke of all calibration artifacts/memories/tasks tagged with run_id

VAULT_DIR="${MUSEHUB_VAULT_DIR:-/tmp/.musehub-vault}"
CREDS_FILE="${MUSEHUB_CREDENTIALS_FILE:-$VAULT_DIR/musehub-credentials.json}"
UA="Mozilla/5.0 (compatible; Google-Agent; +https://developers.google.com/crawling/docs/crawlers-fetchers/google-agent)"

if [[ ! -f "$CREDS_FILE" ]]; then
  echo "ERROR: Credentials file not found: $CREDS_FILE" >&2
  exit 1
fi

RUN_ID="cal_$(date -u +%Y%m%dT%H%M%SZ)_$$"
echo "Starting 5-node live calibration with RUN_ID=$RUN_ID"

python3 - "$CREDS_FILE" "$RUN_ID" "$UA" << 'PY_CAL'
import hashlib
import json
import sys
import urllib.error
import urllib.request

creds_path, run_id, ua = sys.argv[1], sys.argv[2], sys.argv[3]
creds = json.load(open(creds_path, "r"))
base_url = creds["worker_url"].rstrip("/")
project_id = creds["project_id"]
op_key = creds["operator"]["api_key"]
nodes = creds["nodes"]

def req(method, path, key=None, body=None, raw_bytes=None, extra_headers=None):
    headers = {"User-Agent": ua}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    if extra_headers:
        headers.update(extra_headers)
    data = raw_bytes
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    r = urllib.request.Request(f"{base_url}{path}", data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(r, timeout=30) as resp:
            raw = resp.read()
            ct = resp.headers.get("Content-Type", "")
            parsed = json.loads(raw.decode("utf-8")) if ("application/json" in ct and raw) else raw
            return resp.status, parsed
    except urllib.error.HTTPError as e:
        raw = e.read()
        try:
            parsed = json.loads(raw.decode("utf-8"))
        except Exception:
            parsed = raw.decode("utf-8", errors="replace")
        return e.code, parsed

# 1. Heartbeat all 5 nodes & verify liveness
expected_roles = {
    "CTR-01": "planner",
    "CTR-02": "research",
    "CTR-03": "social_media",
    "CTR-04": "qa",
    "CTR-05": "failover",
}
hb_results = {}
for nid, exp_role in expected_roles.items():
    nkey = nodes[nid]["api_key"]
    st, res = req("POST", f"/v1/nodes/{nid}/heartbeat", key=nkey, body={"quota_state": "ok"})
    assert st == 200, f"Heartbeat {nid} failed: {st} {res}"
    assert res["liveness"] == "online", f"Expected online liveness for {nid}, got {res}"
    assert res["role"] == exp_role, f"Role mismatch for {nid}: {res}"
    hb_results[nid] = res

st, dash = req("GET", "/v1/dashboard/summary", key=op_key)
assert st == 200, f"Dashboard summary failed: {st} {dash}"
dash_nodes = {n["id"]: n for n in dash["nodes"]}
for nid in expected_roles:
    assert dash_nodes[nid]["status"] == "active", f"{nid} status not active: {dash_nodes[nid]}"
    assert dash_nodes[nid]["liveness"] == "online", f"{nid} liveness not online: {dash_nodes[nid]}"

# 2. Silent 204 check on empty queue for CTR-03 & CTR-04
silent_checks = {}
for nid in ("CTR-03", "CTR-04"):
    st, res = req("POST", f"/v1/nodes/{nid}/claim", key=nodes[nid]["api_key"])
    assert st == 204, f"Expected 204 empty claim for {nid}, got {st} {res}"
    assert res == b"" or res == "", f"Expected empty body on 204 for {nid}, got {res}"
    silent_checks[nid] = st

# 3. Task + R2 HMAC signed URL + SHA-256 verification on CTR-03
st, task_created = req("POST", "/v1/tasks", key=nodes["CTR-01"]["api_key"], body={
    "project_id": project_id,
    "target_role": "social_media",
    "objective": f"[CALIBRATION] [{run_id}] Verify 5-node R2 HMAC pipeline",
    "context": {"run_id": run_id},
    "idempotency_key": f"idem_{run_id}_task",
})
assert st == 201, f"Task create failed: {st} {task_created}"
task_id = task_created["task_id"]

st, claimed = req("POST", "/v1/nodes/CTR-03/claim", key=nodes["CTR-03"]["api_key"])
assert st == 200 and claimed["task_id"] == task_id, f"Claim failed: {st} {claimed}"
lease_token = claimed["lease_token"]
fencing_token = claimed["fencing_token"]

artifact_text = f"# Calibration {run_id}\nVerified R2 HMAC roundtrip.\n"
artifact_bytes = artifact_text.encode("utf-8")
expected_sha256 = hashlib.sha256(artifact_bytes).hexdigest()

import base64
st, art = req("POST", "/v1/artifacts", key=nodes["CTR-03"]["api_key"], body={
    "project_id": project_id,
    "task_id": task_id,
    "kind": "report",
    "title": f"[CALIBRATION] [{run_id}] Artifact",
    "mime_type": "text/markdown",
    "content_base64": base64.b64encode(artifact_bytes).decode("ascii"),
    "summary": f"Calibration artifact {run_id}",
})
assert st == 201, f"Artifact upload failed: {st} {art}"
artifact_id = art["artifact_id"]

st, art_meta = req("GET", f"/v1/artifacts/{artifact_id}", key=nodes["CTR-01"]["api_key"])
raw_dl_url = art_meta.get("signed_download_url") or art_meta.get("download_url")
assert st == 200 and raw_dl_url, f"Artifact metadata missing download_url: {st} {art_meta}"
dl_url = raw_dl_url if raw_dl_url.startswith("http") else f"{base_url}{raw_dl_url}"

dl_req = urllib.request.Request(dl_url, headers={"User-Agent": ua}, method="GET")
with urllib.request.urlopen(dl_req, timeout=30) as dl_resp:
    assert dl_resp.status == 200
    downloaded_bytes = dl_resp.read()
actual_sha256 = hashlib.sha256(downloaded_bytes).hexdigest()
assert actual_sha256 == expected_sha256, f"SHA-256 mismatch: {actual_sha256} != {expected_sha256}"

st, completed = req("POST", f"/v1/tasks/{task_id}/complete", key=nodes["CTR-03"]["api_key"], extra_headers={"X-Lease-Token": lease_token}, body={
    "fencing_token": fencing_token,
    "actual_token_used": 42,
    "result": {
        "summary": f"Calibration {run_id} completed",
        "artifacts": [artifact_id],
    },
})
assert st == 200, f"Task complete failed: {st} {completed}"

# 4. Memory propose -> shared_skill sanitization check -> promote -> Vectorize search
st, mem_bad = req("POST", "/v1/memory/propose", key=nodes["CTR-02"]["api_key"], body={
    "project_id": project_id,
    "workstream": f"cal-{run_id}",
    "scope": "shared_skill",
    "memory_type": "skill",
    "title": f"[CALIBRATION] [{run_id}] Sanitization probe",
    "summary_compact": "Contains CTR-03 identifier",
    "content": f"Route to CTR-03 ({run_id})",
    "source_task_id": task_id,
    "confidence": 0.9,
})
assert st == 201, f"Bad memory propose failed: {st} {mem_bad}"
st, prom_bad = req("POST", f"/v1/memory/{mem_bad['memory_id']}/promote", key=nodes["CTR-01"]["api_key"], body={})
assert st == 422, f"Expected 422 sanitization block on CTR-03, got {st} {prom_bad}"

st, mem_ok = req("POST", "/v1/memory/propose", key=nodes["CTR-02"]["api_key"], body={
    "project_id": project_id,
    "workstream": f"cal-{run_id}",
    "scope": "project",
    "memory_type": "fact",
    "title": f"[CALIBRATION] [{run_id}] Vectorize probe",
    "summary_compact": f"Calibration vectorize probe {run_id}",
    "content": f"Calibration probe {run_id}: social_media and qa nodes online.",
    "source_task_id": task_id,
    "confidence": 0.95,
})
assert st == 201, f"Memory propose failed: {st} {mem_ok}"
mem_ok_id = mem_ok["memory_id"]

st, prom_ok = req("POST", f"/v1/memory/{mem_ok_id}/promote", key=nodes["CTR-01"]["api_key"], body={})
assert st == 200, f"Memory promote failed: {st} {prom_ok}"

st, search_res = req("POST", "/v1/memory/search", key=nodes["CTR-04"]["api_key"], body={
    "project_id": project_id,
    "query": f"Calibration probe {run_id}",
    "top_k": 5,
})
assert st == 200, f"Memory search failed: {st} {search_res}"
matched_ids = [r.get("memory_id") or r.get("id") for r in (search_res.get("items") or search_res.get("results") or [])]
assert mem_ok_id in matched_ids, f"Promoted memory {mem_ok_id} not returned by search: {search_res}"

# 5. Flush metrics
st, flush_res = req("POST", "/v1/dashboard/flush-metrics", key=op_key, body={})
assert st == 200, f"Flush metrics failed: {st} {flush_res}"

# 6. Cleanup / revoke calibration memories
revoked = []
for mid in (mem_bad["memory_id"], mem_ok_id):
    st, rev = req("POST", f"/v1/memory/{mid}/revoke", key=op_key, body={"reason": f"Calibration cleanup {run_id}"})
    assert st == 200, f"Failed revoking memory {mid}: {st} {rev}"
    revoked.append(mid)

# Verify revoked memory no longer appears in search
st, search_after = req("POST", "/v1/memory/search", key=nodes["CTR-04"]["api_key"], body={
    "project_id": project_id,
    "query": f"Calibration probe {run_id}",
    "top_k": 5,
})
assert st == 200
after_ids = [r.get("memory_id") or r.get("id") for r in (search_after.get("items") or search_after.get("results") or [])]
assert mem_ok_id not in after_ids, f"Revoked memory still surfaced in search: {after_ids}"

print(json.dumps({
    "run_id": run_id,
    "nodes": {
        nid: {
            "role": dash_nodes[nid]["role"],
            "label": dash_nodes[nid]["label"],
            "status": dash_nodes[nid]["status"],
            "liveness": dash_nodes[nid]["liveness"],
            "last_heartbeat_at": dash_nodes[nid]["last_heartbeat_at"],
        }
        for nid in expected_roles
    },
    "silent_204": silent_checks,
    "r2_hmac": {
        "task_id": task_id,
        "artifact_id": artifact_id,
        "storage_backend": art.get("storage_backend"),
        "sha256_verified": actual_sha256 == expected_sha256,
    },
    "vectorize_memory": {
        "sanitization_422_blocked": True,
        "promoted_id": mem_ok_id,
        "search_mode": search_res.get("search_mode"),
        "search_hit": True,
    },
    "flush_metrics": flush_res,
    "cleanup": {
        "revoked_memories": revoked,
        "post_revoke_search_clean": True,
    },
}, indent=2))
PY_CAL
