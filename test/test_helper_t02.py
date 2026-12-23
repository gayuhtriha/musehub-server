import contextlib
import http.server
import io
import json
import os
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest.mock import patch

HELPER_DIR = Path(__file__).resolve().parent.parent / "clients" / "node-helper"
if str(HELPER_DIR) not in sys.path:
    sys.path.insert(0, str(HELPER_DIR))

import musehub_helper  # noqa: E402


class _MockT02Handler(http.server.BaseHTTPRequestHandler):
    state = {}

    def log_message(self, format, *args):  # noqa: A002
        return

    def _read_json(self):
        length = int(self.headers.get("Content-Length") or 0)
        raw = self.rfile.read(length) if length > 0 else b""
        return json.loads(raw.decode("utf-8")) if raw else {}

    def _send_json(self, code, obj, extra_headers=None):
        body = json.dumps(obj).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.state.setdefault("requests", []).append(
            {
                "method": "GET",
                "path": self.path,
                "if_none_match": self.headers.get("If-None-Match"),
                "auth": self.headers.get("Authorization"),
            }
        )
        if self.path.startswith("/v1/wake/"):
            current_etag = self.state.get("wake_etag", '"wake-node-CTR-02-1"')
            if self.headers.get("If-None-Match") == current_etag:
                self.send_response(304)
                self.send_header("ETag", current_etag)
                self.end_headers()
                return
            self._send_json(
                200,
                {
                    "node_id": "CTR-02",
                    "epoch": self.state.get("wake_epoch", 1),
                    "updated_at": "2026-12-23T10:00:00Z",
                    "last_kind": "ASSIGN",
                    "pending_count": 1,
                    "resolved_as": "node",
                },
                extra_headers={"ETag": current_etag},
            )
            return

        if self.path.startswith("/v1/node-messages/inbox"):
            self._send_json(
                200,
                {"items": [{"id": "nmsg_1", "kind": "ASSIGN"}], "next_cursor": None, "pending_count": 1},
            )
            return

        self._send_json(404, {"error": "NOT_FOUND"})

    def do_POST(self):
        body = self._read_json()
        self.state.setdefault("requests", []).append(
            {"method": "POST", "path": self.path, "body": body}
        )
        if self.path == "/v1/node-messages":
            mode = self.state.get("msg_send_mode", "created")
            if mode == "replay":
                self._send_json(200, {"message": {"id": "nmsg_r1"}, "idempotent_replay": True})
            elif mode == "secret":
                self._send_json(422, {"error": "SECRET_DETECTED", "field": "summary"})
            else:
                self._send_json(
                    201,
                    {"message": {"id": "nmsg_c1", "kind": body.get("kind")}, "wake": {"bumped": True}},
                )
            return

        if self.path.endswith("/ack"):
            self._send_json(200, {"message": {"id": "nmsg_1", "state": "acked"}, "already_acked": False})
            return

        if self.path.endswith("/revoke"):
            self._send_json(200, {"message": {"id": "nmsg_1", "state": "revoked"}})
            return

        self._send_json(404, {"error": "NOT_FOUND"})


class HelperT02Test(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)
        _MockT02Handler.state = {"requests": [], "wake_etag": '"wake-node-CTR-02-1"', "wake_epoch": 1}
        self.server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _MockT02Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.base_env = {
            "MUSEHUB_API_URL": f"http://127.0.0.1:{self.port}",
            "MUSEHUB_NODE_ID": "CTR-02",
            "MUSEHUB_NODE_KEY": "mh_node_test_key_0001",
            "MUSEHUB_STATE_DIR": str(self.state_dir),
            "MUSEHUB_ENV_FILE": str(self.state_dir / "nonexistent.env"),
        }

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.tmp.cleanup()

    def _run_cli(self, argv, env_override=None):
        env = dict(self.base_env)
        if env_override:
            for k, v in env_override.items():
                if v is None:
                    env.pop(k, None)
                else:
                    env[k] = v
        out, err = io.StringIO(), io.StringIO()
        with patch.dict(os.environ, env, clear=True), patch.object(sys, "argv", ["musehub_helper.py"] + argv):
            with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
                rc = musehub_helper.main()
        return rc, out.getvalue(), err.getvalue()

    def test_wake_etag_304_silent_and_isolated_from_checkpoint_reset(self):
        rc1, out1, err1 = self._run_cli(["wake", "--wake-mode", "cron", "--origin-surface", "cron-loop"])
        self.assertEqual(rc1, 0, err1)
        data1 = json.loads(out1)
        self.assertEqual(data1["epoch"], 1)
        self.assertEqual(data1["etag"], '"wake-node-CTR-02-1"')

        ckpt = musehub_helper.CheckpointStore(self.state_dir, "CTR-02")
        try:
            ckpt.write_atomic({})
        finally:
            ckpt.close()

        rc2, out2, err2 = self._run_cli(["wake", "--wake-mode", "cron"])
        self.assertEqual(rc2, 0, err2)
        self.assertEqual(out2, "")
        self.assertEqual(_MockT02Handler.state["requests"][-1]["if_none_match"], '"wake-node-CTR-02-1"')

        rc3, out3, _ = self._run_cli(["wake", "--print-on-304"])
        self.assertEqual(rc3, 0)
        self.assertTrue(json.loads(out3)["not_modified"])

        rc4, out4, _ = self._run_cli(["wake", "--no-etag"])
        self.assertEqual(rc4, 0)
        self.assertEqual(json.loads(out4)["epoch"], 1)
        self.assertIsNone(_MockT02Handler.state["requests"][-1]["if_none_match"])

        rc5, out5, err5 = self._run_cli(
            ["wake", "--target", "@operator"],
            env_override={"MUSEHUB_NODE_ID": None, "MUSEHUB_NODE_KEY": None, "MUSEHUB_API_KEY": "mh_op_key"},
        )
        self.assertEqual(rc5, 0, err5)
        self.assertEqual(_MockT02Handler.state["requests"][-1]["path"], "/v1/wake/@operator")

    def test_msg_send_preflight_4kb_utf8_and_replay_and_secret_no_leak(self):
        big_payload = json.dumps({"blob": "\U0001f680" * 1100})
        rc_big, out_big, err_big = self._run_cli(
            [
                "msg-send",
                "--project-id", "prj_1",
                "--to-node", "CTR-01",
                "--kind", "PROGRESS",
                "--summary", "too big",
                "--payload-json", big_payload,
            ]
        )
        self.assertEqual(rc_big, 2)
        self.assertEqual(out_big, "")
        self.assertEqual(json.loads(err_big)["error"], "payload_too_large_local")
        self.assertEqual(len(_MockT02Handler.state["requests"]), 0)

        sha = "a" * 64
        rc_ok, out_ok, err_ok = self._run_cli(
            [
                "msg-send",
                "--project-id", "prj_1",
                "--to-node", "CTR-01",
                "--kind", "ASSIGN",
                "--summary", "Run check",
                "--artifact-ref", f"art_01:{sha}",
            ]
        )
        self.assertEqual(rc_ok, 0, err_ok)
        self.assertEqual(json.loads(out_ok)["message"]["id"], "nmsg_c1")
        sent_body = _MockT02Handler.state["requests"][-1]["body"]
        self.assertRegex(sent_body["idempotency_key"], r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
        self.assertEqual(sent_body["artifact_refs"], [{"artifact_id": "art_01", "sha256": sha}])

        _MockT02Handler.state["msg_send_mode"] = "replay"
        rc_dec, out_dec, err_dec = self._run_cli(
            [
                "msg-send",
                "--project-id", "prj_1",
                "--kind", "DECISION",
                "--reply-to-id", "nmsg_req_1",
                "--decision", "approve",
                "--note", "looks good",
                "--summary", "Approved",
            ]
        )
        self.assertEqual(rc_dec, 0, err_dec)
        self.assertTrue(json.loads(out_dec)["idempotent_replay"])
        dec_body = _MockT02Handler.state["requests"][-1]["body"]
        self.assertEqual(dec_body["payload"], {"decision": "approve", "note": "looks good"})
        self.assertNotIn("to_node", dec_body)

        _MockT02Handler.state["msg_send_mode"] = "secret"
        secret_marker = "sk-proj-SUPERSECRET1234567890"
        rc_sec, _, err_sec = self._run_cli(
            [
                "msg-send",
                "--project-id", "prj_1",
                "--to-node", "CTR-01",
                "--kind", "PROGRESS",
                "--summary", secret_marker,
            ]
        )
        self.assertEqual(rc_sec, 1)
        self.assertNotIn(secret_marker, err_sec)
        self.assertEqual(json.loads(err_sec)["status"], 422)

    def test_msg_inbox_ack_revoke(self):
        rc_i, out_i, err_i = self._run_cli(["msg-inbox", "--state", "pending", "--kind", "ASSIGN", "--limit", "10"])
        self.assertEqual(rc_i, 0, err_i)
        self.assertEqual(len(json.loads(out_i)["items"]), 1)
        self.assertIn("state=pending", _MockT02Handler.state["requests"][-1]["path"])
        self.assertIn("kind=ASSIGN", _MockT02Handler.state["requests"][-1]["path"])
        self.assertIn("limit=10", _MockT02Handler.state["requests"][-1]["path"])

        rc_a, out_a, err_a = self._run_cli(["msg-ack", "--message-id", "nmsg_1"])
        self.assertEqual(rc_a, 0, err_a)
        self.assertEqual(json.loads(out_a)["message"]["state"], "acked")
        self.assertEqual(_MockT02Handler.state["requests"][-1]["body"], {})

        rc_r, out_r, err_r = self._run_cli(["msg-revoke", "--message-id", "nmsg_1", "--reason", "superseded"])
        self.assertEqual(rc_r, 0, err_r)
        self.assertEqual(json.loads(out_r)["message"]["state"], "revoked")
        self.assertEqual(_MockT02Handler.state["requests"][-1]["body"], {"reason": "superseded"})

    def test_strict_claim_validation_mismatch_and_success(self):
        rc_part, _, err_part = self._run_cli(["claim", "--task-id", "tsk_1"])
        self.assertEqual(rc_part, 2)
        self.assertEqual(json.loads(err_part)["error"], "invalid_strict_claim_args")

        rc_bad, _, _ = self._run_cli(["claim", "--task-id", "tsk_1", "--expected-context-hash", "not-a-hash"])
        self.assertEqual(rc_bad, 2)

        calls = []
        valid_hash = "b" * 64

        def fake_mismatch(method, url, **kwargs):
            calls.append((method, url, kwargs))
            return 409, {"error": "CONTEXT_HASH_MISMATCH"}

        with patch.object(musehub_helper, "http_json", side_effect=fake_mismatch):
            rc_mm, out_mm, err_mm = self._run_cli(
                ["claim", "--task-id", "tsk_1", "--expected-context-hash", valid_hash]
            )
        self.assertEqual(rc_mm, 1)
        self.assertEqual(out_mm, "")
        self.assertEqual(json.loads(err_mm)["detail"]["error"], "CONTEXT_HASH_MISMATCH")
        self.assertEqual(calls[0][2]["retry_on_timeout"], False)
        self.assertEqual(
            calls[0][2]["body"],
            {"task_id": "tsk_1", "expected_context_hash": valid_hash},
        )

        def fake_ok(method, url, **kwargs):
            return 200, {
                "task_id": "tsk_1",
                "project_id": "prj_1",
                "role": "research",
                "fencing_token": 7,
                "lease_token": "secret-lease-token",
                "lease_expires_at": "2026-12-31T00:00:00Z",
                "context_hash": valid_hash,
            }

        with patch.object(musehub_helper, "http_json", side_effect=fake_ok):
            rc_ok, out_ok, err_ok = self._run_cli(
                ["claim", "--task-id", "tsk_1", "--expected-context-hash", valid_hash]
            )
        self.assertEqual(rc_ok, 0, err_ok)
        out_obj = json.loads(out_ok)
        self.assertEqual(out_obj["lease_token"], musehub_helper.REDACTED)
        ckpt = json.loads((self.state_dir / "CTR-02.checkpoint.json").read_text(encoding="utf-8"))
        self.assertEqual(ckpt["active_lease"]["context_hash"], valid_hash)


if __name__ == "__main__":
    unittest.main()
