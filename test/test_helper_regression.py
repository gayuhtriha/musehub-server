import argparse
import fcntl
import hashlib
import http.server
import io
import json
import os
import stat
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parent.parent
HELPER_DIR = REPO_ROOT / "clients" / "node-helper"
sys.path.insert(0, str(HELPER_DIR))

import musehub_helper  # noqa: E402


class HelperRegressionTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_probe_a_stale_lease_positive_predicate(self) -> None:
        cases = [
            ("running", "CTR-02", 1, False),
            ("accepted", "CTR-02", 1, False),
            ("queued", None, 1, True),
            ("dead_letter", None, 1, True),
            ("timeout", None, 1, True),
            ("blocked", None, 1, True),
            ("waiting_approval", None, 1, True),
            ("running", "CTR-05", 2, True),
            ("accepted", "CTR-05", 2, True),
            ("running", "CTR-02", 2, True),  # fencing_token mismatch
        ]
        for task_status, assigned_node, fencing, expected_claimed in cases:
            with self.subTest(status=task_status, assigned=assigned_node, fencing=fencing):
                sub_dir = self.state_dir / f"{task_status}_{assigned_node}_{fencing}"
                sub_dir.mkdir(parents=True, exist_ok=True)
                env = {
                    "MUSEHUB_API_URL": "https://x.test",
                    "MUSEHUB_NODE_ID": "CTR-02",
                    "MUSEHUB_NODE_KEY": "k",
                    "MUSEHUB_STATE_DIR": str(sub_dir),
                }
                with patch.dict(os.environ, env):
                    ck = sub_dir / "CTR-02.checkpoint.json"
                    ck.write_text(
                        json.dumps(
                            {
                                "active_lease": {
                                    "task_id": "tsk_old",
                                    "project_id": "p",
                                    "role": "research",
                                    "fencing_token": 1,
                                    "lease_token": "t",
                                    "lease_expires_at": "2026-01-01T00:00:00Z",
                                }
                            }
                        ),
                        encoding="utf-8",
                    )
                    calls = []

                    def fake(method, url, **kw):
                        calls.append((method, url.split("x.test")[1]))
                        if method == "GET":
                            return 200, {
                                "id": "tsk_old",
                                "status": task_status,
                                "assigned_node_id": assigned_node,
                                "fencing_token": fencing,
                            }
                        return 200, {
                            "task_id": "tsk_new",
                            "project_id": "p",
                            "role": "research",
                            "fencing_token": 2,
                            "lease_token": "n",
                            "lease_expires_at": "2026-12-31T00:00:00Z",
                        }

                    buf = io.StringIO()
                    with patch.object(musehub_helper, "http_json", side_effect=fake), patch.object(
                        sys, "stdout", buf
                    ):
                        rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))
                    self.assertEqual(rc, 0)
                    claimed = any(c[0] == "POST" for c in calls)
                    self.assertEqual(claimed, expected_claimed)

    def test_probe_b_pending_submission_quarantine_and_transient_retry(self) -> None:
        # Permanent 4xx (except 408/429), 409, and 200 immediately clear/quarantine without wedging
        for status_code, expect_quarantine in [
            (422, True),
            (403, True),
            (404, True),
            (409, True),
            (200, False),
        ]:
            with self.subTest(status_code=status_code):
                sub_dir = self.state_dir / f"pend_{status_code}"
                sub_dir.mkdir(parents=True, exist_ok=True)
                env = {
                    "MUSEHUB_API_URL": "https://x.test",
                    "MUSEHUB_NODE_ID": "CTR-04",
                    "MUSEHUB_NODE_KEY": "k",
                    "MUSEHUB_STATE_DIR": str(sub_dir),
                }
                with patch.dict(os.environ, env):
                    ck = sub_dir / "CTR-04.checkpoint.json"
                    ck.write_text(
                        json.dumps(
                            {
                                "pending_submission": {
                                    "type": "complete",
                                    "task_id": "tsk_q",
                                    "lease_token": "t",
                                    "payload": {"fencing_token": 1, "result": {"decision": "APPROVED"}},
                                }
                            }
                        ),
                        encoding="utf-8",
                    )

                    def fake(method, url, **kw):
                        if "/complete" in url:
                            return status_code, {"error": "x"}
                        return 204, {}

                    err = io.StringIO()
                    with patch.object(musehub_helper, "http_json", side_effect=fake), patch.object(
                        sys, "stderr", err
                    ), patch.object(sys, "stdout", io.StringIO()):
                        rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))
                    self.assertEqual(rc, 0)
                    self.assertNotIn("pending_submission", json.loads(ck.read_text(encoding="utf-8") or "{}"))
                    dead_files = list((sub_dir / "dead_submissions").glob("*.json")) if (sub_dir / "dead_submissions").exists() else []
                    if expect_quarantine:
                        self.assertEqual(len(dead_files), 1)
                        self.assertEqual(stat.S_IMODE(dead_files[0].stat().st_mode), 0o600)
                        self.assertIn("pending_submission_quarantined", err.getvalue())
                    else:
                        self.assertEqual(len(dead_files), 0)

        # Transient 503 retries 1..4 then quarantines on 5th attempt
        sub_dir_503 = self.state_dir / "pend_503"
        sub_dir_503.mkdir(parents=True, exist_ok=True)
        env_503 = {
            "MUSEHUB_API_URL": "https://x.test",
            "MUSEHUB_NODE_ID": "CTR-04",
            "MUSEHUB_NODE_KEY": "k",
            "MUSEHUB_STATE_DIR": str(sub_dir_503),
        }
        with patch.dict(os.environ, env_503):
            ck = sub_dir_503 / "CTR-04.checkpoint.json"
            ck.write_text(
                json.dumps(
                    {
                        "pending_submission": {
                            "type": "complete",
                            "task_id": "tsk_503",
                            "lease_token": "t",
                            "payload": {"fencing_token": 1, "result": {"ok": True}},
                        }
                    }
                ),
                encoding="utf-8",
            )

            def fake_503(method, url, **kw):
                if "/complete" in url:
                    return 503, {"error": "unavailable"}
                return 204, {}

            with patch.object(musehub_helper, "http_json", side_effect=fake_503), patch.object(
                musehub_helper.time, "sleep"
            ) as mock_sleep, patch.object(sys, "stderr", io.StringIO()), patch.object(
                sys, "stdout", io.StringIO()
            ):
                for _ in range(4):
                    with self.assertRaises(RuntimeError):
                        musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))
                self.assertEqual(mock_sleep.call_count, 4)
                rc5 = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))
                self.assertEqual(rc5, 0)
            self.assertEqual(json.loads(ck.read_text(encoding="utf-8")), {})
            dead_503 = list((sub_dir_503 / "dead_submissions").glob("*_503.json"))
            self.assertEqual(len(dead_503), 1)

    def test_probe_c_flock_released_before_on_task_cmd(self) -> None:
        # Start a local mock HTTP server so the child process can run `musehub_helper.py heartbeat`
        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                _ = self.rfile.read(length)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"lease_expires_at":"2026-12-31T00:05:00Z"}')

            def log_message(self, fmt, *args):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            sub_dir = self.state_dir / "flock_test"
            sub_dir.mkdir(parents=True, exist_ok=True)
            env = {
                "MUSEHUB_API_URL": f"http://127.0.0.1:{port}",
                "MUSEHUB_NODE_ID": "CTR-02",
                "MUSEHUB_NODE_KEY": "k",
                "MUSEHUB_STATE_DIR": str(sub_dir),
            }
            with patch.dict(os.environ, env):
                def fake_claim(method, url, **kw):
                    return 200, {
                        "task_id": "tsk_new",
                        "project_id": "p",
                        "role": "research",
                        "fencing_token": 2,
                        "lease_token": "n",
                        "lease_expires_at": "2026-12-31T00:00:00Z",
                    }

                child_cmd = f"{sys.executable} {HELPER_DIR / 'musehub_helper.py'} heartbeat --extend-secs 60"
                t0 = time.time()
                with patch.object(musehub_helper, "http_json", side_effect=fake_claim), patch.object(
                    sys, "stdout", io.StringIO()
                ):
                    rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=child_cmd))
                dt = time.time() - t0
                self.assertEqual(rc, 0)
                self.assertLess(dt, 4.0)
        finally:
            server.shutdown()
            server.server_close()

    def test_node_heartbeat_sends_helper_version_and_sha256_and_cron_uses_flock(self) -> None:
        captured = {}
        env = {
            "MUSEHUB_API_URL": "https://x.test",
            "MUSEHUB_NODE_ID": "CTR-02",
            "MUSEHUB_NODE_KEY": "k",
            "MUSEHUB_STATE_DIR": str(self.state_dir),
        }
        with patch.dict(os.environ, env):
            def fake_hb(method, url, body=None, **kw):
                captured["body"] = body
                return 200, {"ok": True}

            with patch.object(musehub_helper, "http_json", side_effect=fake_hb), patch.object(
                sys, "stdout", io.StringIO()
            ):
                rc = musehub_helper.cmd_node_heartbeat(argparse.Namespace(quota_state=None))
            self.assertEqual(rc, 0)
            self.assertEqual(captured["body"]["helper_version"], "5.8.1")
            expected_sha = hashlib.sha256((HELPER_DIR / "musehub_helper.py").read_bytes()).hexdigest()
            self.assertEqual(captured["body"]["helper_sha256"], expected_sha)

        cron_script = (REPO_ROOT / "scripts" / "bootstrap-worker-vm.sh").read_text(encoding="utf-8")
        self.assertIn("flock -n /var/lock/musehub-claim.lock", cron_script)

    def test_v581_generate_idempotency_key_is_lowercase(self) -> None:
        key = musehub_helper._generate_idempotency_key("CTR-02")
        self.assertEqual(key, key.lower())
        self.assertRegex(key, r"^msg-ctr-02-\d{13}-[0-9a-f]{8}$")


    def test_sprint1b_isolated_task_workdir_and_cleanup(self) -> None:
        sub_dir = self.state_dir / "workdir_iso"
        sub_dir.mkdir(parents=True, exist_ok=True)
        workdir_record = self.state_dir / "recorded_workdir.txt"
        env = {
            "MUSEHUB_API_URL": "https://x.test",
            "MUSEHUB_NODE_ID": "CTR-02",
            "MUSEHUB_NODE_KEY": "k",
            "MUSEHUB_STATE_DIR": str(sub_dir),
        }
        with patch.dict(os.environ, env):
            def fake_claim(method, url, **kw):
                return 200, {
                    "task_id": "tsk_iso_01",
                    "project_id": "p",
                    "role": "research",
                    "fencing_token": 1,
                    "lease_token": "tok",
                    "lease_expires_at": "2026-12-31T00:00:00Z",
                }

            cmd = (
                f"{sys.executable} -c \"import os, pathlib; "
                f"assert os.environ['MUSEHUB_TASK_WORKDIR'] == os.environ['TMPDIR']; "
                f"p = pathlib.Path(os.environ['MUSEHUB_TASK_WORKDIR']); "
                f"(p / 'chromium-profile').mkdir(); "
                f"pathlib.Path('{workdir_record}').write_text(str(p))\""
            )
            with patch.object(musehub_helper, "http_json", side_effect=fake_claim), patch.object(
                sys, "stdout", io.StringIO()
            ):
                rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=cmd))
            self.assertEqual(rc, 0)
            recorded_path = Path(workdir_record.read_text(encoding="utf-8").strip())
            self.assertFalse(recorded_path.exists())

    def test_sprint1b_timeout_kills_process_group_and_cleans_workdir(self) -> None:
        sub_dir = self.state_dir / "workdir_to"
        sub_dir.mkdir(parents=True, exist_ok=True)
        workdir_record = self.state_dir / "recorded_to_workdir.txt"
        env = {
            "MUSEHUB_API_URL": "https://x.test",
            "MUSEHUB_NODE_ID": "CTR-02",
            "MUSEHUB_NODE_KEY": "k",
            "MUSEHUB_STATE_DIR": str(sub_dir),
        }
        with patch.dict(os.environ, env):
            def fake_claim(method, url, **kw):
                return 200, {
                    "task_id": "tsk_to_01",
                    "project_id": "p",
                    "role": "research",
                    "fencing_token": 1,
                    "lease_token": "tok",
                    "lease_expires_at": "2026-12-31T00:00:00Z",
                }

            cmd = (
                f"{sys.executable} -c \"import os, pathlib, time; "
                f"pathlib.Path('{workdir_record}').write_text(os.environ['MUSEHUB_TASK_WORKDIR']); "
                f"time.sleep(10)\""
            )
            t0 = time.time()
            with patch.object(musehub_helper, "http_json", side_effect=fake_claim), patch.object(
                sys, "stderr", io.StringIO()
            ) as err_buf, patch.object(sys, "stdout", io.StringIO()):
                rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=cmd, task_timeout=0.3))
            dt = time.time() - t0
            self.assertEqual(rc, 124)
            self.assertLess(dt, 3.0)
            self.assertIn("task_cmd_timeout", err_buf.getvalue())
            recorded_path = Path(workdir_record.read_text(encoding="utf-8").strip())
            self.assertFalse(recorded_path.exists())

if __name__ == "__main__":
    unittest.main()
