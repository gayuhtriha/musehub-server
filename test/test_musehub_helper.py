import argparse
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "clients" / "node-helper"))

import musehub_helper  # noqa: E402


class MusehubHelperStaleCheckpointTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.state_dir = Path(self.tmp.name)
        self.env_patch = patch.dict(
            os.environ,
            {
                "MUSEHUB_API_URL": "https://musehub.example.test",
                "MUSEHUB_NODE_ID": "CTR-02",
                "MUSEHUB_NODE_KEY": "test_node_key",
                "MUSEHUB_STATE_DIR": str(self.state_dir),
            },
        )
        self.env_patch.start()

    def tearDown(self) -> None:
        self.env_patch.stop()
        self.tmp.cleanup()

    def _write_stale_checkpoint(self, task_id: str = "tsk_stale_01") -> Path:
        ckpt_path = self.state_dir / "CTR-02.checkpoint.json"
        ckpt_path.write_text(
            json.dumps(
                {
                    "active_lease": {
                        "task_id": task_id,
                        "project_id": "prj_01",
                        "role": "research",
                        "fencing_token": 1,
                        "lease_token": "secret_lease_tok",
                        "lease_expires_at": "2026-01-01T00:00:00Z",
                    }
                }
            ),
            encoding="utf-8",
        )
        return ckpt_path

    def test_stale_terminal_statuses_reset_and_claim(self) -> None:
        for terminal_status in ("cancelled", "superseded", "completed", "approved", "failed"):
            with self.subTest(status=terminal_status):
                ckpt_path = self._write_stale_checkpoint("tsk_stale_01")
                calls = []

                def fake_http_json(method, url, node_key=None, body=None, lease_token=None, timeout=30, retry_on_timeout=True):
                    calls.append((method, url))
                    if method == "GET" and url.endswith("/v1/tasks/tsk_stale_01"):
                        return 200, {"id": "tsk_stale_01", "status": terminal_status}
                    if method == "POST" and url.endswith("/v1/nodes/CTR-02/claim"):
                        return 200, {
                            "task_id": "tsk_new_02",
                            "project_id": "prj_01",
                            "role": "research",
                            "fencing_token": 2,
                            "lease_token": "new_lease_tok",
                            "lease_expires_at": "2026-12-31T00:00:00Z",
                        }
                    raise AssertionError(f"Unexpected call: {method} {url}")

                stdout_buf = io.StringIO()
                with patch.object(musehub_helper, "http_json", side_effect=fake_http_json), patch.object(
                    sys, "stdout", stdout_buf
                ):
                    rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))

                self.assertEqual(rc, 0)
                self.assertEqual(
                    calls,
                    [
                        ("GET", "https://musehub.example.test/v1/tasks/tsk_stale_01"),
                        ("POST", "https://musehub.example.test/v1/nodes/CTR-02/claim"),
                    ],
                )
                out_json = json.loads(stdout_buf.getvalue().strip())
                self.assertEqual(out_json["task_id"], "tsk_new_02")
                saved = json.loads(ckpt_path.read_text(encoding="utf-8"))
                self.assertEqual(saved["active_lease"]["task_id"], "tsk_new_02")

    def test_stale_terminal_with_empty_queue_resets_checkpoint_to_empty(self) -> None:
        ckpt_path = self._write_stale_checkpoint("tsk_stale_01")

        def fake_http_json(method, url, **kwargs):
            if method == "GET" and url.endswith("/v1/tasks/tsk_stale_01"):
                return 200, {"id": "tsk_stale_01", "status": "cancelled"}
            if method == "POST" and url.endswith("/v1/nodes/CTR-02/claim"):
                return 204, {}
            raise AssertionError(f"Unexpected call: {method} {url}")

        with patch.object(musehub_helper, "http_json", side_effect=fake_http_json):
            rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))

        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(ckpt_path.read_text(encoding="utf-8")), {})

    def test_active_lease_still_running_skips_claim(self) -> None:
        ckpt_path = self._write_stale_checkpoint("tsk_running_01")
        calls = []

        def fake_http_json(method, url, **kwargs):
            calls.append((method, url))
            if method == "GET" and url.endswith("/v1/tasks/tsk_running_01"):
                return 200, {"id": "tsk_running_01", "status": "running", "assigned_node_id": "CTR-02", "fencing_token": 1}
            raise AssertionError(f"Unexpected call: {method} {url}")

        with patch.object(musehub_helper, "http_json", side_effect=fake_http_json):
            rc = musehub_helper.cmd_claim(argparse.Namespace(on_task_cmd=None))

        self.assertEqual(rc, 0)
        self.assertEqual(calls, [("GET", "https://musehub.example.test/v1/tasks/tsk_running_01")])
        saved = json.loads(ckpt_path.read_text(encoding="utf-8"))
        self.assertEqual(saved["active_lease"]["task_id"], "tsk_running_01")


if __name__ == "__main__":
    unittest.main()
