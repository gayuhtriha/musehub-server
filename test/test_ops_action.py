import contextlib
import importlib.util
import io
import json
import os
import unittest
from pathlib import Path
from unittest.mock import patch

REPO_ROOT = Path(__file__).resolve().parent.parent
OPS_ACTION_PATH = REPO_ROOT / "scripts" / "ops-action.py"

_spec = importlib.util.spec_from_file_location("ops_action", OPS_ACTION_PATH)
assert _spec and _spec.loader
ops_action = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(ops_action)

SECRET_KEY = "mh_op_super_secret_do_not_print_12345"
EXPECTED_SHA = "e4d8df87e1f0f4effecd8ff88fc03686c45c0ac8965bcf683d88ddb6f00cfe77"


def run_main(argv, env_key=SECRET_KEY):
    env = dict(os.environ)
    env.pop("MUSEHUB_URL", None)
    if env_key is None:
        env.pop("MUSEHUB_OPERATOR_KEY", None)
    else:
        env["MUSEHUB_OPERATOR_KEY"] = env_key
    out = io.StringIO()
    err = io.StringIO()
    with patch.dict(os.environ, env, clear=True), contextlib.redirect_stdout(
        out
    ), contextlib.redirect_stderr(err):
        rc = ops_action.main(argv)
    return rc, out.getvalue(), err.getvalue()


class ClusterAuditTest(unittest.TestCase):
    def _run_audit(self, actual_sha, expected_sha):
        calls = []

        def fake_request(base_url, method, path, **kwargs):
            calls.append((base_url, method, path, kwargs))
            if path == "/v1/health":
                return 200, {"ok": True, "version": "5.5.5"}
            if path == "/v1/version":
                return 200, {
                    "version": "5.5.5",
                    "git_commit": "abc123",
                    "build_id": "b1",
                }
            if path == "/v1/nodes":
                return 200, {
                    "items": [
                        {
                            "node_id": "CTR-04",
                            "role": "qa",
                            "liveness": "offline",
                            "helper_version": "5.8.1",
                            "helper_sha256": actual_sha.upper(),
                        }
                    ]
                }
            if path.startswith("/v1/approvals"):
                return 200, {"items": [{"id": "apr_1"}], "next_cursor": None}
            raise AssertionError(f"Unexpected path: {path}")

        with patch.object(ops_action, "_request_json", side_effect=fake_request):
            rc, out, err = run_main(
                [
                    "cluster-audit",
                    "--expected-sha",
                    expected_sha,
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertNotIn(SECRET_KEY, out + err)
        for _base, _method, path, kwargs in calls:
            if path in ("/v1/nodes",) or path.startswith("/v1/approvals"):
                self.assertTrue(kwargs.get("auth"))
                self.assertEqual(kwargs.get("api_key"), SECRET_KEY)
        return rc, json.loads(out), err, calls

    def test_expected_sha_match_exits_zero(self):
        rc, result, _err, calls = self._run_audit(EXPECTED_SHA, EXPECTED_SHA)
        self.assertEqual(rc, 0)
        self.assertTrue(result["sha_match"])
        self.assertEqual(result["mismatched_nodes"], [])
        self.assertEqual(result["pending_approvals"], 1)
        self.assertEqual(result["nodes"][0]["id"], "CTR-04")
        self.assertEqual(result["nodes"][0]["helper_version"], "5.8.1")
        methods_paths = [(m, p) for _b, m, p, _k in calls]
        self.assertIn(("GET", "/v1/health"), methods_paths)
        self.assertIn(("GET", "/v1/version"), methods_paths)
        self.assertIn(("GET", "/v1/nodes"), methods_paths)

    def test_expected_sha_mismatch_exits_nonzero(self):
        rc, result, _err, _calls = self._run_audit("0" * 64, EXPECTED_SHA)
        self.assertNotEqual(rc, 0)
        self.assertFalse(result["sha_match"])
        self.assertEqual(result["mismatched_nodes"], ["CTR-04"])


class RevokeMemoryTest(unittest.TestCase):
    def _run_revoke(self, search_items):
        calls = []
        get_count = {"n": 0}

        def fake_request(base_url, method, path, **kwargs):
            calls.append((method, path, kwargs))
            if method == "GET" and path == "/v1/memory/mem_1":
                get_count["n"] += 1
                if get_count["n"] == 1:
                    return 200, {
                        "id": "mem_1",
                        "project_id": "prj_x",
                        "workstream": "backend",
                        "status": "active",
                        "index_status": "indexed",
                    }
                return 200, {
                    "id": "mem_1",
                    "project_id": "prj_x",
                    "status": "revoked",
                    "index_status": "deleted",
                }
            if method == "POST" and path == "/v1/memory/mem_1/revoke":
                return 200, {"memory_id": "mem_1", "status": "revoked"}
            if method == "POST" and path == "/v1/memory/search":
                return 200, {"items": search_items, "advisory_only": True}
            raise AssertionError(f"Unexpected request: {method} {path}")

        with patch.object(ops_action, "_request_json", side_effect=fake_request):
            rc, out, err = run_main(
                [
                    "revoke-memory",
                    "mem_1",
                    "--reason",
                    "kebocoran data",
                    "--workstream",
                    "backend",
                    "--verify-query",
                    "kata kunci",
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertNotIn(SECRET_KEY, out + err)
        return rc, json.loads(out), err, calls

    def test_revoke_reason_recorded_and_verifies_hits_zero(self):
        rc, result, _err, calls = self._run_revoke([{"id": "mem_2"}])
        self.assertEqual(rc, 0)
        self.assertEqual(result["reason"], "kebocoran data")
        self.assertEqual(result["status"], "revoked")
        self.assertEqual(result["index_status"], "deleted")
        self.assertEqual(result["verification"]["hits"], 0)
        self.assertTrue(result["verification"]["passed"])

        revoke_call = [c for c in calls if c[1] == "/v1/memory/mem_1/revoke"][0]
        self.assertEqual(revoke_call[0], "POST")
        self.assertIsNone(revoke_call[2].get("payload"))
        search_call = [c for c in calls if c[1] == "/v1/memory/search"][0]
        payload = search_call[2]["payload"]
        self.assertEqual(payload["project_id"], "prj_x")
        self.assertEqual(payload["workstream"], "backend")
        self.assertEqual(payload["query"], "kata kunci")
        self.assertIs(payload["include_shared_skill"], True)

    def test_revoke_fails_when_memory_still_appears_in_search(self):
        rc, result, err, _calls = self._run_revoke([{"id": "mem_1"}])
        self.assertNotEqual(rc, 0)
        self.assertEqual(result["verification"]["hits"], 1)
        self.assertFalse(result["verification"]["passed"])
        self.assertIn("verifikasi gagal", err)

    def test_revoke_requires_reason_flag(self):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), self.assertRaises(SystemExit) as ctx:
            ops_action.main(
                [
                    "revoke-memory",
                    "mem_1",
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertEqual(ctx.exception.code, 2)
        self.assertIn("--reason", err.getvalue())

    def test_revoke_dry_run_has_no_network_call(self):
        with patch.object(
            ops_action, "_request_json", side_effect=AssertionError("no network")
        ):
            rc, out, err = run_main(
                [
                    "revoke-memory",
                    "mem_1",
                    "--reason",
                    "uji dry-run",
                    "--workstream",
                    "backend",
                    "--verify-query",
                    "q",
                    "--dry-run",
                    "--base-url",
                    "https://musehub.test",
                ],
                env_key=None,
            )
        self.assertEqual(rc, 0)
        plan = json.loads(out)
        self.assertTrue(plan["dry_run"])
        self.assertEqual(plan["reason"], "uji dry-run")
        self.assertEqual(plan["path"], "/v1/memory/mem_1/revoke")
        self.assertNotIn(SECRET_KEY, out + err)


class QaReviewAndCancelTest(unittest.TestCase):
    def test_qa_review_payload_and_response(self):
        calls = []

        def fake_request(base_url, method, path, **kwargs):
            calls.append((method, path, kwargs))
            return 200, {
                "review_id": "qar_1",
                "task_id": "tsk_1",
                "decision": "APPROVED",
                "status": "approved",
            }

        with patch.object(ops_action, "_request_json", side_effect=fake_request):
            rc, out, err = run_main(
                [
                    "qa-review",
                    "tsk_1",
                    "--decision",
                    "APPROVED",
                    "--score",
                    "92",
                    "--notes",
                    "Lolos rubrik",
                    "--artifact",
                    "art_1",
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertNotIn(SECRET_KEY, out + err)
        self.assertEqual(calls[0][0], "POST")
        self.assertEqual(calls[0][1], "/v1/tasks/tsk_1/qa-review")
        self.assertEqual(
            calls[0][2]["payload"],
            {
                "decision": "APPROVED",
                "quality_score": 92.0,
                "notes": "Lolos rubrik",
                "sample_artifact_id": "art_1",
            },
        )
        self.assertEqual(json.loads(out)["review_id"], "qar_1")

    def test_qa_review_dry_run_no_network(self):
        with patch.object(
            ops_action, "_request_json", side_effect=AssertionError("no network")
        ):
            rc, out, err = run_main(
                [
                    "qa-review",
                    "tsk_1",
                    "--decision",
                    "REVISION_REQUESTED",
                    "--score",
                    "61",
                    "--notes",
                    "Caption terlalu panjang",
                    "--dry-run",
                    "--base-url",
                    "https://musehub.test",
                ],
                env_key=None,
            )
        self.assertEqual(rc, 0)
        plan = json.loads(out)
        self.assertTrue(plan["dry_run"])
        self.assertEqual(plan["path"], "/v1/tasks/tsk_1/qa-review")
        self.assertEqual(plan["payload"]["decision"], "REVISION_REQUESTED")
        self.assertEqual(plan["payload"]["quality_score"], 61.0)
        self.assertNotIn(SECRET_KEY, out + err)

    def test_cancel_task_payload_and_response(self):
        calls = []

        def fake_request(base_url, method, path, **kwargs):
            calls.append((method, path, kwargs))
            return 200, {
                "task_id": "tsk_1",
                "status": "cancelled",
                "reason": "Duplikat",
            }

        with patch.object(ops_action, "_request_json", side_effect=fake_request):
            rc, out, err = run_main(
                [
                    "cancel-task",
                    "tsk_1",
                    "--reason",
                    "Duplikat",
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertEqual(rc, 0)
        self.assertNotIn(SECRET_KEY, out + err)
        self.assertEqual(calls[0][0], "POST")
        self.assertEqual(calls[0][1], "/v1/tasks/tsk_1/cancel")
        self.assertEqual(calls[0][2]["payload"], {"reason": "Duplikat"})
        self.assertEqual(json.loads(out)["status"], "cancelled")

    def test_cancel_task_dry_run_no_network(self):
        with patch.object(
            ops_action, "_request_json", side_effect=AssertionError("no network")
        ):
            rc, out, err = run_main(
                [
                    "cancel-task",
                    "tsk_1",
                    "--reason",
                    "Duplikat task",
                    "--dry-run",
                    "--base-url",
                    "https://musehub.test",
                ],
                env_key=None,
            )
        self.assertEqual(rc, 0)
        plan = json.loads(out)
        self.assertTrue(plan["dry_run"])
        self.assertEqual(plan["path"], "/v1/tasks/tsk_1/cancel")
        self.assertEqual(plan["payload"], {"reason": "Duplikat task"})
        self.assertNotIn(SECRET_KEY, out + err)


class SecurityTest(unittest.TestCase):
    def test_operator_key_never_in_stdout_or_stderr_on_api_error(self):
        def fake_request(*args, **kwargs):
            raise ops_action.ApiError(401, {"error": "UNAUTHORIZED"})

        with patch.object(ops_action, "_request_json", side_effect=fake_request):
            rc, out, err = run_main(
                [
                    "cancel-task",
                    "tsk_1",
                    "--reason",
                    "uji",
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertEqual(rc, 1)
        self.assertNotIn(SECRET_KEY, out + err)
        self.assertIn("api_request_failed", err)

    def test_credential_cli_argument_rejected_without_echoing_value(self):
        out = io.StringIO()
        err = io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            rc = ops_action.main(
                [
                    "cluster-audit",
                    "--api-key",
                    SECRET_KEY,
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertEqual(rc, 2)
        self.assertNotIn(SECRET_KEY, out.getvalue() + err.getvalue())
        self.assertIn("MUSEHUB_OPERATOR_KEY", err.getvalue())

    def test_getpass_fallback_does_not_echo_key(self):
        calls = []

        def fake_request(base_url, method, path, **kwargs):
            calls.append((method, path, kwargs))
            return 200, {
                "task_id": "tsk_1",
                "status": "cancelled",
                "reason": "uji",
            }

        out = io.StringIO()
        err = io.StringIO()
        env = dict(os.environ)
        env.pop("MUSEHUB_OPERATOR_KEY", None)
        env.pop("MUSEHUB_URL", None)
        with patch.dict(os.environ, env, clear=True), patch.object(
            ops_action.getpass, "getpass", return_value=SECRET_KEY
        ) as fake_getpass, patch.object(
            ops_action, "_request_json", side_effect=fake_request
        ), contextlib.redirect_stdout(
            out
        ), contextlib.redirect_stderr(
            err
        ):
            rc = ops_action.main(
                [
                    "cancel-task",
                    "tsk_1",
                    "--reason",
                    "uji",
                    "--base-url",
                    "https://musehub.test",
                ]
            )
        self.assertEqual(rc, 0)
        fake_getpass.assert_called_once()
        self.assertEqual(calls[0][2]["api_key"], SECRET_KEY)
        self.assertNotIn(SECRET_KEY, out.getvalue() + err.getvalue())


if __name__ == "__main__":
    unittest.main()
