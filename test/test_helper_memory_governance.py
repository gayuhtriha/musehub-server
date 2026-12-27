import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "clients" / "node-helper"))
import musehub_helper as mh


class TestHelperPracticalMemory(unittest.TestCase):
    def test_memory_propose_without_task_or_project_id(self):
        parser = mh.build_parser()
        args = parser.parse_args([
            "memory-propose",
            "--workstream", "ehginideh",
            "--title", "Aturan ACC",
            "--summary", "Wajib ACC WA",
            "--content", "Isi aturan",
            "--valid-until", "2027-01-31",
            "--sop-locked",
        ])
        with patch.object(mh, "get_config", return_value=("https://mh.test", "CTR-01", "k", "")),              patch.object(mh, "http_json", return_value=(201, {"memory_id": "mem_1", "status": "candidate"})) as mock_http:
            rc = mh.cmd_memory_propose(args)
        self.assertEqual(rc, 0)
        _, url = mock_http.call_args[0]
        body = mock_http.call_args[1]["body"]
        self.assertTrue(url.endswith("/v1/memory/propose"))
        self.assertNotIn("source_task_id", body)
        self.assertNotIn("project_id", body)
        self.assertEqual(body["valid_until"], "2027-01-31")
        self.assertTrue(body["sop_locked"])

    def test_memory_list_promote_supersede_revoke(self):
        parser = mh.build_parser()
        with patch.object(mh, "get_config", return_value=("https://mh.test", "CTR-01", "k", "")):
            with patch.object(mh, "http_json", return_value=(200, {"count": 1, "items": []})) as m:
                self.assertEqual(mh.cmd_memory_list(parser.parse_args(["memory-list", "--status", "candidate", "--workstream", "ehginideh"])), 0)
                self.assertIn("/v1/memory?status=candidate", m.call_args[0][1])

            with patch.object(mh, "http_json", return_value=(200, {"status": "active"})) as m:
                self.assertEqual(mh.cmd_memory_promote(parser.parse_args(["memory-promote", "--memory-id", "mem_1", "--approval-note", "ACC GAYUH WA"])), 0)
                self.assertEqual(m.call_args[1]["body"]["approval_note"], "ACC GAYUH WA")

            with patch.object(mh, "http_json", return_value=(200, {"status": "superseded"})) as m:
                self.assertEqual(mh.cmd_memory_supersede(parser.parse_args(["memory-supersede", "--old-memory-id", "mem_1", "--new-memory-id", "mem_2", "--approval-note", "ACC GAYUH WA"])), 0)
                self.assertEqual(m.call_args[1]["body"]["new_memory_id"], "mem_2")

            with patch.object(mh, "http_json", return_value=(200, {"status": "revoked"})) as m:
                self.assertEqual(mh.cmd_memory_revoke(parser.parse_args(["memory-revoke", "--memory-id", "mem_1", "--approval-note", "ACC GAYUH WA"])), 0)
                self.assertIn("/v1/memory/mem_1/revoke", m.call_args[0][1])


if __name__ == "__main__":
    unittest.main()
