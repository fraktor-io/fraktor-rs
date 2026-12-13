#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for `scripts/collect_dev_metrics.py`."""

from __future__ import annotations

import http.server
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

SCRIPTS = Path(__file__).resolve().parent
if str(SCRIPTS) not in sys.path:
    sys.path.insert(0, str(SCRIPTS))

import collect_dev_metrics as collector  # noqa: E402


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


class CollectDevMetricsTest(unittest.TestCase):
    def _build_fixture_repo(self, root: Path) -> None:
        _write(root / "crates" / "demo" / "specs" / "a.qnt", "module a {}\n")
        _write(root / "crates" / "demo" / "specs" / "b.qnt", "module b {}\n")
        _write(root / "target" / "ignored.qnt", "module ignored {}\n")
        _write(root / "quint-verify" / "t1.json", "{}\n")
        _write(root / "quint-verify" / "t2.json", "{}\n")
        _write(root / "mbt-replays" / "r1.json", "{}\n")
        for name in ("A", "B", "C"):
            _write(root / "tools" / "lean" / "targets" / f"{name}.json", "{}\n")
        _write(
            root / "ledger" / "formal-verification-catches" / "c1.json",
            json.dumps(
                {
                    "id": "c1",
                    "detection_stage": "ci-pr",
                    "detection_method": "quint-verify",
                    "prevented_before_merge": True,
                    "is_negative_control": False,
                }
            ),
        )
        _write(
            root / "ledger" / "formal-verification-catches" / "c2.json",
            json.dumps(
                {
                    "id": "c2",
                    "detection_stage": "post-merge",
                    "detection_method": "mbt",
                    "prevented_before_merge": False,
                    "is_negative_control": False,
                }
            ),
        )
        _write(
            root / "ledger" / "formal-verification-catches" / "c3.json",
            json.dumps(
                {
                    "id": "c3",
                    "detection_stage": "dev",
                    "detection_method": "lean",
                    "prevented_before_merge": True,
                    "is_negative_control": True,
                }
            ),
        )
        _write(
            root / "ledger" / "nodes.yaml",
            "\n".join(
                [
                    "nodes:",
                    "- id: a/TestA.scala",
                    "  status: green",
                    "  cases:",
                    "    total: 10",
                    "    ported: 8",
                    "    passing: 8",
                    "    excluded:",
                    "    - name: skip_one",
                    "      reason: folded",
                    "    - name: skip_two",
                    "      reason: folded",
                    "- id: b/TestB.scala",
                    "  status: unported",
                    "  cases:",
                    "    total: null",
                    "    ported: null",
                    "    passing: null",
                    "    excluded: []",
                    "- id: c/TestC.scala",
                    "  status: green",
                    "  cases:",
                    "    total: 5",
                    "    ported: 5",
                    "    passing: 5",
                    "    excluded: []",
                    "",
                ]
            ),
        )

    def test_collect_repo_metrics_and_prometheus_format(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._build_fixture_repo(root)

            metrics = collector.collect_repo_metrics(root)
            self.assertEqual(metrics.quint_specs_total, 2)
            self.assertEqual(metrics.quint_verify_targets_total, 2)
            self.assertEqual(metrics.mbt_replays_total, 1)
            self.assertEqual(metrics.lean_targets_total, 3)
            self.assertEqual(metrics.formal_catches_prevented, 1)
            self.assertEqual(metrics.formal_catches_total, 2)
            self.assertEqual(metrics.ledger_nodes_by_status, {"green": 2, "unported": 1})
            self.assertEqual(metrics.ledger_cases_by_kind, {"total": 15, "ported": 13, "passing": 13, "excluded": 2})

            prom = collector.render_repo_prometheus(metrics, repo="fraktor-rs")
            self.assertIn('quint_specs_total{repo="fraktor-rs"} 2', prom)
            self.assertIn('quint_verify_targets_total{repo="fraktor-rs"} 2', prom)
            self.assertIn('mbt_replays_total{repo="fraktor-rs"} 1', prom)
            self.assertIn('lean_targets_total{repo="fraktor-rs"} 3', prom)
            self.assertIn('formal_verification_catches_prevented{repo="fraktor-rs"} 1', prom)
            self.assertIn('formal_verification_catches_total{repo="fraktor-rs"} 2', prom)
            self.assertIn('ledger_nodes_total{repo="fraktor-rs",status="green"} 2', prom)
            self.assertIn('ledger_nodes_total{repo="fraktor-rs",status="unported"} 1', prom)
            self.assertIn('ledger_cases_total{repo="fraktor-rs",kind="total"} 15', prom)
            self.assertIn('ledger_cases_total{repo="fraktor-rs",kind="excluded"} 2', prom)

    def test_push_to_pushgateway_sends_put_with_prometheus_content_type(self) -> None:
        received: dict[str, object] = {}

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_PUT(self) -> None:  # noqa: N802
                length = int(self.headers.get("Content-Length", "0"))
                received["path"] = self.path
                received["content_type"] = self.headers.get("Content-Type")
                received["body"] = self.rfile.read(length).decode("utf-8")
                self.send_response(200)
                self.end_headers()

            def log_message(self, format: str, *args: object) -> None:  # noqa: A002
                return

        server = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.handle_request, daemon=True)
        thread.start()
        try:
            url = f"http://127.0.0.1:{port}/metrics/job/fraktor_dev_metrics"
            status = collector.push_to_pushgateway(url, 'quint_specs_total{repo="fraktor-rs"} 2\n')
        finally:
            thread.join(timeout=5)
            server.server_close()

        self.assertEqual(status, 200)
        self.assertEqual(received["path"], "/metrics/job/fraktor_dev_metrics")
        self.assertEqual(received["content_type"], "text/plain; version=0.0.4; charset=utf-8")
        self.assertEqual(received["body"], 'quint_specs_total{repo="fraktor-rs"} 2\n')

    def test_main_writes_output_file_without_pushgateway(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._build_fixture_repo(root)
            out_path = root / "out" / "metrics.prom"
            code = collector.main(["--repo-root", str(root), "--skip-complexity", "--output", str(out_path)])
            self.assertEqual(code, 0)
            content = out_path.read_text(encoding="utf-8")
            self.assertIn('quint_specs_total{repo="fraktor-rs"} 2', content)

    def test_run_syn_check_metrics_resolves_relative_repo_root(self) -> None:
        captured: dict[str, object] = {}

        def fake_run(cmd: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            captured["cmd"] = cmd
            captured["cwd"] = kwargs.get("cwd")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        with mock.patch.object(subprocess, "run", side_effect=fake_run):
            collector.run_syn_check_metrics(Path("."), ["crates"], "prometheus", "fraktor-rs", 20)

        resolved_cwd = captured["cwd"]
        self.assertIsInstance(resolved_cwd, Path)
        assert isinstance(resolved_cwd, Path)
        self.assertTrue(resolved_cwd.is_absolute())
        cmd = captured["cmd"]
        assert isinstance(cmd, list)
        manifest_idx = cmd.index("--manifest-path") + 1
        self.assertEqual(Path(cmd[manifest_idx]), resolved_cwd / "tools" / "syn-check" / "Cargo.toml")


if __name__ == "__main__":
    unittest.main()
