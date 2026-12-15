#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify retry, digest verification, timeout, and pre-baked fast path of quint-evaluator action (#1812)."""

from __future__ import annotations

import hashlib
import io
import os
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

import yaml

import gha_expr

ROOT = Path(__file__).resolve().parent.parent
ACTION_YML = ROOT / ".github" / "actions" / "quint-evaluator" / "action.yml"

# Pre-fix fetch script (sha256sum outside the retry loop, no pre-baked fast path) kept as a negative control.
PRE_FIX_FETCH_SCRIPT = """set -euo pipefail
archive="$RUNNER_TEMP/quint_evaluator.tar.gz"
for attempt in 1 2 3; do
  if gh release download "evaluator/$VERSION" --repo informalsystems/quint \\
       --pattern "quint_evaluator-$TARGET.tar.gz" --output "$archive" --clobber; then
    break
  fi
  if [ "$attempt" = 3 ]; then exit 1; fi
  sleep 0
done
echo "$ARCHIVE_SHA256  $archive" | sha256sum -c -
mkdir -p "$DIR"
tar -xzf "$archive" -C "$DIR"
"""

FAKE_GH = """#!/usr/bin/env bash
set -euo pipefail
count=0
if [ -f "$FAKE_GH_COUNT" ]; then
  count=$(cat "$FAKE_GH_COUNT")
fi
count=$((count + 1))
echo "$count" > "$FAKE_GH_COUNT"
out=""
while [ $# -gt 0 ]; do
  if [ "$1" = "--output" ]; then
    out="$2"
    shift 2
  else
    shift
  fi
done
mode=$(sed -n "${count}p" "$FAKE_GH_PLAN")
case "$mode" in
  ok)
    cp "$FAKE_GOOD_ARCHIVE" "$out"
    exit 0
    ;;
  corrupt)
    cp "$FAKE_BAD_ARCHIVE" "$out"
    exit 0
    ;;
  fail502)
    echo "HTTP 502: Server Error" >&2
    exit 1
    ;;
  *)
    echo "unexpected fake gh plan mode: $mode" >&2
    exit 2
    ;;
esac
"""

FAKE_TIMEOUT = """#!/usr/bin/env bash
set -euo pipefail
echo "$1" >> "$FAKE_TIMEOUT_LOG"
shift
exec "$@"
"""


def load_step_script(step_name: str) -> str:
    action = yaml.safe_load(ACTION_YML.read_text(encoding="utf-8"))
    for step in action["runs"]["steps"]:
        if step.get("name") == step_name:
            return step["run"]
    raise AssertionError(f"step {step_name!r} not found in {ACTION_YML}")


CACHE_HIT = {"steps": {"evaluator_cache": {"outputs": {"cache-hit": "true"}}}}


def fetch_runs_on_cache_hit(action: dict) -> bool:
    """A cache hit can restore the evaluator outside its directory: a hosted runner saved it
    relative to a workspace of another depth (#598). The fetch step then puts it back."""
    step = next(step for step in action["runs"]["steps"] if step.get("name") == "fetch the Rust evaluator")
    return "if" not in step or bool(gha_expr.evaluate(step["if"], CACHE_HIT))


def make_evaluator_archive(path: Path, payload: bytes) -> tuple[str, str]:
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tar:
        info = tarfile.TarInfo("quint_evaluator")
        info.size = len(payload)
        info.mode = 0o755
        tar.addfile(info, io.BytesIO(payload))
    archive_bytes = buf.getvalue()
    path.write_bytes(archive_bytes)
    return hashlib.sha256(archive_bytes).hexdigest(), hashlib.sha256(payload).hexdigest()


def run_fetch(
    root: Path, script: str, plan: list[str], preinstalled: bytes | None = None
) -> tuple[subprocess.CompletedProcess[str], int, list[str], Path]:
    bin_dir = root / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    gh_path = bin_dir / "gh"
    gh_path.write_text(FAKE_GH, encoding="utf-8")
    gh_path.chmod(0o755)
    timeout_path = bin_dir / "timeout"
    timeout_path.write_text(FAKE_TIMEOUT, encoding="utf-8")
    timeout_path.chmod(0o755)

    good_archive = root / "good.tar.gz"
    bad_archive = root / "bad.tar.gz"
    archive_sha, exec_sha = make_evaluator_archive(good_archive, b"#!/bin/sh\necho ok\n")
    bad_archive.write_bytes(b"truncated-corrupt-payload")

    runner_temp = root / "temp"
    runner_temp.mkdir(exist_ok=True)
    target_dir = root / "quint" / "rust-evaluator-v0.8.0"
    if preinstalled is not None:
        target_dir.mkdir(parents=True, exist_ok=True)
        exe = target_dir / "quint_evaluator"
        exe.write_bytes(preinstalled)
        exe.chmod(0o755)

    plan_file = root / "plan.txt"
    plan_file.write_text("\n".join(plan) + "\n", encoding="utf-8")
    count_file = root / "gh.count"
    timeout_log = root / "timeout.log"
    timeout_log.write_text("", encoding="utf-8")

    env = {
        **os.environ,
        "PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}",
        "RUNNER_TEMP": str(runner_temp),
        "GH_TOKEN": "dummy",
        "VERSION": "v0.8.0",
        "DIR": str(target_dir),
        "TARGET": "aarch64-unknown-linux-gnu",
        "ARCHIVE_SHA256": archive_sha,
        "EXECUTABLE_SHA256": exec_sha,
        "QUINT_EVALUATOR_FETCH_ATTEMPTS": "3",
        "QUINT_EVALUATOR_FETCH_RETRY_SLEEP": "0",
        "QUINT_EVALUATOR_FETCH_TIMEOUT_SEC": "120",
        "FAKE_GH_PLAN": str(plan_file),
        "FAKE_GH_COUNT": str(count_file),
        "FAKE_GOOD_ARCHIVE": str(good_archive),
        "FAKE_BAD_ARCHIVE": str(bad_archive),
        "FAKE_TIMEOUT_LOG": str(timeout_log),
    }
    result = subprocess.run(["bash", "-c", script], env=env, capture_output=True, text=True, timeout=30)
    calls = int(count_file.read_text(encoding="utf-8").strip()) if count_file.exists() else 0
    timeouts = [line for line in timeout_log.read_text(encoding="utf-8").splitlines() if line]
    return result, calls, timeouts, target_dir


class QuintEvaluatorActionTests(unittest.TestCase):
    def setUp(self) -> None:
        self.fetch_script = load_step_script("fetch the Rust evaluator")
        self.check_script = load_step_script("check the Rust evaluator")

    def test_the_fetch_step_runs_after_a_cache_hit(self) -> None:
        action = yaml.safe_load(ACTION_YML.read_text(encoding="utf-8"))
        self.assertTrue(fetch_runs_on_cache_hit(action))

    def test_before_598_a_cache_hit_skipped_the_fetch_step(self) -> None:
        action = yaml.safe_load(ACTION_YML.read_text(encoding="utf-8"))
        step = next(step for step in action["runs"]["steps"] if step.get("name") == "fetch the Rust evaluator")
        step["if"] = "steps.evaluator_cache.outputs.cache-hit != 'true'"
        self.assertFalse(fetch_runs_on_cache_hit(action))

    def test_prebaked_valid_evaluator_skips_network_download(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result, calls, timeouts, target_dir = run_fetch(
                Path(tmp), self.fetch_script, ["fail502"], preinstalled=b"#!/bin/sh\necho ok\n"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(calls, 0)
            self.assertEqual(timeouts, [])
            self.assertTrue((target_dir / "quint_evaluator").is_file())

    def test_prebaked_tampered_evaluator_is_replaced_via_fetch(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result, calls, timeouts, target_dir = run_fetch(
                Path(tmp), self.fetch_script, ["ok"], preinstalled=b"#!/bin/sh\necho tampered\n"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(calls, 1)
            self.assertEqual(timeouts, ["120"])
            self.assertEqual((target_dir / "quint_evaluator").read_bytes(), b"#!/bin/sh\necho ok\n")

    def test_transient_http_502_retries_and_succeeds(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result, calls, timeouts, target_dir = run_fetch(Path(tmp), self.fetch_script, ["fail502", "fail502", "ok"])
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(calls, 3)
            self.assertEqual(timeouts, ["120", "120", "120"])
            self.assertTrue((target_dir / "quint_evaluator").is_file())

    def test_corrupted_archive_retries_and_succeeds_while_pre_fix_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fixed_res, fixed_calls, _, _ = run_fetch(Path(tmp) / "fixed", self.fetch_script, ["corrupt", "ok"])
            self.assertEqual(fixed_res.returncode, 0, fixed_res.stderr)
            self.assertEqual(fixed_calls, 2)

            pre_fix_res, pre_fix_calls, _, _ = run_fetch(Path(tmp) / "pre_fix", PRE_FIX_FETCH_SCRIPT, ["corrupt", "ok"])
            self.assertNotEqual(pre_fix_res.returncode, 0)
            self.assertEqual(pre_fix_calls, 1)

    def test_persistent_http_502_fails_after_all_attempts(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result, calls, _, target_dir = run_fetch(Path(tmp), self.fetch_script, ["fail502", "fail502", "fail502"])
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(calls, 3)
            self.assertFalse((target_dir / "quint_evaluator").exists())

    def test_persistent_corrupted_archive_fails_without_extracting(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            result, calls, _, target_dir = run_fetch(Path(tmp), self.fetch_script, ["corrupt", "corrupt", "corrupt"])
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(calls, 3)
            self.assertFalse((target_dir / "quint_evaluator").exists())


if __name__ == "__main__":
    unittest.main()
