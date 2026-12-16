#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Replay PR events through the trigger and concurrency expressions of the PR workflows (#1411, #1453, #1457).

No workflow starts a run on a PR title, body or base edit (#1411). A base
change is caught by the merge group run instead: every required check is
produced on `merge_group`, and ci.yml verifies that the group's base is on the
first-parent chain of the head it tests.

Security runs one job per run, and a push cancels only the run of an older
head of the same PR; a re-run or a reopen never cancels the current head's
run (#1453). Bug PR MBT skips the judgement only when its triage says the PR
closes no bug (#1453).

A PR to main that changes no Quint input leaves out quint's spec and fixture
parts (#1457). Every other event runs them, and Fraktor CI Gate fails a merge
group run that did not run and pass them. The gate before #1457 is replayed as
the negative control.

The check job warns when it takes more than half of its limit (#1543), from
an env value that must equal its timeout-minutes.

The fast gates run in a job of their own beside check's Rust steps (#2704).
Fraktor CI Gate fails a run whose fast-gates job failed, was cancelled or was
skipped, which ci.result counts as a pass; the gate before #2704 is replayed
as the negative control.

A push to main runs one CI at a time and a newer push replaces the waiting
one; a call from main-pr-ci.yml and every other event take a group of their
own (#1839). In a merge group, Fraktor CI Gate and quint-parts take a
self-hosted runner (#1839).

Every self-hosted job, or matrix row of one, is classified as
architecture-independent or ARM64-only in SELF_HOSTED_RUNNERS (#598). An
independent job asks for no CPU label, so an ARM64 or an X64 slot of the
fraktor pool takes it; an ARM64-only job asks for ARM64. A self-hosted job
missing from the table fails the test.

Each merge group cancels the unfinished merge group runs whose branch is gone
and that were created before it (#1815). It leaves alone a run whose branch
exists, a later run, a run of another event and a finished run, cancels
nothing when the branches cannot be read, and reads each branch again before
cancelling.

A Docs CI merge group verifies its parents, diffs its head against
`merge_group.base_sha`, runs the docs checks that diff selects, and Docs CI
Gate judges their results (#637). The gate before #637, which judged only a
fingerprint precondition, is replayed as the negative control.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import ci_quint_parts  # noqa: E402
import quint_net_report  # noqa: E402
from ci_quint_parts import SPEC_PARTS, choose, specs_output  # noqa: E402
from gha_expr import evaluate  # noqa: E402
from merge_group_sweep import GitHub, PollConfig, Run, runs_to_cancel, sweep  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
PR = 42
PR_HEAD = "a" * 40
REPOSITORY = "fraktor-io/fraktor-rs"
TOKEN = "not-a-real-token"


def parse(text: str) -> dict:
    workflow = yaml.safe_load(text)
    workflow["on"] = workflow.pop(True, workflow.get("on"))
    return workflow


def load(name: str) -> dict:
    return parse((WORKFLOWS / name).read_text(encoding="utf-8"))


def run_release_step(sha, tag, pages):
    steps = load("lib-release.yml")["jobs"]["github-release"]["steps"]
    command = next(s["run"] for s in steps if "gh release create" in s.get("run", ""))
    stub = """
    gh() {
      case "$*" in
        *commits/*) echo "$SHA" ;;
        "release view "*|*"releases") echo "$PAGES" ;;
        "release create "*) echo "mock creation" ;;
        *) return 99 ;;
      esac
    }
    """
    env = dict(SHA=sha, TAG=tag, GH_REPO="fixture/test", GITHUB_STEP_SUMMARY=os.devnull,
               PATH=os.environ["PATH"], PAGES=pages, RUNNER_TEMP="/unused")
    return subprocess.run(["bash", "-c", stub + command], env=env, capture_output=True, text=True)


class ReleasePushTests(unittest.TestCase):
    """Exercise the gate step on a local first-parent history without executing the push step."""

    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.env = {
            "PATH": f"{self.root}{os.pathsep}{os.environ['PATH']}",
            "HOME": str(self.root),
            "GIT_CONFIG_NOSYSTEM": "1",
            "CARGO_NET_OFFLINE": "true",
            "GITHUB_REPOSITORY": REPOSITORY,
            "GITHUB_OUTPUT": str(self.root / "output"),
            "GITHUB_STEP_SUMMARY": str(self.root / "summary"),
            "PYTHONPATH": str(self.root),
        }
        self.git("init", "-q", "-b", "main")
        self.git("config", "user.name", "Fixture")
        self.git("config", "user.email", "fixture@example.com")
        lib = self.root / "crates/sample"
        (lib / "src").mkdir(parents=True)
        (lib / "src/lib.rs").touch()
        (lib / "Cargo.toml").write_text('[package]\nname = "sample"\nversion.workspace = true\npublish = false\n')
        self.git("add", "crates")
        self.before = self.version("0.1.0")
        self.candidate = self.version("0.1.1")
        (self.root / ".github").mkdir()
        for name in ("check-release-candidate.sh", "release-gate.py", "release_gate_manifest.py", "release_workspace.py", "release_queue.py"):
            shutil.copy(ROOT / ".github" / name, self.root / ".github")
        self.stub("git", f'#!/bin/sh\nif [ "$1" = ls-remote ]; then if [ "$3" = refs/heads/main ]; then printf "%s\\trefs/heads/main\\n" "$("{shutil.which("git")}" rev-parse origin/main)"; fi; cat remote-refs; exit 0; fi\nexec "{shutil.which("git")}" "$@"\n')
        (self.root / "remote-refs").touch()
        self.stub("gh", FAKE_RELEASE_API)
        self.stub("cargo", """#!/usr/bin/env python3
import json, pathlib, sys, tomllib
assert sys.argv[1] == "metadata"
root = pathlib.Path(sys.argv[-1]).parent
version = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["package"]["version"]
pkg = dict(id="sample", name="sample", publish=None, version=version, targets=[{"kind":["lib"]}],
           manifest_path=str(root / "crates/sample/Cargo.toml"))
print(json.dumps(dict(workspace_root=str(root), workspace_members=["sample"], packages=[pkg])))
""")
        (self.root / "sitecustomize.py").write_text(
            "import time\ndef sleep(seconds):\n    with open('waits', 'a') as f: print(seconds, file=f)\ntime.sleep = sleep\n"
        )

    def stub(self, name, content):
        path = self.root / name
        path.write_text(content)
        path.chmod(0o700)

    def git(self, *args):
        return subprocess.check_output(["git", *args], cwd=self.root, env=self.env, text=True).strip()

    def commit(self, path, text):
        (self.root / path).write_text(text)
        self.git("add", path)
        self.git("commit", "-qm", "fixture")
        return self.git("rev-parse", "HEAD")

    def version(self, version):
        manifest = f'[workspace]\nmembers = ["crates/sample"]\n[workspace.package]\nversion = "{version}"\n'
        return self.commit("Cargo.toml", manifest)

    def gate(self, replies, before=None, after=None, main=None):
        tip = self.git("rev-parse", "HEAD")
        self.git("update-ref", "refs/remotes/origin/main", main or tip)
        for name in ("waits", "output", "calls"):
            (self.root / name).write_text("")
        (self.root / "replies").write_text(json.dumps(replies))
        steps = load("lib-bump-version.yml")["jobs"]["tag"]["steps"]
        gate = next(step for step in steps if step.get("id") == "gate")
        ctx = {"vars": {"RELEASE_BASE_SHA": self.before}, "github": {"event_name": "push", "sha": after or tip, "event": {"before": before or self.before}}}
        env = {k: evaluate(v, ctx) for k, v in gate["env"].items() if k != "GH_TOKEN"}
        result = subprocess.run(
            ["bash", "-ec", gate["run"]], env={**self.env, **env, "RUNNER_TEMP": str(self.root)}, cwd=self.root,
            capture_output=True, text=True, timeout=15 * float(os.getenv("FRAKTOR_TEST_TIME_FACTOR", "1")),
        )
        self.outputs = dict(row.split("=", 1) for row in (self.root / "output").read_text().splitlines())
        self.calls = (self.root / "calls").read_text().splitlines()
        self.waits = (self.root / "waits").read_text().splitlines()
        return result

    def test_pending_bump_survives_later_manifest_push_exactly_once(self):
        tip = self.commit("Cargo.toml", (self.root / "Cargo.toml").read_text() + "# later push\n")
        policy = load("lib-bump-version.yml")["concurrency"]
        self.assertEqual(policy["group"], "lib-bump-version-${{ github.ref }}")
        self.assertNotIn("queue", policy)
        self.assertFalse(policy.get("cancel-in-progress", False))
        # With a run already active, the default queue replaces the waiting push.
        pending = [(self.candidate, tip)]
        selected = []
        for before, after in pending:
            self.git("checkout", "-q", "--detach", after)
            result = self.gate([[self.candidate]], before, after, main=tip)
            self.assertEqual(result.returncode, 0, result.stderr)
            if self.outputs:
                selected.append(self.outputs)
        self.assertEqual(selected, [{"tag": "v0.1.1", "sha": self.candidate}])

    def test_replayed_bump_with_existing_remote_tag_has_no_output(self):
        (self.root / "remote-refs").write_text(f"{self.candidate}\trefs/tags/v0.1.1\n")
        result = self.gate([[self.candidate]])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.outputs)

    def audit(self, refs, before=None):
        return subprocess.run(
            [sys.executable, "-B", str(ROOT / ".github/release_queue.py"), "--before", before or self.before],
            cwd=self.root, env=self.env, input=refs, capture_output=True, text=True, check=False,
        )

    def test_reverse_order_still_selects_only_the_bump(self):
        tip = self.commit("Cargo.toml", (self.root / "Cargo.toml").read_text() + "# later push\n")
        later = self.gate([[self.candidate]], self.candidate, tip)
        self.assertEqual(later.returncode, 0, later.stderr)
        self.assertEqual(self.outputs["sha"], self.candidate)
        self.git("checkout", "-q", "--detach", self.candidate)
        first = self.gate([[self.candidate]], main=tip)
        self.assertEqual(first.returncode, 0, first.stderr)
        self.assertEqual(self.outputs, {"tag": "v0.1.1", "sha": self.candidate})

    def test_separate_bumps_in_forward_and_reverse_order(self):
        second = self.version("0.1.2")
        for before, after in [(self.candidate, second), (self.before, self.candidate)]:
            self.git("checkout", "-q", "--detach", after)
            result = self.gate([[self.candidate]], before, after, main=second)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(self.outputs["sha"], self.candidate)
        self.git("checkout", "-q", "--detach", second)
        (self.root / "remote-refs").write_text(f"{self.candidate}\trefs/tags/v0.1.1\n")
        self.assertEqual(self.gate([], self.candidate, second).returncode, 0)
        self.assertFalse(self.outputs)
        bot = {"login": "github-actions[bot]"}
        asset = dict(name="release-manifest.json", state="uploaded", uploader=bot, label=self.candidate)
        release = dict(tag_name="v0.1.1", draft=False, prerelease=False, author=bot, assets=[asset])
        (self.root / "completed").write_text(json.dumps([[release]]))
        result = self.gate([[second]], self.candidate, second)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.outputs["sha"], second)

    def test_release_asset_shape_blocks_both_queues_until_repaired(self):
        second = self.version("0.1.2")
        refs = f"{second}\trefs/heads/main\n{self.candidate}\trefs/tags/v0.1.1\n"
        bot = {"login": "github-actions[bot]"}
        manifest = dict(name="release-manifest.json", label=self.candidate, state="uploaded", uploader=bot)
        release = dict(tag_name="v0.1.1", author=bot, draft=False, prerelease=False)
        invalid = [
            {"manifest": manifest}, [manifest, {}], [manifest, {"name": None}],
            [manifest, {"name": 1}], [manifest, "not an asset"],
        ]
        for assets in [*invalid, [manifest]]:
            valid = assets == [manifest]
            pages = json.dumps([[dict(release, assets=assets)]])
            with self.subTest(assets=assets, step="github-release"):
                result = run_release_step(self.candidate, release["tag_name"], pages)
                self.assertEqual(result.returncode == 0, valid, result.stderr)
                self.assertNotIn("mock creation", result.stdout)
                if not valid:
                    self.assertIn("completion checks", result.stdout)
            (self.root / "completed").write_text(pages)
            for mode, expected in (("tag", second if valid else ""), ("publish", second if valid else self.candidate)):
                with self.subTest(assets=assets, mode=mode):
                    snapshot = refs + (f"{second}\trefs/tags/v0.1.2\n" if mode == "publish" else "")
                    command = [sys.executable, str(ROOT / ".github/release_queue.py"),
                               "--before", self.before, "--next", mode]
                    result = subprocess.run(command, cwd=self.root, env=self.env, input=snapshot,
                                            capture_output=True, text=True)
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual(result.stdout.strip(), expected)

    def test_publication_cannot_pass_an_unfinished_predecessor(self):
        second = self.version("0.1.2")
        refs = f"{second}\trefs/heads/main\n{self.candidate}\trefs/tags/v0.1.1\n{second}\trefs/tags/v0.1.2\n"
        command = [sys.executable, str(ROOT / ".github/release_queue.py"), "--before", self.before, "--next", "publish"]
        result = subprocess.run(command, cwd=self.root, env=self.env, input=refs, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), self.candidate)
        workflow = load("lib-release.yml")
        self.assertEqual(workflow["concurrency"], {"group": "lib-release", "cancel-in-progress": False})
        steps = workflow["jobs"]["publish"]["steps"]
        owner = next(i for i, step in enumerate(steps) if "--next publish" in step.get("run", ""))
        self.assertIn('= "$SHA"', steps[owner]["run"])
        self.assertLess(owner, next(i for i, step in enumerate(steps) if step.get("id") == "auth"))

    def test_overflow_audit_finds_dropped_bump_behind_a_hundred_waiting_pushes(self):
        path = self.root / "Cargo.toml"
        for n in range(100):
            path.write_text(path.read_text() + f"# manifest push {n}\n")
            self.git("commit", "-qm", "manifest", "--", "Cargo.toml")
        dropped = self.version("0.1.2")
        snapshot = f"{dropped}\trefs/heads/main\n{self.candidate}\trefs/tags/v0.1.1\n"
        result = self.audit(snapshot)
        self.assertEqual(result.returncode, 1, result.stderr)
        self.assertIn(f"missing v0.1.2 {dropped}", result.stdout)
        result = self.gate([[self.candidate]], before=self.git("rev-parse", "HEAD^"))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.outputs["sha"], self.candidate)
        self.assertEqual(self.git("rev-parse", "HEAD"), dropped)
        self.assertFalse(self.git("for-each-ref", "refs/tags"))

    def test_stale_tag_visibility_can_select_twice_then_reconcile(self):
        selections = []
        for _ in range(2):
            result = self.gate([[self.candidate]])
            self.assertEqual(result.returncode, 0, result.stderr)
            selections.append(self.outputs)
        self.assertEqual(selections, [{"tag": "v0.1.1", "sha": self.candidate}] * 2)
        main = f"{self.candidate}\trefs/heads/main\n"
        tag = "refs/tags/v0.1.1"
        self.assertIn("missing", self.audit(main).stdout)
        refs = f"{'b' * 40}\t{tag}\n{self.candidate}\t{tag}^{{}}\n"
        (self.root / "remote-refs").write_text(refs)
        self.assertEqual(self.gate([[self.candidate]]).returncode, 0)
        self.assertFalse(self.outputs)
        audit = self.audit(main + refs)
        self.assertEqual(audit.returncode, 0, audit.stderr)
        self.assertEqual(audit.stdout.splitlines(), [f"matched v0.1.1 {self.candidate}"])

    def test_conflicting_tag_blocks_selection_and_audit(self):
        refs = f"{self.before}\trefs/tags/v0.1.1\n"
        (self.root / "remote-refs").write_text(refs)
        result = self.gate([[self.candidate]])
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("already exists on another commit", result.stderr)
        self.assertFalse(self.outputs)
        audit = self.audit(f"{self.candidate}\trefs/heads/main\n" + refs)
        self.assertEqual(audit.returncode, 1, audit.stderr)
        self.assertIn(f"conflict v0.1.1 {self.candidate} {self.before}", audit.stdout)

    def test_audit_rejects_invalid_or_ambiguous_evidence(self):
        main = f"{self.candidate}\trefs/heads/main\n"
        tag = f"{self.candidate}\trefs/tags/v0.1.1"
        for snapshot in ("", main * 2, main + "invalid", main + tag + "^{}\n", main + (tag + "\n") * 2):
            with self.subTest(snapshot=snapshot):
                result = self.audit(snapshot)
                self.assertEqual(result.returncode, 2)
                self.assertFalse(result.stdout)
        self.assertEqual(self.audit(main, self.candidate).returncode, 2)

    def test_single_valid_candidate(self):
        result = self.gate([[self.candidate]])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.outputs["tag"], "v0.1.1")

    def test_version_commit_before_push_tip(self):
        self.commit("notes", "later")
        self.commit("Cargo.toml", (self.root / "Cargo.toml").read_text() + "# unrelated\n")
        result = self.gate([[self.candidate]])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.outputs, {"tag": "v0.1.1", "sha": self.candidate})
        self.assertEqual(self.calls, [self.candidate])
        steps = load("lib-bump-version.yml")["jobs"]["tag"]["steps"]
        push = next(step for step in steps if "git push" in step.get("run", ""))
        self.assertEqual(evaluate(push["env"]["SHA"], {"steps": {"gate": {"outputs": self.outputs}}}), self.candidate)

    def test_no_bump_or_invalid_range_never_selects_tip(self):
        tip = self.commit("notes", "later")
        self.before = self.candidate
        result = self.gate([[]], before=self.candidate)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(self.outputs)
        self.assertFalse(self.calls)
        for params in ({"before": "0" * 40}, {"after": self.candidate}, {"before": tip}):
            with self.subTest(params=params):
                self.assertNotEqual(self.gate([[self.candidate]], **params).returncode, 0)
                self.assertFalse(self.outputs)

    def test_push_tip_association_cannot_authorize_an_earlier_bump(self):
        tip = self.commit("notes", "later")
        result = self.gate([[tip]])
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.calls, [self.candidate])
        self.assertFalse(self.outputs)

    def test_two_version_changes_are_ambiguous(self):
        second = self.version("0.1.2")
        result = self.gate([[second]])
        self.assertNotEqual(result.returncode, 0)
        self.assertFalse(self.outputs)
        self.assertFalse(self.calls)

    def test_delayed_association(self):
        result = self.gate([[], [], [self.candidate]])
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.outputs["tag"], "v0.1.1")
        self.assertEqual(self.calls, [self.candidate] * 3)
        self.assertEqual(self.waits, ["2", "4"])

    def test_permanent_absence_is_bounded(self):
        result = self.gate([[]] * 6)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(self.calls, [self.candidate] * 5)
        self.assertEqual(self.waits, ["2", "4", "8", "16"])
        self.assertFalse(self.outputs)

    def test_wrong_or_ambiguous_association_is_final(self):
        for rows in ([self.before], [self.candidate, self.candidate], [self.candidate, self.before]):
            with self.subTest(rows=rows):
                result = self.gate([rows, [self.candidate]])
                self.assertNotEqual(result.returncode, 0)
                self.assertFalse(self.outputs)
                self.assertEqual(self.calls, [self.candidate])
                self.assertFalse(self.waits)


FAKE_RELEASE_API = """#!/usr/bin/env python3
import base64, json, subprocess, sys
from pathlib import Path

url = sys.argv[-1]
def version(oid):
    import tomllib
    raw = subprocess.check_output(['git', 'show', oid + ':Cargo.toml'], text=True)
    return tomllib.loads(raw)['workspace']['package']['version']

if url.endswith('/releases'):
    print(Path("completed").read_text() if Path("completed").exists() else "[[]]")
elif url.endswith('/pulls'):
    sha = url.split('/')[-2]
    with open('calls', 'a') as f:
        print(sha, file=f)
    replies = json.loads(Path('replies').read_text())
    rows = replies.pop(0)
    Path('replies').write_text(json.dumps(replies))
    print(json.dumps([[dict(number=i+1, merged_at='now', merge_commit_sha=oid, base={'ref':'main'},
                            head={'sha':oid, 'ref':'release/v'+version(oid), 'repo':{'full_name':'fraktor-io/fraktor-rs'}})
                       for i,oid in enumerate(rows)]]))
elif url.endswith('/files'):
    print('[[{"filename":"Cargo.toml"}]]')
elif '/compare/' in sys.argv[2]:
    print(sys.argv[2].split('/')[-1].split('...')[0])
elif '/contents/Cargo.toml' in url:
    data = subprocess.check_output(['git', 'show', url.split('=')[-1] + ':Cargo.toml'])
    print(json.dumps({'content': base64.b64encode(data).decode()}))
else:
    raise SystemExit(2)
"""


class ReleaseRestartTests(unittest.TestCase):
    """Run the publication steps with a fresh filesystem and interpreter for every attempt."""

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.registry = Path(tmp.name)
        self.job = load("lib-release.yml")["jobs"]["publish"]
        self.push = dict(event_name="push", run_attempt="1", run_id="41", sha=PR_HEAD, ref="refs/tags/v0.1.1",
                         event={"created": True, "before": "0" * 40})
        self.dispatch = dict(event_name="workflow_dispatch", run_id="42", run_attempt="1", ref="refs/heads/main")

    def runner(self, github, scenario, auth_seconds=1, ids=None, acknowledgment="78", approval="", pair=False):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            staging = root / "release-staging"
            (staging / "crates").mkdir(parents=True)
            (staging / "crates/sample-0.1.1.crate").write_bytes(b"sealed")
            (root / "Cargo.lock").write_bytes(b"lock")
            manifest = dict(version="0.1.1", layers=[["sample"]], cargo_lock_sha256=hashlib.sha256(b"lock").hexdigest(),
                            crates={"sample": hashlib.sha256(b"sealed").hexdigest()})
            if pair:
                manifest["layers"].append(["tail"])
                manifest["crates"]["tail"] = manifest["crates"]["sample"]
                (staging / "crates/tail-0.1.1.crate").write_bytes(b"sealed")
            (staging / "release-manifest.json").write_text(json.dumps(manifest))
            self.digest = hashlib.sha256(json.dumps(manifest).encode()).hexdigest()
            shim = root / "python3"
            shim.write_text(f"#!{sys.executable}\n" + MOCK_RELEASE_RUNNER)
            shim.chmod(0o700)
            ctx = {"github": github, "vars": {"RELEASE_RESUME": approval}, "needs": {"package": {"outputs": {"tag": "v0.1.1", "sha": PR_HEAD}}},
                   "steps": {}, "env": {}, "runner": {"temp": temp}}
            env = dict(PATH=f"{temp}:/usr/bin:/bin", RUNNER_TEMP=temp, REGISTRY=str(self.registry),
                       GITHUB_REPOSITORY=REPOSITORY, GITHUB_RUN_ID=github["run_id"], SCENARIO=scenario,
                       GITHUB_EVENT_NAME=github["event_name"], GITHUB_RUN_ATTEMPT=github.get("run_attempt", ""),
                       ACTION_IDS=json.dumps(ids or {}), PAIR=str(int(pair)),
                       RELEASE_MODULES=str(ROOT / ".github"), GITHUB_OUTPUT=str(root / "outputs"), CLOCK="100")
            for key, expr in self.job.get("env", {}).items():
                env[key] = ctx["env"][key] = str(evaluate(expr, ctx)).lower()
            self.auth = False
            for step in self.job["steps"]:
                if "release_queue.py" in step.get("run", "") or "failure()" in step.get("if", ""):
                    continue
                if step.get("if") and not evaluate(step["if"], ctx):
                    continue
                if step.get("id") == "auth":
                    self.auth = True
                    if auth_seconds >= 60 * step.get("timeout-minutes", 360):
                        return "auth timeout"
                    env["CLOCK"] = str(100 + auth_seconds)
                    ctx["steps"]["auth"] = {"outputs": {"token": github["run_id"]}}
                elif "actions/upload-artifact@" in step.get("uses", ""):
                    name = re.sub(r"\$\{\{(.*?)\}\}", lambda m: str(evaluate(m[1], ctx)), step["with"]["name"])
                    self.assertEqual(step["with"]["path"], "${{ runner.temp }}/release-staging/release-manifest.json")
                    self.assertFalse(step["with"]["overwrite"])
                    self.assertEqual(step["with"]["if-no-files-found"], "error")
                    (self.registry / "receipt").write_text(name)
                    receipt_id = "" if scenario == "no-ack" else acknowledgment
                    ctx["steps"][step["id"]] = {"outputs": {"artifact-id": receipt_id}}
                elif "run" in step and "copy-lock" not in step["run"]:
                    values = {key: str(evaluate(expr, ctx) or "") for key, expr in step.get("env", {}).items()}
                    output = root / "outputs"
                    output.write_text("")
                    proc = subprocess.run(["bash", "-ec", step["run"]], cwd=root, env={**env, **values},
                                          capture_output=True, text=True,
                                          timeout=10 * float(os.getenv("FRAKTOR_TEST_TIME_FACTOR", "1")))
                    if "id" in step:
                        ctx["steps"][step["id"]] = {"outputs": dict(
                            line.split("=", 1) for line in output.read_text().splitlines()
                        )}
                    if proc.returncode:
                        if step.get("id") == "upload" and "unsent" in ctx["steps"]["upload"]["outputs"]:
                            proof = self.job["steps"][-1]
                            self.assertIn("failure()", proof["if"])
                            self.assertFalse(proof["with"]["overwrite"])
                            name = re.sub(r"\$\{\{(.*?)\}\}", lambda m: str(evaluate(m[1], ctx)), proof["with"]["name"])
                            (self.registry / "proof").write_text(name)
                        return proc.stderr.strip()
            return ""

    def sends(self):
        return (self.registry / "sends").read_text().splitlines()

    def test_only_approved_previous_attempt_can_send_tail(self):
        self.assertIn("lost response", self.runner(self.push, "lost", pair=True))
        self.assertEqual(self.sends(), ["sample"])
        retry = dict(self.push, run_attempt="2")
        for approval in (f"41:2:{self.digest}:0", f"41:3:{self.digest}:1", f"42:2:{self.digest}:1"):
            self.assertTrue(self.runner(retry, "normal", approval=approval, pair=True))
            self.assertFalse(self.auth)
            self.assertEqual(self.sends(), ["sample"])
        self.assertEqual(self.runner(retry, "normal", approval=f"41:2:{self.digest}:1", pair=True), "")
        self.assertEqual(self.sends(), ["sample", "tail"])

    def test_continuation_never_resends_an_uncertain_tail(self):
        self.assertIn("lost response", self.runner(self.push, "lost", pair=True))
        retry = dict(self.push, run_attempt="2")
        self.assertIn("lost response", self.runner(retry, "lost", approval=f"41:2:{self.digest}:1", pair=True))
        self.assertEqual(self.sends(), ["sample", "tail"])
        later = dict(self.push, run_attempt="3")
        self.assertTrue(self.runner(later, "normal", approval=f"41:3:{self.digest}:1", pair=True))
        self.assertFalse(self.auth)
        self.assertEqual(self.runner(self.dispatch, "normal", pair=True), "")
        self.assertEqual(self.sends(), ["sample", "tail"])

    def test_approved_tail_waits_for_uncertain_prefix(self):
        self.assertIn("lost response", self.runner(self.push, "lost", pair=True))
        retry = dict(self.push, run_attempt="2")
        result = self.runner(retry, "persistent", approval=f"41:2:{self.digest}:1", pair=True)
        self.assertIn("timeout confirming", result)
        self.assertEqual(self.sends(), ["sample"])

    def test_first_upload(self):
        self.assertEqual(self.runner(self.push, "normal"), "")
        self.assertTrue(self.auth)
        self.assertEqual(self.sends(), ["sample"])

    def restart(self, scenario, error, event=None):
        self.assertIn("lost response", self.runner(self.push, "lost"))
        self.assertEqual(self.sends(), ["sample"])
        result = self.runner(event or self.dispatch, scenario)
        self.assertEqual(self.sends(), ["sample"], result)
        self.assertFalse(self.auth)
        if error:
            self.assertIn(error, result)
        else:
            self.assertEqual(result, "")
        lookups = int((self.registry / "lookups").read_text())
        self.assertGreaterEqual(lookups, 3)
        self.assertLessEqual(lookups, 47)
        self.assertFalse((self.registry / "list-request").exists())

    def test_list_already_visible_while_exact_version_lags(self):
        self.restart("listed", "")

    def test_initial_precheck_still_stops_when_only_the_list_shows_the_version(self):
        self.assertIn("already has sample", self.runner(self.push, "listed-before-upload"))
        self.assertFalse(self.auth)
        self.assertFalse((self.registry / "sends").exists())

    def test_stale_then_confirmed_on_new_run(self):
        self.restart("transient", "")

    def test_exact_version_stays_missing(self):
        self.restart("persistent", "timeout confirming")

    def test_repeated_attempt_of_original_push(self):
        self.restart("transient", "", dict(self.push, run_attempt="2"))

    def test_mismatched_origin(self):
        self.restart("wrong-origin", "trust/yank")

    def test_mismatched_checksum(self):
        self.restart("wrong-checksum", "checksum mismatch")

    def test_missing_attempt_is_reconciliation_only(self):
        event = self.push.copy()
        del event["run_attempt"]
        self.restart("transient", "", event)

    def test_missing_or_wrong_intent_cannot_send(self):
        self.assertIn("lost response", self.runner(self.push, "lost"))
        receipt = self.registry / "receipt"
        original = receipt.read_text()
        for invalid in (None, original.replace("v0.1.1", "v0.1.2"), original.replace(PR_HEAD, "b" * 40),
                        original[:-8] + "tampered"):
            with self.subTest(receipt=invalid):
                if invalid is None:
                    receipt.unlink()
                else:
                    receipt.write_text(invalid)
                self.assertIn("release intent", self.runner(self.dispatch, "persistent"))
                self.assertFalse(self.auth)
                self.assertEqual(self.sends(), ["sample"])

    def test_invalid_ids_cannot_authorize_upload_even_with_matching_acknowledgment(self):
        for value in (True, 0, -1):
            with self.subTest(value=value):
                result = self.runner(self.push, "normal", ids={"artifact": value}, acknowledgment=str(value))
                self.assertIn("release intent", result)
                self.assertFalse((self.registry / "sends").exists())

    def test_invalid_action_ids_block_visible_restart(self):
        self.assertIn("lost response", self.runner(self.push, "lost"))
        for field in ("run", "artifact", "source"):
            valid = 78 if field == "artifact" else 41
            for value in (True, False, float(valid), str(valid), 0, -1, None, "missing"):
                with self.subTest(field=field, value=value):
                    ids = {field: value}
                    if field != "artifact" and value != "missing":
                        # Keep equality true even for bool/int and float/int pairs.
                        other = "source" if field == "run" else "run"
                        ids[other] = int(value) if isinstance(value, (bool, float)) else value
                    result = self.runner(self.dispatch, "normal", ids=ids)
                    self.assertIn("release intent", result)
                    self.assertFalse(self.auth)
                    self.assertEqual(self.sends(), ["sample"])
        self.assertFalse((self.registry / "lookups").exists())

    def test_restart_accepts_a_different_positive_artifact_id_for_the_same_run(self):
        self.assertIn("lost response", self.runner(self.push, "lost"))
        self.assertEqual(self.runner(self.dispatch, "normal", ids={"artifact": 79}), "")
        self.assertFalse(self.auth)
        self.assertEqual(self.sends(), ["sample"])
        self.assertTrue((self.registry / "lookups").exists())

    def test_unreadable_or_ambiguous_evidence_never_authorizes_initial_send(self):
        for scenario in ("denied", "duplicate", "expired", "wrong-run", "wrong-id"):
            with self.subTest(scenario=scenario):
                self.assertIn("release intent", self.runner(self.push, scenario))
                self.assertFalse((self.registry / "sends").exists())

    def test_another_push_run_cannot_reuse_the_original_authorization(self):
        self.assertIn("lost response", self.runner(self.push, "lost"))
        self.assertIn("original tag push", self.runner(dict(self.push, run_id="42"), "persistent"))
        self.assertEqual(self.sends(), ["sample"])

    def test_unacknowledged_intent_never_authenticates(self):
        self.assertIn("missing", self.runner(self.push, "no-ack"))
        self.assertFalse(self.auth)
        self.assertFalse((self.registry / "sends").exists())

    def test_delayed_auth_is_cancelled(self):
        self.assertEqual(self.runner(self.push, "normal", auth_seconds=121), "auth timeout")
        self.assertLessEqual(self.job["timeout-minutes"], 15)
        self.assertFalse((self.registry / "sends").exists())


MOCK_RELEASE_RUNNER = r"""
import hashlib, importlib.util, json, os, sys
from pathlib import Path

clock = int(os.environ["CLOCK"])
if sys.argv[1] == "-c":
    import time
    time.monotonic = lambda: clock
    code = sys.argv[2]
    sys.argv = sys.argv[2:]
    exec(code)
    sys.exit(0)
sys.path.insert(0, os.environ["RELEASE_MODULES"])
spec = importlib.util.spec_from_file_location("release_test_cli", Path(sys.path[0]) / "crates-io.py")
cli = importlib.util.module_from_spec(spec)
sys.modules[spec.name] = cli
spec.loader.exec_module(cli)
registry = Path(os.environ["REGISTRY"])
scenario = os.environ["SCENARIO"]
sha = "a" * 40
checksum = hashlib.sha256(b"sealed").hexdigest()
root = Path.cwd()
pkg = dict(id="sample", name="sample", publish=None, version="0.1.1", targets=[{"kind":["lib"]}],
           manifest_path=str(root / "crates/sample/Cargo.toml"))
meta = dict(workspace_root=str(root), workspace_members=["sample"], packages=[pkg])
if os.environ["PAIR"] == "1":
    meta["workspace_members"].append("tail")
    meta["packages"].append(dict(pkg, id="tail", name="tail", dependencies=[dict(name="sample", kind=None)],
                                 manifest_path=str(root / "crates/tail/Cargo.toml")))

def sleep(seconds):
    global clock
    clock += seconds

def send(crate):
    with (registry / "sends").open("a") as stream:
        print(crate, file=stream)
    if scenario == "lost":
        raise cli.Stop("accepted upload, lost response")

def ok(data):
    return cli.Response(200, json.dumps(data).encode())

def action_id(field, default):
    value = json.loads(os.environ["ACTION_IDS"]).get(field, default)
    return {} if value == "missing" else {"id": value}

def http(url, *args, **kwargs):
    if "/actions/workflows/" in url:
        if scenario == "denied":
            return cli.Response(403)
        return ok(dict(total_count=2 if scenario == "duplicate" else 1,
                       workflow_runs=[dict(head_sha=sha, event="push", **action_id("run", 41))]))
    if "/actions/artifacts" in url:
        receipt = registry / ("proof" if "name=unsent-" in url else "receipt")
        rows = []
        if receipt.exists():
            source = dict(head_sha=sha, **action_id("source", 40 if scenario == "wrong-run" else 41))
            rows.append(dict(expired=scenario == "expired", name=receipt.read_text(), workflow_run=source,
                             **action_id("artifact", 79 if scenario == "wrong-id" else 78)))
        return ok(dict(total_count=len(rows), artifacts=rows))
    if "/versions?" in url:
        if scenario == "listed-before-upload":
            return ok({"versions":[{"num":"0.1.1"}]})
        if (registry / "sends").exists():
            (registry / "list-request").touch()
            if scenario == "listed":
                return ok({"versions":[{"num":"0.1.1"}]})
        return ok({"versions":[{"num":"0.1.0"}]})
    if not (registry / "sends").exists() or ("/tail/" in url and "tail" not in (registry / "sends").read_text()):
        return cli.Response(404)
    if "/api/" not in url:
        return ok(dict(vers="0.1.1", cksum=checksum))
    path = registry / "lookups"
    count = int(path.read_text()) if path.exists() else 0
    path.write_text(str(count + 1))
    if scenario == "persistent" or (scenario != "normal" and count < 2):
        return cli.Response(404)
    record = dict(num="0.1.1", yanked=False, checksum="0"*64 if scenario=="wrong-checksum" else checksum,
                  trustpub_data=dict(provider="github", repository=os.environ["GITHUB_REPOSITORY"],
                                     sha="b"*40 if scenario=="wrong-origin" else sha))
    return ok(dict(version=record))

cli.http = http
runtime = cli.Runtime(clock=lambda: clock, sleep=sleep, git=lambda *_: sha+"\trefs/tags/v0.1.1\n",
                      metadata=meta, publisher=send)
sys.exit(cli.main(sys.argv[1:], runtime))
"""


class ReleaseSwitchTests(unittest.TestCase):
    def test_only_explicit_cutover_enables_release_jobs(self):
        for file, live_jobs in (
            ("lib-bump-version.yml", ("bump", "tag")),
            ("lib-release.yml", ("package", "publish", "confirm", "github-release", "docs-deploy-hook")),
        ):
            workflow = load(file)
            self.assertEqual(workflow["env"]["PUSH_RELEASE_TAG"], "false")
            jobs = workflow["jobs"]
            policy = jobs["policy"]
            self.assertEqual(policy["permissions"], {})
            for switch in ("false", "", "true"):
                with tempfile.TemporaryDirectory() as work:
                    output = Path(work) / "output"
                    step = policy["steps"][0]
                    subprocess.run(["bash", "-ec", step["run"]], cwd=work, check=True,
                                   env={"PUSH_RELEASE_TAG": switch, "GITHUB_OUTPUT": str(output)})
                    values = dict(line.split("=", 1) for line in output.read_text().splitlines())
                    enabled = evaluate(policy["outputs"]["enabled"], {"steps": {step["id"]: {"outputs": values}}})
                for event in ("push", "workflow_dispatch"):
                    ctx = {"needs": {"policy": {"outputs": {"enabled": enabled}}},
                           "github": {"event_name": event, "ref": "refs/heads/main"}}
                    self.assertEqual(evaluate(jobs["rehearsal"]["if"], ctx), switch != "true")
                    for name in live_jobs:
                        with self.subTest(file=file, job=name, switch=switch, event=event):
                            job = jobs[name]
                            self.assertIn("policy", job["needs"])
                            trigger = {"tag": "push", "bump": "workflow_dispatch"}.get(name, event)
                            expected = switch == "true" and event == trigger
                            self.assertEqual(evaluate(job["if"], ctx), expected)

    def test_tag_push_requires_an_approved_candidate_and_cutover(self):
        steps = load("lib-bump-version.yml")["jobs"]["tag"]["steps"]
        push = next(step for step in steps if "git push" in step.get("run", ""))
        for switch, tag, sha, expected in (
            ("false", "v1.2.3", PR_HEAD, False),
            ("true", "", PR_HEAD, False),
            ("true", "v1.2.3", "", False),
            ("true", "v1.2.3", PR_HEAD, True),
        ):
            ctx = {"env": {"PUSH_RELEASE_TAG": switch}, "steps": {"gate": {"outputs": {"tag": tag, "sha": sha}}}}
            self.assertEqual(evaluate(push["if"], ctx), expected)

    def test_precheck_precedes_auth_and_caps_the_upload_window(self):
        steps = load("lib-release.yml")["jobs"]["publish"]["steps"]
        precheck = next(i for i, step in enumerate(steps) if "crates-io.py precheck" in step.get("run", ""))
        auth = next(i for i, step in enumerate(steps) if step.get("id") == "auth")
        loop = next(i for i, step in enumerate(steps) if step.get("id") == "upload" and "crates-io.py publish-loop" in step.get("run", ""))
        self.assertLess(precheck, auth)
        self.assertLess(auth, loop)
        self.assertNotIn("CARGO_REGISTRY_TOKEN", steps[precheck].get("env", {}))
        self.assertIn("--token-deadline", steps[loop]["run"])
        self.assertEqual(steps[loop]["env"]["TOKEN_DEADLINE"], "${{ steps.precheck.outputs.token_deadline }}")

    def test_existing_release_requires_queue_evidence(self):
        sha = "a" * 40
        bot = {"login": "github-actions[bot]"}
        asset = dict(name="release-manifest.json", label=sha, state="uploaded", uploader=bot)
        release = dict(tag_name="v1.0.0", author=bot, assets=[asset], draft=False, prerelease=False)
        invalid = [
            dict(draft=True), dict(prerelease=True), dict(author={}), dict(assets=[]),
            dict(assets={"manifest": asset}), dict(assets=[asset, {}]),
            dict(assets=[asset, {"name": None}]), dict(assets=[asset, {"name": 1}]),
            dict(assets=[asset, asset]), dict(assets=[dict(asset, label="b" * 40)]),
            dict(assets=[dict(asset, state="new")]), dict(assets=[dict(asset, uploader={})]),
        ]
        cases = [([[release]], True, False), ([[], []], True, True), ([[release], [release]], False, False),
                 ([], False, False), ([[{}]], False, False)]
        cases.extend(([[release | changes]], False, False) for changes in invalid)
        for pages, success, create in cases:
            with self.subTest(pages=pages):
                result = run_release_step(sha, release["tag_name"], json.dumps(pages))
                self.assertEqual("mock creation" in result.stdout, create, result.stderr)
                self.assertEqual(result.returncode == 0, success, result.stderr)

    def test_github_release_requires_confirm_and_generated_notes(self):
        jobs = load("lib-release.yml")["jobs"]
        release = jobs["github-release"]
        self.assertIn("confirm", release["needs"])
        self.assertEqual(release["permissions"], {"contents": "write"})
        command = next(s["run"] for s in release["steps"] if "gh release create" in s.get("run", ""))
        self.assertIn("--generate-notes", command)
        self.assertIn("--verify-tag", command)
        for name, job in jobs.items():
            self.assertEqual(job["permissions"].get("id-token") == "write", name == "publish")
            self.assertEqual(job["permissions"].get("contents") == "write", name == "github-release")


def sender(login: str) -> dict:
    return {"login": login, "type": "Bot" if login.endswith("[bot]") else "User"}


def pr_event(action: str, login: str) -> tuple[str, dict]:
    pr = {"number": PR, "head": {"sha": PR_HEAD, "repo": {"full_name": REPOSITORY}}}
    return "pull_request", {"action": action, "sender": sender(login), "pull_request": pr}


def context(event_name: str, payload: dict, run_id: int) -> dict:
    github = {
        "event_name": event_name,
        "event": payload,
        "run_id": str(run_id),
        "run_attempt": "1",
        "repository": REPOSITORY,
    }
    return {"github": github, "inputs": {}}


class BugPrMbtTriggers(unittest.TestCase):
    def setUp(self):
        self.workflow = load("bug-pr-mbt.yml")

    def group(self, event_name: str, payload: dict, attempt: str = "1") -> str:
        ctx = context(event_name, payload, 3000)
        ctx["github"]["run_attempt"] = attempt
        return evaluate(self.workflow["concurrency"]["group"], ctx)

    def test_body_edits_start_no_run(self):
        self.assertNotIn("edited", self.workflow["on"]["pull_request"]["types"])

    def test_pushes_share_the_pr_group_and_reruns_do_not(self):
        event_name, payload = pr_event("synchronize", "j5ik2o")
        self.assertEqual(self.group(event_name, payload), f"bug-pr-mbt-pr-{PR}")
        self.assertEqual(self.group(event_name, payload, attempt="2"), "bug-pr-mbt-rerun-3000")
        merge_group = {"merge_group": {"head_sha": "abc"}}
        self.assertEqual(self.group("merge_group", merge_group), "bug-pr-mbt-merge-group-abc")

    def test_every_run_starts_the_job(self):
        self.assertNotIn("if", self.workflow["jobs"]["evidence"])


STEP_STATUS = (("!cancelled()", "true"), ("cancelled()", "false"), ("always()", "true"), ("success()", "true"))


def steps_run(job: dict, event_name: str, judge: str | None) -> list[str]:
    """The steps of a job that run, the triage step's `judge` output given."""
    github = {"event_name": event_name, "event": {"pull_request": {"number": PR}}}
    ctx = {"github": github, "inputs": {}, "steps": {"triage": {"outputs": {} if judge is None else {"judge": judge}}}}
    ran = []
    for index, step in enumerate(job["steps"]):
        condition = str(step.get("if", "true"))
        for call, value in STEP_STATUS:
            condition = condition.replace(call, value)
        if evaluate(condition, ctx):
            ran.append(step.get("id") or step.get("name") or f"checkout{index}")
    return ran


class BugPrMbtTriage(unittest.TestCase):
    """A PR whose triage finds no bug ends before the full checkout; anything else is judged (#1453)."""

    def setUp(self):
        self.job = load("bug-pr-mbt.yml")["jobs"]["evidence"]
        self.judge = self.job["steps"][-1]["name"]

    def judged(self, event_name: str, judge: str | None) -> bool:
        ran = steps_run(self.job, event_name, judge)
        full_checkout = any(step.get("with", {}).get("fetch-depth") == 0 for step in self.job["steps"])
        self.assertTrue(full_checkout)
        return self.judge in ran

    def test_only_a_pr_triaged_as_no_bug_skips_the_judgement(self):
        self.assertFalse(self.judged("pull_request", "false"))
        self.assertTrue(self.judged("pull_request", "true"))

    def test_a_triage_fault_is_judged(self):
        self.assertTrue(self.judged("pull_request", None))
        triage_steps = [
            step for step in self.job["steps"] if "github.event_name == 'pull_request'" in str(step.get("if", ""))
        ]
        self.assertEqual(len(triage_steps), 2)
        for step in triage_steps:
            self.assertTrue(step.get("continue-on-error"), step)

    def test_a_merge_group_is_judged_without_the_triage(self):
        ran = steps_run(self.job, "merge_group", None)
        self.assertNotIn("triage", ran)
        self.assertIn(self.judge, ran)

    def test_skipping_unless_the_triage_says_judge_loses_a_fault_and_the_merge_group(self):
        for step in self.job["steps"]:
            if "steps.triage.outputs.judge" in str(step.get("if", "")):
                step["if"] = "steps.triage.outputs.judge == 'true'"
        self.assertFalse(self.judged("pull_request", None))
        self.assertFalse(self.judged("merge_group", None))


# The Security workflow on main before #1453, kept as the negative control:
# `${{ github.workflow }}-${{ github.ref }}`, in the one expression the evaluator reads.
BEFORE_SECURITY_GROUP = "${{ format('{0}-{1}', github.workflow, github.ref) }}"
BEFORE_SECURITY_MATRIX = {"include": [{"scan": "vulnerabilities"}, {"scan": "secrets"}]}


def security_run(action: str, attempt: str = "1", number: int = PR, run_id: int = 4000) -> dict:
    payload = {"action": action, "pull_request": {"number": number}}
    github = {
        "event_name": "pull_request",
        "event": payload,
        "ref": f"refs/pull/{number}/merge",
        "workflow": "Security",
        "run_id": str(run_id),
        "run_attempt": attempt,
    }
    return {"github": github, "inputs": {}}


def cancels(group: str, cancel, older: dict, newer: dict) -> bool:
    """Whether `newer` cancels `older` when it arrives while `older` is in progress."""
    return evaluate(group, older) == evaluate(group, newer) and bool(evaluate(str(cancel), newer))


def runner_jobs(workflow: dict) -> int:
    count = 0
    for job in workflow["jobs"].values():
        include = ((job.get("strategy") or {}).get("matrix") or {}).get("include")
        count += len(include) if include else 1
    return count


class SecurityRuns(unittest.TestCase):
    def setUp(self):
        self.workflow = load("security.yml")
        self.group = self.workflow["concurrency"]["group"]
        self.cancel = self.workflow["concurrency"]["cancel-in-progress"]

    def test_the_scans_stay_on_the_pr(self):
        self.assertIn("synchronize", self.workflow["on"]["pull_request"]["types"])
        self.assertIn("push", self.workflow["on"])

    def test_a_push_cancels_the_run_of_the_older_head_of_the_same_pr_only(self):
        older = security_run("synchronize", run_id=4000)
        self.assertTrue(cancels(self.group, self.cancel, older, security_run("synchronize", run_id=4001)))
        self.assertFalse(
            cancels(self.group, self.cancel, older, security_run("synchronize", number=PR + 1, run_id=4001))
        )

    def test_a_rerun_or_a_reopen_never_cancels_the_run_of_the_current_head(self):
        current = security_run("synchronize", run_id=4001)
        self.assertFalse(
            cancels(self.group, self.cancel, current, security_run("synchronize", attempt="2", run_id=4000))
        )
        self.assertFalse(cancels(self.group, self.cancel, current, security_run("reopened", run_id=4002)))

    def test_before_a_rerun_cancelled_the_run_of_the_current_head(self):
        current = security_run("synchronize", run_id=4001)
        self.assertTrue(
            cancels(BEFORE_SECURITY_GROUP, "true", current, security_run("synchronize", attempt="2", run_id=4000))
        )

    def test_one_trivy_runner_job_per_run_and_the_secrets_scan_runs_after_a_failed_scan(self):
        self.assertEqual(runner_jobs({"jobs": {"trivy": self.workflow["jobs"]["trivy"]}}), 1)
        steps = {step.get("id"): step for step in self.workflow["jobs"]["trivy"]["steps"]}
        self.assertIn("!cancelled()", steps["secrets"]["if"])
        before = load("security.yml")
        before["jobs"]["trivy"]["strategy"] = {"matrix": BEFORE_SECURITY_MATRIX}
        self.assertEqual(runner_jobs({"jobs": {"trivy": before["jobs"]["trivy"]}}), 2)


PINNED_ACTION = re.compile(r"^[\w.-]+/[\w./-]+@[0-9a-f]{40}$")
SHA256_CHECK = re.compile(r'echo "\$CARGO_AUDIT_SHA256  \$archive" \| sha256sum --check --strict\n(?:.*\n)*tar ')


def cargo_audit_violations(workflow: dict) -> list[str]:
    """Supply-chain shape of the Security workflow's cargo-audit job (#505)."""
    job = workflow["jobs"].get("cargo-audit")
    if job is None:
        return ["no cargo-audit job"]
    found = []
    if job.get("runs-on") != "ubuntu-latest":
        found.append("runs-on is not ubuntu-latest")
    if job.get("permissions") != {"contents": "read"}:
        found.append("permissions are not contents: read")
    if "merge_group" in workflow["on"]:
        found.append("merge_group trigger")
    steps = job["steps"]
    for step in steps:
        uses = step.get("uses")
        if uses and not PINNED_ACTION.match(uses):
            found.append(f"action not pinned to a commit SHA: {uses}")
        if uses and uses.startswith("actions/checkout@") and (step.get("with") or {}).get("persist-credentials") is not False:
            found.append("checkout persists credentials")
    if not re.fullmatch(r"[0-9a-f]{64}", str(job.get("env", {}).get("CARGO_AUDIT_SHA256", ""))):
        found.append("no SHA-256 digest for cargo-audit")
    install = "\n".join(str(step.get("run", "")) for step in steps)
    if not SHA256_CHECK.search(install):
        found.append("archive is not checked against the digest before extraction")
    if "python3 scripts/check_cargo_audit.py" not in install:
        found.append("does not run scripts/check_cargo_audit.py")
    return found


class SecurityCargoAudit(unittest.TestCase):
    def setUp(self):
        self.workflow = load("security.yml")

    def test_the_cargo_audit_job_is_pinned_and_least_privilege(self):
        self.assertEqual(cargo_audit_violations(self.workflow), [])
        self.assertEqual(self.workflow["jobs"]["cargo-audit"]["timeout-minutes"], 15)

    def test_the_trivy_job_is_kept(self):
        self.assertIn("trivy", self.workflow["jobs"])

    def test_each_weakened_job_is_caught(self):
        mutants = {
            "runs-on is not ubuntu-latest": lambda job, wf: job.update({"runs-on": "self-hosted"}),
            "permissions are not contents: read": lambda job, wf: job.update({"permissions": {"contents": "write"}}),
            "merge_group trigger": lambda job, wf: wf["on"].update({"merge_group": None}),
            "action not pinned to a commit SHA: actions/checkout@v4": lambda job, wf: job["steps"][0].update(
                {"uses": "actions/checkout@v4"}
            ),
            "checkout persists credentials": lambda job, wf: job["steps"][0].pop("with"),
            "no SHA-256 digest for cargo-audit": lambda job, wf: job["env"].pop("CARGO_AUDIT_SHA256"),
            "archive is not checked against the digest before extraction": lambda job, wf: job["steps"][1].update(
                {"run": job["steps"][1]["run"].replace("sha256sum --check --strict", "true")}
            ),
            "does not run scripts/check_cargo_audit.py": lambda job, wf: job["steps"][2].update({"run": "true"}),
        }
        for expected, mutate in mutants.items():
            with self.subTest(expected):
                workflow = load("security.yml")
                mutate(workflow["jobs"]["cargo-audit"], workflow)
                self.assertIn(expected, cargo_audit_violations(workflow))


DEFAULT_PR_TYPES = ["opened", "synchronize", "reopened"]
PR_TRIGGERS = ("pull_request", "pull_request_target")
# The workflow on main before #1411, kept as the negative control.
BEFORE_BASE_CHANGE = """
on:
  pull_request:
    branches: [main]
    types: [edited]
jobs:
  require-new-head:
    if: ${{ github.event.changes.base }}
    runs-on: ubuntu-latest
    steps: []
"""
# Required checks of main (branch protection) and where each is produced.
REQUIRED_CHECKS = {
    "Fraktor CI Gate": ("main-pr-ci.yml", "gate"),
    "Quint Verify Gate": ("quint-verify.yml", "gate"),
    "Lean Verify Gate": ("lean-verify.yml", "gate"),
}
MERGE_GROUP = {"github": {"event_name": "merge_group", "event": {"merge_group": {"head_sha": "abc"}}}, "inputs": {}}
STATUS_FUNCTIONS = (("cancelled()", "false"), ("always()", "true"), ("success()", "true"))


def edit_triggers(workflow: dict) -> list[str]:
    """The PR triggers of a workflow that start a run when a PR's title, body or base is edited."""
    found = []
    for trigger in PR_TRIGGERS:
        if trigger not in workflow["on"]:
            continue
        types = (workflow["on"][trigger] or {}).get("types", DEFAULT_PR_TYPES)
        if "edited" in types:
            found.append(trigger)
    return found


def runs_in_merge_group(condition) -> bool:
    if condition is None:
        return True
    text = str(condition)
    for call, value in STATUS_FUNCTIONS:
        text = text.replace(call, value)
    return bool(evaluate(text, MERGE_GROUP))


def merge_group_gaps(workflows: dict[str, dict]) -> list[str]:
    """Required checks that a merge group run would not produce on the group head."""
    gaps = []
    for check, (name, job_id) in REQUIRED_CHECKS.items():
        workflow = workflows[name]
        types = (workflow["on"].get("merge_group") or {}).get("types", ["checks_requested"])
        if "merge_group" not in workflow["on"] or "checks_requested" not in types:
            gaps.append(f"{check}: {name} does not run on merge_group")
            continue
        job = workflow["jobs"][job_id]
        if not runs_in_merge_group(job.get("if")):
            gaps.append(f"{check}: job {job_id} is skipped on merge_group")
        if job.get("name") != check:
            gaps.append(f"{check}: job {job_id} does not produce it")
    for name, job_id in PARENTS_CHECKED_JOBS:
        job = workflows[name]["jobs"][job_id]
        parents = [step for step in job["steps"] if step.get("name") == "Verify merge group parents"]
        if not runs_in_merge_group(job.get("if")) or not parents or not runs_in_merge_group(parents[0].get("if")):
            gaps.append(f"{name}: merge group parents are not verified")
    return gaps


# The job of each required workflow that checks the merge group's checkout and
# base before its checks run on the group's tree (#576).
PARENTS_CHECKED_JOBS = (
    ("ci.yml", "check"),
    ("quint-verify.yml", "changes"),
    ("lean-verify.yml", "changes"),
    ("docs-ci.yml", "detect-doc-changes"),
)


def parents_step_script(workflow: str, job_id: str) -> str:
    job = load(workflow)["jobs"][job_id]
    return next(step["run"] for step in job["steps"] if step.get("name") == "Verify merge group parents")


def all_workflows() -> dict[str, dict]:
    return {path.name: load(path.name) for path in sorted(WORKFLOWS.glob("*.yml"))}


class PrEditTriggers(unittest.TestCase):
    def test_no_workflow_starts_a_run_on_a_title_body_or_base_edit(self):
        found = {name: edit_triggers(workflow) for name, workflow in all_workflows().items()}
        self.assertEqual({name: t for name, t in found.items() if t}, {})

    def test_the_base_change_workflow_before_started_a_run_on_every_edit(self):
        self.assertEqual(edit_triggers(parse(BEFORE_BASE_CHANGE)), ["pull_request"])

    def test_a_pr_trigger_without_types_takes_the_default_types(self):
        self.assertEqual(edit_triggers(parse("on:\n  pull_request:\njobs: {}\n")), [])


class BaseChangeIsCheckedInTheMergeGroup(unittest.TestCase):
    def setUp(self):
        self.workflows = all_workflows()

    def test_every_required_check_is_produced_on_the_merge_group_head(self):
        self.assertEqual(merge_group_gaps(self.workflows), [])

    def test_dropping_merge_group_from_main_pr_ci_is_caught(self):
        del self.workflows["main-pr-ci.yml"]["on"]["merge_group"]
        self.assertEqual(
            merge_group_gaps(self.workflows), ["Fraktor CI Gate: main-pr-ci.yml does not run on merge_group"]
        )

    def test_skipping_the_gate_on_merge_group_is_caught(self):
        self.workflows["quint-verify.yml"]["jobs"]["gate"]["if"] = "${{ github.event_name == 'pull_request' }}"
        self.assertEqual(merge_group_gaps(self.workflows), ["Quint Verify Gate: job gate is skipped on merge_group"])

    def test_dropping_the_merge_group_parents_check_is_caught(self):
        steps = self.workflows["ci.yml"]["jobs"]["check"]["steps"]
        self.workflows["ci.yml"]["jobs"]["check"]["steps"] = [
            step for step in steps if step.get("name") != "Verify merge group parents"
        ]
        self.assertEqual(merge_group_gaps(self.workflows), ["ci.yml: merge group parents are not verified"])

    def test_dropping_the_parents_check_from_quint_or_lean_is_caught(self):
        for name in ("quint-verify.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                workflows = all_workflows()
                job = workflows[name]["jobs"]["changes"]
                job["steps"] = [step for step in job["steps"] if step.get("name") != "Verify merge group parents"]
                self.assertEqual(merge_group_gaps(workflows), [f"{name}: merge group parents are not verified"])

    def test_the_parents_check_accepts_only_the_group_head_on_its_base(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)

            def git(*args: str) -> str:
                return subprocess.run(
                    ["git", "-C", tmp, "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            git("init", "-q", "-b", "main")
            (repo / "a").write_text("1\n", encoding="utf-8")
            git("add", "a")
            git("commit", "-q", "-m", "base")
            base = git("rev-parse", "HEAD")
            git("checkout", "-q", "-b", "side")
            (repo / "b").write_text("1\n", encoding="utf-8")
            git("add", "b")
            git("commit", "-q", "-m", "side")
            side = git("rev-parse", "HEAD")
            git("checkout", "-q", "main")
            (repo / "a").write_text("2\n", encoding="utf-8")
            git("commit", "-q", "-am", "pr")
            head = git("rev-parse", "HEAD")
            git("remote", "add", "origin", repo.as_uri())

            def passes(script: str, base_sha: str, head_sha: str) -> bool:
                env = {**os.environ, "BASE_SHA": base_sha, "HEAD_SHA": head_sha}
                return subprocess.run(["bash", "-c", script], cwd=tmp, env=env, capture_output=True).returncode == 0

            for name, job_id in PARENTS_CHECKED_JOBS:
                script = parents_step_script(name, job_id)
                with self.subTest(workflow=name):
                    self.assertTrue(passes(script, base, head))
                    self.assertFalse(passes(script, base, base), "checkout is not the group head")
                    self.assertFalse(passes(script, side, head), "base is not on the first-parent chain")
                    self.assertFalse(passes(script, "", head))
                    self.assertFalse(passes(script, base, ""))

    def test_a_gate_under_another_name_is_caught(self):
        self.workflows["lean-verify.yml"]["jobs"]["gate"]["name"] = "Renamed Gate"
        self.assertEqual(merge_group_gaps(self.workflows), ["Lean Verify Gate: job gate does not produce it"])


# The docs-ci jobs that run the checks a change selects, and the outputs of
# detect-doc-changes that select them (#637).
DOCS_CI_CHECKS = {
    "docs-hygiene": "run_docs_hygiene",
    "website-check": "run-website",
    "doc-semantic-verify": "run-semantic-verify",
}
DOCS_CI_GATE_ENV = {
    "DETECT_RESULT": "success",
    "RUN_HYGIENE": "true",
    "HYGIENE_RESULT": "success",
    "RUN_WEBSITE": "false",
    "WEBSITE_RESULT": "skipped",
    "RUN_SEMANTIC_VERIFY": "false",
    "SEMANTIC_RESULT": "skipped",
}
# The merge_group branch of Docs CI Gate before #637, which judged only the
# fingerprint precondition and ran no docs check.
DOCS_CI_GATE_BEFORE_637 = r"""if [[ "$EVENT" == merge_group ]]; then
  if [[ "$PRECONDITION_RESULT" != success ]]; then
    exit 1
  fi
  exit 0
fi
exit 1"""


def docs_ci_skipped_in_merge_group(workflow: dict) -> list[str]:
    """docs-ci jobs a merge group skips although its change selects every docs check."""
    outputs = {output: "true" for output in DOCS_CI_CHECKS.values()}
    ctx = {**MERGE_GROUP, "needs": {"detect-doc-changes": {"result": "success", "outputs": outputs}}}
    skipped = []
    for job_id in ("detect-doc-changes", *DOCS_CI_CHECKS, "gate"):
        condition = workflow["jobs"][job_id].get("if")
        text = str(condition)
        for call, value in STATUS_FUNCTIONS:
            text = text.replace(call, value)
        if condition is not None and not evaluate(text, ctx):
            skipped.append(job_id)
    return skipped


def docs_ci_gate_passes(script: str, event: str, **env: str) -> bool:
    full_env = {**os.environ, **DOCS_CI_GATE_ENV, "EVENT": event, **env}
    return subprocess.run(["bash", "-e", "-c", script], env=full_env, capture_output=True).returncode == 0


class DocsCiRunsItsChecksInTheMergeGroup(unittest.TestCase):
    def setUp(self):
        self.workflow = load("docs-ci.yml")
        self.gate = next(step["run"] for step in self.workflow["jobs"]["gate"]["steps"])

    def test_a_merge_group_runs_every_docs_check_its_change_selects(self):
        self.assertEqual(docs_ci_skipped_in_merge_group(self.workflow), [])

    def test_each_check_runs_only_when_its_output_selects_it(self):
        for job_id, output in DOCS_CI_CHECKS.items():
            with self.subTest(job=job_id):
                condition = self.workflow["jobs"][job_id]["if"].replace("!cancelled()", "true")
                ctx = {
                    **MERGE_GROUP,
                    "needs": {"detect-doc-changes": {"result": "success", "outputs": {output: "false"}}},
                }
                self.assertFalse(evaluate(condition, ctx))

    def test_skipping_a_check_on_merge_group_is_caught(self):
        job = self.workflow["jobs"]["website-check"]
        job["if"] = "${{ github.event_name != 'merge_group' && " + job["if"].removeprefix("${{ ")
        self.assertEqual(docs_ci_skipped_in_merge_group(self.workflow), ["website-check"])

    def test_the_gate_judges_a_merge_group_on_its_docs_checks(self):
        self.assertTrue(docs_ci_gate_passes(self.gate, "merge_group"))
        self.assertTrue(docs_ci_gate_passes(self.gate, "merge_group", RUN_HYGIENE="false", HYGIENE_RESULT="skipped"))
        for env in (
            {"HYGIENE_RESULT": "failure"},
            {"HYGIENE_RESULT": "skipped"},
            {"DETECT_RESULT": "failure"},
            {"RUN_WEBSITE": "true"},
            {"RUN_SEMANTIC_VERIFY": ""},
        ):
            with self.subTest(env=env):
                self.assertFalse(docs_ci_gate_passes(self.gate, "merge_group", **env))

    def test_the_gate_before_passed_a_merge_group_whose_docs_check_failed(self):
        self.assertTrue(
            docs_ci_gate_passes(
                DOCS_CI_GATE_BEFORE_637, "merge_group", PRECONDITION_RESULT="success", HYGIENE_RESULT="failure"
            )
        )

    def test_detection_diffs_the_merge_group_against_its_base(self):
        step = next(
            step
            for step in self.workflow["jobs"]["detect-doc-changes"]["steps"]
            if step.get("name") == "Detect docs CI target changes"
        )
        self.assertEqual(step["env"]["MERGE_GROUP_BASE"], "${{ github.event.merge_group.base_sha }}")
        location = subprocess.run(["git", "rev-parse", "--local-env-vars"], check=True, capture_output=True, text=True)
        clean_env = {name: value for name, value in os.environ.items() if name not in location.stdout.split()}
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)

            def git(*args: str) -> str:
                return subprocess.run(
                    ["git", "-C", tmp, "-c", "user.name=t", "-c", "user.email=t@example.invalid", *args],
                    check=True,
                    capture_output=True,
                    text=True,
                    env=clean_env,
                ).stdout.strip()

            (repo / "scripts").mkdir()
            (repo / "scripts" / "detect_docs_ci_changes.py").write_bytes(
                (ROOT / "scripts" / "detect_docs_ci_changes.py").read_bytes()
            )
            git("init", "-q", "-b", "main")
            git("add", ".")
            git("commit", "-q", "-m", "base")
            base = git("rev-parse", "HEAD")

            def hygiene_selected(*paths: str, script: str = step["run"]) -> str:
                git("reset", "-q", "--hard", base)
                for path in paths:
                    (repo / path).parent.mkdir(parents=True, exist_ok=True)
                    (repo / path).write_text("change\n", encoding="utf-8")
                    git("add", path)
                    git("commit", "-q", "-m", f"change {path}")
                output = repo / "output"
                env = {**clean_env, "EVENT": "merge_group", "MERGE_GROUP_BASE": base, "PUSH_BEFORE": "", "PUSH_SHA": ""}
                env["GITHUB_OUTPUT"] = str(output)
                output.write_text("", encoding="utf-8")
                subprocess.run(["bash", "-e", "-c", script], cwd=tmp, env=env, check=True, capture_output=True)
                return dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())[
                    "run_docs_hygiene"
                ]

            self.assertEqual(hygiene_selected("docs/guide.md"), "true")
            self.assertEqual(hygiene_selected("crates/a/src/lib.rs"), "false")
            # A group whose docs commit is not its last one: only a diff from the base sees it.
            self.assertEqual(hygiene_selected("docs/guide.md", "crates/a/src/lib.rs"), "true")
            last_commit_only = step["run"].replace('base="$MERGE_GROUP_BASE"', 'base="HEAD^1"')
            self.assertNotEqual(last_commit_only, step["run"])
            self.assertEqual(hygiene_selected("docs/guide.md", "crates/a/src/lib.rs", script=last_commit_only), "false")


# One path of each kind of Quint input, and paths that are not one.
SPEC_INPUT_PATHS = [
    "crates/fraktor-actor/specs/fsm_timing.qnt",
    "docs/design/specs/bounded_mailbox.qnt",
    "crates/fraktor-actor/tests/fsm_timing_traces.json",
    "crates/fraktor-actor/tests/fixtures/test_actor_ref/handle_traces.json",
    "crates/fraktor-actor/tests/fixtures/test_fsm_ref_decision/0x1756.txt",
    "tools/no-std-reentry-verify/tests/execution_permit_traces.json",
    "scripts/quint-check-specs.sh",
    "scripts/quint_fixtures/death_watch.py",
    "scripts/fsm_timing_clock_plan.py",
    "scripts/boundary_close_traces.py",
    "scripts/mailbox_selection_fixtures.py",
    "scripts/condition_one_clones_sections.py",
    "scripts/mbt_registry.py",
    "mbt-replays.json",
    "mbt-replays/ask-start.json",
    "quint-verify.json",
    "quint-verify/actor_selection_ask.json",
    "ledger/mbt-targets.json",
    "ledger/mbt-targets/BUG-1.json",
    "package.json",
    "package-lock.json",
    "patches/@informalsystems+quint+0.35.0.patch",
    ".github/actions/quint-evaluator/action.yml",
    ".github/workflows/ci.yml",
    "scripts/ci_quint_parts.py",
    "mise.toml",
    ".node-version",
    ".nvmrc",
    ".tool-versions",
]
OTHER_PATHS = [
    "crates/fraktor-actor/src/lib.rs",
    "crates/fraktor-actor/tests/ask_test.rs",
    "crates/fraktor-actor/tests/fixtures/test_fsm_ref_decision/0x1756.txt.bak",
    "crates/fraktor-actor/tests/fixtures/test_fsm_ref_decision/notes.txt",
    "docs/fixtures/test_fsm_ref_decision/0x1756.txt",
    "docs/design/merge-queue-heavy-jobs.md",
    "scripts/check_pr.sh",
    ".github/workflows/security.yml",
]
ALL_PARTS = ["specs", "mbt", "fixtures", "mutants"]
# Fraktor CI Gate's step on main before #1457, kept as the negative control.
BEFORE_GATE = """if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  exit 1
fi
"""


def parts(event: str, base_ref: str, paths: list[str]) -> list[str]:
    return list(dict.fromkeys(entry["part"] for entry in choose(event, base_ref, paths)))


def unsharded_parts(matrix: list[dict]) -> list[str]:
    """The parts of a matrix that leave out a shard, repeat one, or reuse a job name (#2541)."""
    shards_of = {part: shards for part, _, shards in ci_quint_parts.PARTS}
    bad = []
    for part in dict.fromkeys(entry["part"] for entry in matrix):
        legs = [entry for entry in matrix if entry["part"] == part]
        if sorted(entry["shard"] for entry in legs) != list(range(1, shards_of[part] + 1)) or any(
            entry["shards"] != shards_of[part] for entry in legs
        ):
            bad.append(part)
    labels = [entry["label"] for entry in matrix]
    return bad + (["duplicate labels"] if len(labels) != len(set(labels)) else [])


def gate_script(workflow: dict) -> str:
    return workflow["jobs"]["gate"]["steps"][0]["run"]


def gate_passes(
    script: str,
    event: str,
    specs: str,
    ci: str = "success",
    full_check: str = "true",
    check: str = "success",
    quint_ran: str = "true",
    fast_gates: str = "success",
) -> bool:
    env = {
        **os.environ,
        "CI_RESULT": ci,
        "CHECK_RESULT": check,
        "FAST_GATES_RESULT": fast_gates,
        "EVENT": event,
        "FULL_CHECK": full_check,
        "QUINT_SPECS": specs,
        "QUINT_RAN": quint_ran,
    }
    return subprocess.run(["bash", "-c", script], env=env, capture_output=True).returncode == 0


def steps_of_part(job: dict, part: str) -> list[str]:
    """The named steps of the quint job that run in one part of its matrix."""
    ctx = {
        "github": {"event_name": "merge_group"},
        "inputs": {},
        "matrix": {"part": part},
        "env": {"MBT_BASE_SHA": "abc"},
    }
    ran = []
    for step in job["steps"]:
        condition = str(step.get("if", "true"))
        for call, value in STATUS_FUNCTIONS + (("!false", "true"),):
            condition = condition.replace(call, value)
        if "name" in step and evaluate(condition, ctx):
            ran.append(step["name"])
    return ran


class QuintSpecPartsOnPullRequests(unittest.TestCase):
    """Runs with the merge group switch on (#1786), whatever value is committed."""

    def setUp(self):
        self.committed = ci_quint_parts.MERGE_GROUP_SELECTIVE
        ci_quint_parts.MERGE_GROUP_SELECTIVE = True

    def tearDown(self):
        ci_quint_parts.MERGE_GROUP_SELECTIVE = self.committed

    def test_a_pr_to_main_without_quint_inputs_runs_only_the_mbt_part(self):
        self.assertEqual(parts("pull_request", "main", OTHER_PATHS), ["mbt"])

    def test_every_kind_of_quint_input_runs_every_part(self):
        for event, base_ref in (("pull_request", "main"), ("merge_group", "")):
            with self.subTest(event=event):
                missed = [path for path in SPEC_INPUT_PATHS if parts(event, base_ref, [path]) != ALL_PARTS]
                self.assertEqual(missed, [])

    def test_a_merge_group_without_quint_inputs_runs_only_the_mbt_part(self):
        self.assertEqual(parts("merge_group", "", OTHER_PATHS), ["mbt"])
        self.assertEqual(specs_output("merge_group", choose("merge_group", "", OTHER_PATHS)), "unchanged")
        self.assertEqual(specs_output("pull_request", choose("pull_request", "main", OTHER_PATHS)), "false")

    def test_the_switch_turns_the_merge_group_back_to_every_part(self):
        ci_quint_parts.MERGE_GROUP_SELECTIVE = False
        self.assertEqual(parts("merge_group", "", OTHER_PATHS), ALL_PARTS)
        self.assertEqual(specs_output("merge_group", choose("merge_group", "", OTHER_PATHS)), "true")
        self.assertEqual(parts("pull_request", "main", OTHER_PATHS), ["mbt"])

    def test_other_events_run_every_part_whatever_changed(self):
        for event, base_ref in (("push", ""), ("workflow_dispatch", ""), ("pull_request", "j5ik2o/stack")):
            with self.subTest(event=event, base_ref=base_ref):
                self.assertEqual(parts(event, base_ref, []), ALL_PARTS)

    def test_the_mbt_part_keeps_the_job_id_the_replays_name(self):
        jobs = load("ci.yml")["jobs"]
        named = {json.loads(path.read_text(encoding="utf-8"))["job"] for path in (ROOT / "mbt-replays").glob("*.json")}
        self.assertEqual(sorted(named - set(jobs)), [])
        self.assertNotIn("mbt", SPEC_PARTS)

    def test_the_quint_matrix_comes_from_the_chosen_parts(self):
        workflow = load("ci.yml")
        quint = workflow["jobs"]["quint"]
        self.assertEqual(quint["needs"], "quint-parts")
        self.assertEqual(quint["strategy"]["matrix"]["include"], "${{ fromJSON(needs.quint-parts.outputs.matrix) }}")
        # quint runs when quint-parts succeeded, which skips a Markdown-only pull_request.
        self.assertIn("needs.quint-parts.result == 'success'", quint["if"])
        self.assertIn("needs.pr-ci-jobs.outputs.docs-only != 'true'", workflow["jobs"]["quint-parts"]["if"])
        outputs = workflow["on"]["workflow_call"]["outputs"]
        self.assertEqual(outputs["quint-specs"]["value"], "${{ jobs.quint-parts.outputs.specs }}")
        env = load("main-pr-ci.yml")["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["QUINT_SPECS"], "${{ needs.ci.outputs.quint-specs }}")
        self.assertEqual(env["CI_RESULT"], "${{ needs.ci.result }}")

    def test_the_last_step_of_every_part_reports_that_it_ran(self):
        # Fraktor CI Gate requires quint-ran=true (#2477); a step added after it would run unchecked.
        workflow = load("ci.yml")
        quint = workflow["jobs"]["quint"]
        last = quint["steps"][-1]
        self.assertEqual((last.get("id"), last.get("if")), ("ran", None))
        self.assertIn('echo "ran=true"', last["run"])
        for part in ("specs", "mbt", "fixtures"):
            self.assertEqual(steps_of_part(quint, part)[-1], last["name"], part)
        self.assertEqual(quint["outputs"]["ran"], "${{ steps.ran.outputs.ran }}")
        outputs = workflow["on"]["workflow_call"]["outputs"]
        self.assertEqual(outputs["quint-ran"]["value"], "${{ jobs.quint.outputs.ran }}")
        env = load("main-pr-ci.yml")["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["QUINT_RAN"], "${{ needs.ci.outputs.quint-ran }}")

    def test_each_spec_part_runs_its_checks(self):
        job = load("ci.yml")["jobs"]["quint"]
        self.assertIn("quint typecheck, test, and a short run", steps_of_part(job, "specs"))
        self.assertTrue(
            {"quint mutants of condition_one_clones.qnt", "quint mutants of actor_termination.qnt"}
            <= set(steps_of_part(job, "mutants"))
        )
        self.assertIn("quint run fixtures match the specs", steps_of_part(job, "fixtures"))

    def test_every_matrix_holds_every_shard_of_each_chosen_part(self):
        # quint-ran comes from any one leg of the matrix, so a part must never run without one of its shards.
        cases = [
            (event, base_ref, paths)
            for event, base_ref in (
                ("pull_request", "main"),
                ("merge_group", ""),
                ("push", ""),
                ("workflow_dispatch", ""),
            )
            for paths in ([], OTHER_PATHS, SPEC_INPUT_PATHS[:1])
        ]
        for event, base_ref, paths in cases:
            with self.subTest(event=event, paths=paths[:1]):
                self.assertEqual(unsharded_parts(choose(event, base_ref, paths)), [])
        self.assertEqual(unsharded_parts(ci_quint_parts.matrix_of([p for p, _, _ in ci_quint_parts.PARTS])), [])
        self.assertEqual({p: n for p, _, n in ci_quint_parts.PARTS if n > 1}, {"specs": 4, "mbt": 3, "fixtures": 3})

    def test_a_matrix_without_a_shard_is_caught(self):
        matrix = choose("push", "", [])
        for index, entry in enumerate(matrix):
            if entry["shards"] > 1:
                with self.subTest(label=entry["label"]):
                    self.assertEqual(unsharded_parts(matrix[:index] + matrix[index + 1 :]), [entry["part"]])
        self.assertEqual(unsharded_parts(matrix + matrix[:1]), [matrix[0]["part"], "duplicate labels"])

    def test_each_shard_has_its_own_job_name_and_passes_its_shard_on(self):
        job = load("ci.yml")["jobs"]["quint"]
        self.assertEqual(job["name"], "quint (${{ matrix.label }})")
        legs = [(entry["label"], entry["timeout"]) for entry in choose("push", "", [])]
        self.assertEqual(
            legs,
            [
                ("specs 1/4", 35),
                ("specs 2/4", 35),
                ("specs 3/4", 35),
                ("specs 4/4", 35),
                ("mbt 1/3", 30),
                ("mbt 2/3", 30),
                ("mbt 3/3", 30),
                ("fixtures 1/3", 40),
                ("fixtures 2/3", 40),
                ("fixtures 3/3", 40),
                ("mutants", 20),
            ],
        )
        for name in (
            "quint typecheck, test, and a short run",
            "quint-connect MBT",
            "MBT replays are selected",
            "quint run fixtures match the specs",
        ):
            step = next(step for step in job["steps"] if step.get("name") == name)
            self.assertEqual(
                step["env"], {"QUINT_SHARD": "${{ matrix.shard }}", "QUINT_SHARDS": "${{ matrix.shards }}"}, name
            )
        fixtures = next(step for step in job["steps"] if step.get("name") == "quint run fixtures match the specs")
        self.assertEqual(fixtures["run"].strip(), "python3 scripts/quint_fixture_checks.py")
        mbt = next(step for step in job["steps"] if step.get("name") == "quint-connect MBT")
        self.assertEqual(mbt["run"].strip(), 'PATH="$PWD/node_modules/.bin:$PATH" python3 scripts/quint_mbt_checks.py')
        mbt_check = next(step for step in job["steps"] if step.get("name") == "MBT replays are selected")
        self.assertEqual(mbt_check["run"].strip(), "python3 scripts/quint_mbt_checks.py --check-selection")
        rust_caches = [
            step for step in job["steps"] if str(step.get("uses", "")).lower().startswith("swatinem/rust-cache@")
        ]
        self.assertEqual(len(rust_caches), 2)
        self.assertEqual(rust_caches[0]["if"], "${{ matrix.part == 'mbt' && matrix.shard != 2 }}")
        self.assertEqual(rust_caches[0]["with"]["key"], "quint-mbt-${{ matrix.shard }}")
        self.assertEqual(rust_caches[0]["with"]["workspaces"].splitlines(), [".", "tools/kernel-source-tests"])
        self.assertEqual(rust_caches[1]["if"], "${{ matrix.part == 'mbt' && matrix.shard == 2 }}")
        self.assertEqual(rust_caches[1]["with"]["key"], "quint-mbt-${{ matrix.shard }}")
        self.assertEqual(rust_caches[1]["with"]["workspaces"], "tools/kernel-source-tests")

    def test_a_spec_check_that_never_runs_is_caught(self):
        job = load("ci.yml")["jobs"]["quint"]
        for step in job["steps"]:
            if step.get("name") == "quint run fixtures match the specs":
                step["if"] = "${{ matrix.part == 'fixture' }}"
        self.assertNotIn("quint run fixtures match the specs", steps_of_part(job, "fixtures"))

    def test_the_script_reads_the_files_of_the_test_merge_commit(self):
        with tempfile.TemporaryDirectory() as repo:

            def git(*args):
                subprocess.run(
                    ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                    cwd=repo,
                    check=True,
                    capture_output=True,
                )

            git("init", "-q", "-b", "main")
            Path(repo, "README.md").write_text("base\n")
            git("add", ".")
            git("commit", "-q", "-m", "base")
            git("checkout", "-q", "-b", "topic")
            Path(repo, "crates/a/specs").mkdir(parents=True)
            Path(repo, "crates/a/specs/x.qnt").write_text("module x {}\n")
            git("add", ".")
            git("commit", "-q", "-m", "spec")
            git("checkout", "-q", "main")
            Path(repo, "other.txt").write_text("main moved\n")
            git("add", ".")
            git("commit", "-q", "-m", "main")
            git("merge", "-q", "--no-ff", "-m", "merge", "topic")
            # A copy with the merge group switch on, whatever value is committed.
            source = (Path(__file__).resolve().parent / "ci_quint_parts.py").read_text(encoding="utf-8")
            switched = re.sub(
                r"^MERGE_GROUP_SELECTIVE = (True|False)$",
                "MERGE_GROUP_SELECTIVE = True",
                source,
                count=1,
                flags=re.MULTILINE,
            )
            self.assertNotEqual(switched.count("MERGE_GROUP_SELECTIVE = True"), 0)
            tools = tempfile.mkdtemp()
            self.addCleanup(lambda: __import__("shutil").rmtree(tools, ignore_errors=True))
            script = str(Path(tools, "ci_quint_parts.py"))
            Path(script).write_text(switched, encoding="utf-8")

            def run(*args: str) -> str:
                env = {k: v for k, v in os.environ.items() if k != "GITHUB_OUTPUT"}
                return subprocess.run(
                    [sys.executable, script, *args], cwd=repo, env=env, check=True, capture_output=True, text=True
                ).stdout

            self.assertIn("specs=true", run("--event", "pull_request", "--base-ref", "main"))
            git("checkout", "-q", "-b", "plain", "main~1")
            Path(repo, "lib.rs").write_text("fn f() {}\n")
            git("add", ".")
            git("commit", "-q", "-m", "rust")
            self.assertIn("specs=false", run("--event", "pull_request", "--base-ref", "main"))
            # A spec whose name git quotes in --name-only output (a double
            # quote, a newline) still counts; the quoted name ends in `"`.
            git("checkout", "-q", "-b", "quoted", "main~1")
            Path(repo, 'q"uote.qnt').write_text("module q {}\n")
            git("add", ".")
            git("commit", "-q", "-m", "quoted spec")
            quoted = subprocess.run(
                ["git", "-c", "core.quotepath=false", "diff", "--name-only", "HEAD^1", "HEAD"],
                cwd=repo,
                check=True,
                capture_output=True,
                text=True,
            ).stdout
            self.assertTrue(quoted.strip().endswith('.qnt"'), quoted)
            self.assertIn("specs=true", run("--event", "pull_request", "--base-ref", "main"))
            git("checkout", "-q", "plain")
            # Without the group's base the merge group runs every part.
            self.assertIn("specs=true", run("--event", "merge_group"))
            # A merge group of two PRs: the base is two commits back, so the
            # head's first parent alone would miss the spec of the first PR.
            git("remote", "add", "origin", repo)
            git("checkout", "-q", "-b", "group", "main")
            Path(repo, "lib2.rs").write_text("fn g() {}\n")
            git("add", ".")
            git("commit", "-q", "-m", "second PR")
            base = subprocess.run(
                ["git", "rev-parse", "main~1"], cwd=repo, check=True, capture_output=True, text=True
            ).stdout.strip()
            self.assertIn("specs=true", run("--event", "merge_group", "--merge-group-base", base))
            head_parent = subprocess.run(
                ["git", "rev-parse", "HEAD~1"], cwd=repo, check=True, capture_output=True, text=True
            ).stdout.strip()
            self.assertIn("specs=unchanged", run("--event", "merge_group", "--merge-group-base", head_parent))
            # A base that cannot be fetched runs every part.
            self.assertIn("specs=true", run("--event", "merge_group", "--merge-group-base", "0" * 40))


BEFORE_GATE_1778 = """if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  exit 1
fi
if [[ "$EVENT" == merge_group && "$FULL_CHECK" != true ]]; then
  exit 1
fi
if [[ "$EVENT" == merge_group && "$QUINT_SPECS" != unchanged && "$QUINT_SPECS" != true ]]; then
  exit 1
fi"""


# The gate of origin/main before #2477, which read no output of the quint job.
GATE_BEFORE_2477 = r"""if [[ "$EVENT" == pull_request && "$DOCS_ONLY" == true ]]; then
  if [[ "$CI_RESULT" != success || "$DOCS_CHECK_RESULT" != success ]]; then
    printf 'Required CI for a Markdown-only change returned workflow=%s, docs-check=%s\n' \
      "${CI_RESULT:-<missing>}" "${DOCS_CHECK_RESULT:-<missing>}" >&2
    exit 1
  fi
  printf 'event=%s docs-only=true docs-check=%s\n' "$EVENT" "$DOCS_CHECK_RESULT"
  exit 0
fi
if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  printf 'Required CI returned workflow=%s, check=%s\n' \
    "${CI_RESULT:-<missing>}" "${CHECK_RESULT:-<missing>}" >&2
  exit 1
fi
printf 'event=%s full-check=%s quint-specs=%s\n' \
  "$EVENT" "${FULL_CHECK:-<missing>}" "${QUINT_SPECS:-<missing>}"
if [[ "$FULL_CHECK" != true ]]; then
  printf 'Both pull_request and merge_group runs must run the full check: event=%s full-check=%s\n' \
    "$EVENT" "${FULL_CHECK:-<missing>}" >&2
  exit 1
fi
if [[ "$EVENT" == merge_group && "$QUINT_SPECS" == unchanged ]]; then
  reason='The merge group changes no Quint input, so quint (specs) and (fixtures) did not run; the push to main runs them.'
  printf '::notice::%s\n' "$reason"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then printf '%s\n' "$reason" >> "$GITHUB_STEP_SUMMARY"; fi
elif [[ "$EVENT" == merge_group && "$QUINT_SPECS" != true ]]; then
  printf 'A merge group run must run quint specs and fixtures (or report unchanged): quint-specs=%s\n' \
    "${QUINT_SPECS:-<missing>}" >&2
  exit 1
elif [[ "$EVENT" == pull_request && "$QUINT_SPECS" != true && "$QUINT_SPECS" != false ]]; then
  printf 'A pull_request run must run quint-parts (true or false): quint-specs=%s\n' \
    "${QUINT_SPECS:-<missing>}" >&2
  exit 1
fi"""


class FraktorCiGateRequiresQuintSpecsInTheMergeGroup(unittest.TestCase):
    def setUp(self):
        self.script = gate_script(load("main-pr-ci.yml"))

    def test_a_pr_passes_with_full_check_and_quint_parts(self):
        self.assertTrue(gate_passes(self.script, "pull_request", "false", full_check="true"))
        self.assertTrue(gate_passes(self.script, "pull_request", "true", full_check="true"))

    def test_a_pr_fails_when_full_check_is_not_true(self):
        # Negative control 1 (#2043): #1778's gate allowed FULL_CHECK=false on pull_request;
        # the new gate rejects it.
        self.assertTrue(gate_passes(BEFORE_GATE_1778, "pull_request", "false", full_check="false"))
        for full_check in ("false", ""):
            with self.subTest(full_check=full_check):
                self.assertFalse(gate_passes(self.script, "pull_request", "false", full_check=full_check))

    def test_a_pr_fails_when_quint_parts_was_skipped(self):
        # Negative control 2 (#2043): pull_request must report quint-specs as true or false.
        self.assertTrue(gate_passes(BEFORE_GATE_1778, "pull_request", "", full_check="true"))
        for specs in ("", "skipped", "unchanged"):
            with self.subTest(specs=specs):
                self.assertFalse(gate_passes(self.script, "pull_request", specs, full_check="true"))

    def test_a_pr_fails_when_check_fails(self):
        self.assertFalse(gate_passes(self.script, "pull_request", "false", full_check="true", check="failure"))

    def test_a_merge_group_run_passes_with_the_spec_parts_and_full_check(self):
        self.assertTrue(gate_passes(self.script, "merge_group", "true", full_check="true"))

    def test_a_merge_group_without_quint_inputs_passes_with_the_reason(self):
        env = {
            **os.environ,
            "CI_RESULT": "success",
            "CHECK_RESULT": "success",
            "FAST_GATES_RESULT": "success",
            "EVENT": "merge_group",
            "FULL_CHECK": "true",
            "QUINT_SPECS": "unchanged",
            "QUINT_RAN": "true",
            "GITHUB_STEP_SUMMARY": "",
        }
        result = subprocess.run(["bash", "-c", self.script], env=env, capture_output=True, text=True)
        self.assertEqual(result.returncode, 0)
        self.assertIn("changes no Quint input", result.stdout)

    def test_unchanged_does_not_excuse_a_failed_run(self):
        # Negative control 3 (#2043): skipped secondary jobs yield CI_RESULT=success,
        # but a core job failure must still fail the gate.
        self.assertFalse(gate_passes(self.script, "merge_group", "unchanged", ci="failure"))
        self.assertFalse(gate_passes(self.script, "merge_group", "unchanged", check="failure"))

    def test_unchanged_does_not_excuse_a_merge_group_without_the_full_check(self):
        self.assertFalse(gate_passes(self.script, "merge_group", "unchanged", full_check="false"))

    def test_a_merge_group_run_without_the_spec_parts_fails(self):
        for specs in ("false", "", "skipped"):
            with self.subTest(specs=specs):
                self.assertFalse(gate_passes(self.script, "merge_group", specs, full_check="true"))

    def test_a_merge_group_run_without_the_full_check_fails(self):
        for full_check in ("false", ""):
            with self.subTest(full_check=full_check):
                self.assertFalse(gate_passes(self.script, "merge_group", "true", full_check=full_check))

    def test_a_failed_spec_part_fails_the_gate(self):
        self.assertFalse(gate_passes(self.script, "merge_group", "true", ci="failure", full_check="true"))

    def test_a_run_whose_quint_job_was_skipped_fails(self):
        # Negative control (#2477): the gate of origin/main passed run 48770167268,
        # whose quint job was skipped while quint-parts reported specs=true.
        self.assertTrue(gate_passes(GATE_BEFORE_2477, "merge_group", "true", quint_ran=""))
        for event, specs in (("merge_group", "true"), ("merge_group", "unchanged"), ("pull_request", "false")):
            for ran in ("", "false"):
                with self.subTest(event=event, specs=specs, ran=ran):
                    self.assertFalse(gate_passes(self.script, event, specs, quint_ran=ran))

    def test_the_gate_before_let_a_merge_group_run_through_without_them(self):
        self.assertTrue(gate_passes(BEFORE_GATE, "merge_group", "false", full_check="false"))
        self.assertTrue(gate_passes(BEFORE_GATE, "merge_group", "", full_check=""))


# The gate of origin/main before #2704, which read no output of the fast-gates job.
GATE_BEFORE_2704 = r"""if [[ "$EVENT" == pull_request && "$DOCS_ONLY" == true ]]; then
  if [[ "$CI_RESULT" != success || "$DOCS_CHECK_RESULT" != success ]]; then
    printf 'Required CI for a Markdown-only change returned workflow=%s, docs-check=%s\n' \
      "${CI_RESULT:-<missing>}" "${DOCS_CHECK_RESULT:-<missing>}" >&2
    exit 1
  fi
  printf 'event=%s docs-only=true docs-check=%s\n' "$EVENT" "$DOCS_CHECK_RESULT"
  exit 0
fi
if [[ "$CI_RESULT" != success || "$CHECK_RESULT" != success ]]; then
  printf 'Required CI returned workflow=%s, check=%s\n' \
    "${CI_RESULT:-<missing>}" "${CHECK_RESULT:-<missing>}" >&2
  exit 1
fi
printf 'event=%s full-check=%s quint-specs=%s quint-ran=%s\n' \
  "$EVENT" "${FULL_CHECK:-<missing>}" "${QUINT_SPECS:-<missing>}" "${QUINT_RAN:-<missing>}"
if [[ "$QUINT_RAN" != true ]]; then
  printf 'The quint job must run through its last step: event=%s quint-ran=%s\n' \
    "$EVENT" "${QUINT_RAN:-<missing>}" >&2
  exit 1
fi
if [[ "$FULL_CHECK" != true ]]; then
  printf 'Both pull_request and merge_group runs must run the full check: event=%s full-check=%s\n' \
    "$EVENT" "${FULL_CHECK:-<missing>}" >&2
  exit 1
fi
if [[ "$EVENT" == merge_group && "$QUINT_SPECS" == unchanged ]]; then
  reason='The merge group changes no Quint input, so quint (specs) and (fixtures) did not run; the push to main runs them.'
  printf '::notice::%s\n' "$reason"
  if [[ -n "${GITHUB_STEP_SUMMARY:-}" ]]; then printf '%s\n' "$reason" >> "$GITHUB_STEP_SUMMARY"; fi
elif [[ "$EVENT" == merge_group && "$QUINT_SPECS" != true ]]; then
  printf 'A merge group run must run quint specs and fixtures (or report unchanged): quint-specs=%s\n' \
    "${QUINT_SPECS:-<missing>}" >&2
  exit 1
elif [[ "$EVENT" == pull_request && "$QUINT_SPECS" != true && "$QUINT_SPECS" != false ]]; then
  printf 'A pull_request run must run quint-parts (true or false): quint-specs=%s\n' \
    "${QUINT_SPECS:-<missing>}" >&2
  exit 1
fi"""


class FraktorCiGateRequiresTheFastGatesJob(unittest.TestCase):
    """Fraktor CI Gate fails a run whose fast-gates job did not pass (#2704)."""

    def setUp(self):
        self.script = gate_script(load("main-pr-ci.yml"))

    def test_a_run_whose_both_jobs_passed_passes(self):
        for event, specs in (("pull_request", "false"), ("merge_group", "true")):
            with self.subTest(event=event):
                self.assertTrue(gate_passes(self.script, event, specs))

    def test_a_run_whose_fast_gates_job_did_not_pass_fails(self):
        # ci.result is success when the job was skipped; the gate before
        # #2704 passed such a run, and the gate now fails it. A failed or
        # cancelled job fails ci.result too, so that row holds the gate's
        # own check of the output alone.
        for event, specs in (("pull_request", "false"), ("merge_group", "true"), ("merge_group", "unchanged")):
            for result in ("failure", "cancelled", "skipped", ""):
                with self.subTest(event=event, specs=specs, fast_gates=result):
                    self.assertTrue(gate_passes(GATE_BEFORE_2704, event, specs, fast_gates=result))
                    self.assertFalse(gate_passes(self.script, event, specs, fast_gates=result))

    def test_a_failed_check_still_fails_the_gate(self):
        for event, specs in (("pull_request", "false"), ("merge_group", "true")):
            for ci, check in (("failure", "success"), ("success", "failure"), ("failure", "skipped")):
                with self.subTest(event=event, ci=ci, check=check):
                    self.assertFalse(gate_passes(self.script, event, specs, ci=ci, check=check))

    def test_a_markdown_only_pr_needs_no_fast_gates_job(self):
        # docs-check runs the fast gates for a Markdown-only change in place of
        # check and fast-gates, which both skip it.
        env = {
            **os.environ,
            "CI_RESULT": "success",
            "EVENT": "pull_request",
            "DOCS_ONLY": "true",
            "DOCS_CHECK_RESULT": "success",
            "FAST_GATES_RESULT": "",
            "CHECK_RESULT": "",
        }
        self.assertEqual(subprocess.run(["bash", "-c", self.script], env=env, capture_output=True).returncode, 0)


CORE_CI_JOBS = ("check", "fast-gates", "quint-parts", "quint")
PR_AND_PUSH_ONLY_CI_JOBS = (
    "no-std-reentry",
    "kernel-no-std",
    "id-allocator",
    "execution-host-link-check",
    "embedded-link-check",
    "fsm-timer-scan-coverage",
    "condition-one-coverage",
    "windows",
)
HEAVY_SELECTED_CI_JOBS = (
    "no-std-reentry",
    "kernel-no-std",
    "execution-host-link-check",
    "embedded-link-check",
    "fsm-timer-scan-coverage",
    "condition-one-coverage",
)
SELF_HOSTED_PR_JOBS = (
    "check",
    "fast-gates",
    "quint-parts",
    "quint",
    "no-std-reentry",
    "kernel-no-std",
    "embedded-link-check",
    "fsm-timer-scan-coverage",
    "condition-one-coverage",
)


def ci_job_runs(jobs: dict, name: str, event_name: str, base_ref: str = "", jobs_input: str = "all") -> bool:
    """Whether job `name` runs, its needs run first as GitHub runs them.

    A job whose `if` holds no `always()` or `cancelled()` is skipped when any
    ancestor was skipped, however its direct needs ended (#2477). Outputs of
    the needs are left empty.
    """
    ctx = {"github": {"event_name": event_name, "base_ref": base_ref}, "inputs": {"jobs": jobs_input}}
    ran: dict[str, bool] = {}

    def ancestors(job_name: str) -> set[str]:
        needs = jobs[job_name].get("needs") or []
        direct = [needs] if isinstance(needs, str) else list(needs)
        return set(direct).union(*(ancestors(need) for need in direct))

    def runs(job_name: str) -> bool:
        if job_name not in ran:
            job = jobs[job_name]
            needs = job.get("needs") or []
            direct = [needs] if isinstance(needs, str) else list(needs)
            condition = str(job.get("if", "success()"))
            if not re.search(r"\b(?:always|cancelled)\s*\(", condition) and not all(map(runs, ancestors(job_name))):
                ran[job_name] = False
                return False
            results = {need: {"result": "success" if runs(need) else "skipped", "outputs": {}} for need in direct}
            for call, value in STATUS_FUNCTIONS:
                condition = condition.replace(call, value)
            ran[job_name] = bool(evaluate(condition, {**ctx, "needs": results}))
        return ran[job_name]

    return runs(name)


def check_steps_run(job: dict, event_name: str, base_ref: str = "") -> list[str]:
    ctx = {"github": {"event_name": event_name, "base_ref": base_ref}, "inputs": {}, "env": {"MBT_BASE_SHA": "abc"}}
    ran = []
    for step in job["steps"]:
        condition = str(step.get("if", "true"))
        for call, value in STATUS_FUNCTIONS + (("!false", "true"),):
            condition = condition.replace(call, value)
        if "name" in step and evaluate(condition, ctx):
            ran.append(step["name"])
    return ran


class HeavyPrCiAndLightMergeGroup(unittest.TestCase):
    """PRs run the full matrix (heavy Linux on fraktor-pr); a merge group runs the jobs its change selects (#576)."""

    def setUp(self):
        self.ci = load("ci.yml")
        self.main_pr_ci = load("main-pr-ci.yml")

    def test_merge_group_runs_every_job_a_pr_runs(self):
        # Negative control (#576): the jobs used to carry `github.event_name !=
        # 'merge_group'`, which skipped them in every merge group.
        jobs = self.ci["jobs"]
        for name in (*CORE_CI_JOBS, *PR_AND_PUSH_ONLY_CI_JOBS):
            with self.subTest(job=name):
                self.assertTrue(ci_job_runs(jobs, name, "merge_group"))
        for name in PR_AND_PUSH_ONLY_CI_JOBS:
            condition = jobs[name]["if"].replace(
                "!cancelled() && (", "!cancelled() && github.event_name != 'merge_group' && ("
            )
            with self.subTest(before=name):
                self.assertFalse(ci_job_runs({**jobs, name: {**jobs[name], "if": condition}}, name, "merge_group"))

    def test_merge_group_heavy_jobs_follow_the_selection(self):
        jobs = self.ci["jobs"]
        for name in HEAVY_SELECTED_CI_JOBS:
            with self.subTest(job=name):
                self.assertIn(f"needs.pr-ci-jobs.outputs.{name} != 'false'", jobs[name]["if"])
        for name in PR_AND_PUSH_ONLY_CI_JOBS:
            with self.subTest(docs_only=name):
                self.assertTrue(
                    f"needs.pr-ci-jobs.outputs.{name} != 'false'" in jobs[name]["if"]
                    or "needs.pr-ci-jobs.outputs.docs-only != 'true'" in jobs[name]["if"]
                )

    def test_pr_push_and_dispatch_run_all_jobs(self):
        jobs = self.ci["jobs"]
        for event_name, base_ref in (
            ("pull_request", "main"),
            ("pull_request", "j5ik2o/stack"),
            ("push", ""),
            ("workflow_dispatch", ""),
        ):
            for name in (*CORE_CI_JOBS, *PR_AND_PUSH_ONLY_CI_JOBS):
                with self.subTest(event=event_name, base_ref=base_ref, job=name):
                    self.assertTrue(ci_job_runs(jobs, name, event_name, base_ref))

    def test_both_pr_and_merge_group_run_all_full_steps_in_check(self):
        required = {
            "check": {
                "Ignored tests name no issue this PR closes (#1557)",
                "cargo test",
                "cargo clippy",
                "cargo fmt",
                "cargo check (no_std, thumbv7em)",
                "syn checker",
                "MBT replays are selected",
            },
            "fast-gates": {
                "Fetch the commits the gates compare with",
                "Fast gates (python, ledger, license, hygiene)",
                "check:aislop",
            },
        }
        for event_name, base_ref in (("pull_request", "main"), ("merge_group", "")):
            for job, steps in required.items():
                with self.subTest(event=event_name, job=job):
                    ran = set(check_steps_run(self.ci["jobs"][job], event_name, base_ref))
                    self.assertNotIn("Light static checks (PR to main)", ran)
                    self.assertTrue(steps <= ran, steps - ran)
            # Each half runs its steps once: check no longer runs the fast gates (#2704).
            check_ran = set(check_steps_run(self.ci["jobs"]["check"], event_name, base_ref))
            self.assertFalse(check_ran & {"Fast gates (python, ledger, license, hygiene)", "check:aislop"}, event_name)

    def test_the_fast_gates_job_runs_where_check_runs(self):
        # The halves of the check before #2704 run together: the same needs,
        # if and runner, so neither runs without the other. A Draft PR alone
        # skips check and runs the fast gates on GitHub's runner (#640).
        check, fast_gates = self.ci["jobs"]["check"], self.ci["jobs"]["fast-gates"]
        self.assertEqual(fast_gates["needs"], check["needs"])
        guard = " && !(github.event_name == 'pull_request' && github.event.pull_request.draft)"
        self.assertEqual(fast_gates["if"], check["if"].replace(guard, ""))
        fork = ci_context("pull_request", head_repo="attacker/fraktor-rs")
        for ctx in (ci_context("pull_request"), fork, ci_context("merge_group"), ci_context("push")):
            with self.subTest(event=ctx["github"]["event_name"]):
                self.assertEqual(evaluate(fast_gates["runs-on"], ctx), evaluate(check["runs-on"], ctx))
        draft = ci_context("pull_request")
        draft["github"]["event"]["pull_request"]["draft"] = True
        self.assertEqual(evaluate(fast_gates["runs-on"], draft), "ubuntu-latest")

    def test_the_fast_gates_job_survives_the_skipped_pr_ci_jobs(self):
        # Negative control (#2477, #249): without `!cancelled()` the job is skipped
        # whenever pr-ci-jobs is skipped (workflow_dispatch and non-main push).
        jobs = self.ci["jobs"]
        stripped = {
            **jobs,
            "fast-gates": {**jobs["fast-gates"], "if": jobs["fast-gates"]["if"].replace("!cancelled() && ", "")},
        }
        self.assertNotEqual(stripped["fast-gates"]["if"], jobs["fast-gates"]["if"])
        for event_name in ("workflow_dispatch", "push"):
            with self.subTest(event=event_name):
                self.assertTrue(ci_job_runs(jobs, "fast-gates", event_name))
                self.assertFalse(ci_job_runs(stripped, "fast-gates", event_name))
        for event_name, base_ref in (("pull_request", "main"), ("merge_group", "")):
            with self.subTest(event=event_name):
                self.assertTrue(ci_job_runs(stripped, "fast-gates", event_name, base_ref))

    def test_the_fast_gates_result_is_the_last_step_wired_to_the_gate(self):
        job = self.ci["jobs"]["fast-gates"]
        last = job["steps"][-1]
        self.assertEqual(last.get("id"), "aislop")
        self.assertNotIn("if", last)
        self.assertNotIn("continue-on-error", last)
        self.assertEqual(job["outputs"]["last-step-result"], "${{ steps.aislop.outcome }}")
        outputs = self.ci["on"]["workflow_call"]["outputs"]
        self.assertEqual(outputs["fast-gates-result"]["value"], "${{ jobs.fast-gates.outputs.last-step-result }}")
        env = self.main_pr_ci["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["FAST_GATES_RESULT"], "${{ needs.ci.outputs.fast-gates-result }}")

    def test_full_check_output_is_wired_to_the_gate(self):
        outputs = self.ci["on"]["workflow_call"]["outputs"]
        self.assertEqual(outputs["full-check"]["value"], "${{ jobs.check.outputs.full-check }}")
        env = self.main_pr_ci["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["FULL_CHECK"], "${{ needs.ci.outputs.full-check }}")

    def test_same_repo_pr_uses_fraktor_pr_and_fork_pr_never_uses_self_hosted(self):
        # Negative control 4 (#2043): fork PRs must never resolve to self-hosted on any job.
        same_pr = ci_context("pull_request", head_repo="fraktor-io/fraktor-rs")
        fork_pr = ci_context("pull_request", head_repo="attacker/fraktor-rs")
        deleted_fork_pr = ci_context("pull_request", head_repo=None)

        for name in SELF_HOSTED_PR_JOBS:
            runs_on = self.ci["jobs"][name]["runs-on"]
            rows = [row for workflow, job_id, row in SELF_HOSTED_RUNNERS if (workflow, job_id) == ("ci.yml", name)]
            for row in rows:
                arm64 = SELF_HOSTED_RUNNERS[("ci.yml", name, row)][0] == ARM64_ONLY
                pr_labels, labels = (ARM64_PR_LABELS, ARM64_LABELS) if arm64 else (COMMON_PR_LABELS, COMMON_LABELS)
                matrix = {"matrix": {"part": row}}
                self.assertEqual(evaluate(runs_on, {**same_pr, **matrix}), pr_labels, (name, row))
                self.assertEqual(evaluate(runs_on, {**fork_pr, **matrix}), "ubuntu-latest", (name, row))
                self.assertEqual(evaluate(runs_on, {**deleted_fork_pr, **matrix}), "ubuntu-latest", (name, row))
                self.assertEqual(evaluate(runs_on, {**ci_context("push"), **matrix}), "ubuntu-latest", (name, row))
                self.assertEqual(evaluate(runs_on, {**ci_context("merge_group"), **matrix}), labels, (name, row))

        # execution-host-link-check: ubuntu-latest row uses fraktor-pr for same-repo PR,
        # ubuntu-latest for fork PR; macos-15-intel always stays macos-15-intel.
        link_runs_on = self.ci["jobs"]["execution-host-link-check"]["runs-on"]
        self.assertEqual(evaluate(link_runs_on, {**same_pr, "matrix": {"os": "ubuntu-latest"}}), ARM64_PR_LABELS)
        self.assertEqual(evaluate(link_runs_on, {**fork_pr, "matrix": {"os": "ubuntu-latest"}}), "ubuntu-latest")
        self.assertEqual(evaluate(link_runs_on, {**same_pr, "matrix": {"os": "macos-15-intel"}}), "macos-15-intel")
        self.assertEqual(evaluate(link_runs_on, {**fork_pr, "matrix": {"os": "macos-15-intel"}}), "macos-15-intel")
        merge_group = ci_context("merge_group")
        self.assertEqual(evaluate(link_runs_on, {**merge_group, "matrix": {"os": "ubuntu-latest"}}), ARM64_LABELS)
        self.assertEqual(evaluate(link_runs_on, {**merge_group, "matrix": {"os": "macos-15-intel"}}), "macos-15-intel")

        # Gate runs on ubuntu-latest for all PRs (same-repo, fork, deleted fork) (#2081).
        gate_runs_on = self.main_pr_ci["jobs"]["gate"]["runs-on"]
        self.assertEqual(evaluate(gate_runs_on, same_pr), "ubuntu-latest")
        self.assertEqual(evaluate(gate_runs_on, fork_pr), "ubuntu-latest")
        self.assertEqual(evaluate(gate_runs_on, deleted_fork_pr), "ubuntu-latest")

        # Negative control: stripping the head.repo guard leaks self-hosted to fork PRs.
        unguarded = self.ci["jobs"]["check"]["runs-on"].replace(
            "&& github.event.pull_request.head.repo.full_name == github.repository", ""
        )
        self.assertEqual(evaluate(unguarded, fork_pr), ARM64_PR_LABELS)

    def test_check_workflows_check_pr_matches_updated_ci(self):
        # Negative control 5 (#2043): check_workflows_check_pr STEPS must drop the removed light step.
        import check_workflows_check_pr

        self.assertNotIn("Light static checks (PR to main)", check_workflows_check_pr.STEPS)
        self.assertEqual(check_workflows_check_pr.step_messages(self.ci), [])
        self.assertEqual(check_workflows_check_pr.job_messages(self.ci), [])


class QuintNetReport(unittest.TestCase):
    """The push net names the failed part, the PR and the switch (#1786)."""

    actions_user = {"id": 41898282, "login": "github-actions[bot]"}

    def report_run(
        self, run_id, jobs, annotations, *, issues=None, attempt=1, status=0, sha="a" * 40, create_error_part=None
    ):
        repo = "fraktor-io/fraktor-rs"
        issues = {} if issues is None else issues
        created = []
        responses = {
            f"repos/{repo}/actions/runs/{run_id}/attempts/{attempt}/jobs": [{"total_count": len(jobs), "jobs": jobs}],
            f"repos/{repo}/actions/workflows/ci.yml/runs": {"workflow_runs": []},
        }
        for job_id, messages in annotations.items():
            endpoint = f"repos/{repo}/check-runs/{job_id}/annotations"
            if isinstance(messages, subprocess.SubprocessError):
                responses[endpoint] = messages
            else:
                responses[endpoint] = [
                    [{"path": ".github", "annotation_level": "failure", "message": message} for message in messages]
                ]

        def fake_gh(*args, timeout=None):
            if args[:2] == ("issue", "create"):
                title = args[args.index("--title") + 1]
                if create_error_part and create_error_part in title:
                    raise subprocess.CalledProcessError(1, "gh issue create")
                number = max(issues, default=0) + 1
                body = args[args.index("--body") + 1]
                issues[number] = {
                    "body": body,
                    "title": title,
                    "state": "open",
                    "user": self.actions_user,
                    "comments": [],
                }
                created.append(body)
                return f"https://github.com/{repo}/issues/{number}"
            if args[:2] == ("issue", "comment"):
                number = int(args[2])
                issues[number].setdefault("comments", []).append(args[args.index("--body") + 1])
                return f"https://github.com/{repo}/issues/{number}#issuecomment-1"
            if args[-2:] == ("--jq", ".commit.message"):
                return "Merge (#123)"
            endpoint, _, query = args[-1].partition("?")
            if endpoint == f"repos/{repo}/issues":
                return json.dumps(
                    [
                        [
                            {
                                "number": number,
                                **issue,
                                "comments": len(issue.get("comments", [])) + len(issue.get("other_comments", [])),
                            }
                            for number, issue in sorted(issues.items())
                            if "state=open" not in query or issue["state"] == "open"
                        ]
                    ]
                )
            if "/issues/" in endpoint and endpoint.endswith("/comments"):
                issue = issues[int(endpoint.split("/")[-2])]
                if issue.get("comments_error"):
                    raise subprocess.CalledProcessError(1, "gh api")
                own = [{"body": comment, "user": self.actions_user} for comment in issue.get("comments", [])]
                return json.dumps([own + issue.get("other_comments", [])])
            response = responses[endpoint]
            if isinstance(response, subprocess.SubprocessError):
                raise response
            return json.dumps(response)

        env = {
            "GITHUB_REPOSITORY": repo,
            "RUN_ID": str(run_id),
            "RUN_ATTEMPT": str(attempt),
            "RUN_URL": f"https://github.com/{repo}/actions/runs/{run_id}",
            "HEAD_SHA": sha,
        }
        with (
            patch.dict(os.environ, env),
            patch.object(quint_net_report, "gh", side_effect=fake_gh),
            patch("sys.stdout"),
            patch("sys.stderr"),
        ):
            self.assertEqual(quint_net_report.main(), status)
        return created

    def cancelled_job(self, name, job_id, runner_id, started, completed):
        return {
            "id": job_id,
            "name": name,
            "conclusion": "cancelled",
            "runner_id": runner_id,
            "started_at": started,
            "completed_at": completed,
        }

    def test_reports_the_two_december_11_spec_timeouts(self):
        # Fields captured from each attempt's Jobs API and its job's Checks API.
        runs = (
            (48727941304, 149792383637, 1000080811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z"),
            (48733048763, 149806781668, 1000081042, "2026-12-11T07:02:35Z", "2026-12-11T07:22:51Z"),
        )
        for run_id, job_id, runner_id, started, completed in runs:
            with self.subTest(run=run_id):
                jobs = [self.cancelled_job("quint (specs)", job_id, runner_id, started, completed)]
                messages = ["The job has exceeded the maximum execution time of 20m0s", "The operation was canceled."]
                issues = self.report_run(run_id, jobs, {job_id: messages})
                self.assertEqual(len(issues), 1)
                self.assertIn("- quint (specs)（時間切れ）", issues[0])

    def test_reuses_an_open_issue_for_the_same_timeout_across_commits(self):
        issues = {}
        first = self.cancelled_job(
            "quint (specs)", 150270843445, 1000085701, "2026-12-11T20:12:58Z", "2026-12-11T20:33:13Z"
        )
        second = self.cancelled_job(
            "quint (specs)", 150309442091, 1000086086, "2026-12-11T21:15:45Z", "2026-12-11T21:36:00Z"
        )
        messages = ["The job has exceeded the maximum execution time of 20m0s", "The operation was canceled."]
        first_sha = "0f392666d84c4b05b0fbe92b47bc071de65468b7"
        second_sha = "14f60d9aa9b2fd535c89429b6a1752091eb3801c"
        created = self.report_run(48865076817, [first], {first["id"]: messages}, issues=issues, sha=first_sha)
        created += self.report_run(48873353399, [second], {second["id"]: messages}, issues=issues, sha=second_sha)

        self.assertEqual(len(created), 1, "one issue should cover both commits")
        self.assertEqual(issues[1]["body"], created[0])
        (comment,) = issues[1]["comments"]
        self.assertIn(second_sha, comment)
        self.assertIn("/actions/runs/48873353399/attempts/1", comment)
        self.assertIn("- quint (specs)（時間切れ）", comment)

    def test_does_not_report_the_push_replaced_by_run_48727941304(self):
        # The attempt's Jobs API returned total_count=0 before any job was assigned.
        self.assertEqual(self.report_run(48727232529, [], {}), [])

    def test_reports_a_fixture_job_using_its_historical_ten_minute_limit(self):
        job_id = 146609039704
        job = self.cancelled_job("quint (fixtures)", job_id, 1000051976, "2026-12-07T11:47:06Z", "2026-12-07T11:57:20Z")
        messages = ["The job has exceeded the maximum execution time of 10m0s"]
        issues = self.report_run(47809698176, [job], {job_id: messages})
        self.assertEqual(len(issues), 1)
        self.assertIn("- quint (fixtures)（時間切れ）", issues[0])

    def test_does_not_report_a_running_job_cancelled_by_a_person(self):
        job_id = 145572730094
        job = self.cancelled_job("quint (specs)", job_id, 1000022812, "2026-12-05T06:21:26Z", "2026-12-05T06:27:50Z")
        messages = ["The run was canceled by @j5ik2o.", "The operation was canceled."]
        self.assertEqual(self.report_run(47487594773, [job], {job_id: messages}), [])
        job["completed_at"] = "2026-12-05T06:41:42Z"
        self.assertEqual(self.report_run(47487594773, [job], {job_id: messages}), [])

    def test_timeout_annotation_requires_the_job_to_reach_the_limit(self):
        job_id = 145572730094
        job = self.cancelled_job("quint (specs)", job_id, 1000022812, "2026-12-05T06:21:26Z", "2026-12-05T06:27:50Z")
        messages = ["The job has exceeded the maximum execution time of 20m0s"]
        self.assertEqual(self.report_run(47487594773, [job], {job_id: messages}), [])

    def test_replays_each_attempt_at_most_once(self):
        issues = {}
        run_id, job_id = 48727941304, 149792383637
        timeout = self.cancelled_job("quint (mbt)", job_id, 1000080811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z")
        annotations = {job_id: ["The job has exceeded the maximum execution time of 20m0s"]}
        self.report_run(run_id, [timeout], annotations, issues=issues)
        for _ in range(2):
            self.assertEqual(self.report_run(run_id, [timeout], annotations, issues=issues), [])
            self.assertEqual(self.report_run(run_id, [timeout], annotations, issues=issues, attempt=2), [])
        (comment,) = issues[1]["comments"]
        self.assertIn(f"/actions/runs/{run_id}/attempts/2", comment)
        self.assertIn("- quint (mbt)（時間切れ）", comment)

    def test_reuses_the_existing_2541_receipt_even_if_the_title_was_edited(self):
        issue = {
            "title": "specs の時間切れを調べる",
            "state": "open",
            "user": self.actions_user,
            "body": "<!-- quint-net https://github.com/fraktor-io/fraktor-rs/actions/"
            "runs/48865076817/attempts/1 timeout quint%20%28specs%29 -->",
        }
        job_id = 150309442091
        timeout = self.cancelled_job(
            "quint (specs)", job_id, 1000086086, "2026-12-11T21:15:45Z", "2026-12-11T21:36:00Z"
        )
        annotations = {job_id: ["The job has exceeded the maximum execution time of 20m0s"]}
        created = self.report_run(48873353399, [timeout], annotations, issues={2541: issue})
        self.assertEqual(created, [])
        (comment,) = issue["comments"]
        self.assertIn("/actions/runs/48873353399/attempts/1", comment)

    def test_opens_separate_issues_for_different_parts_or_reasons(self):
        issues = {}
        timeout = self.cancelled_job("quint (specs)", 9, 1, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z")
        annotations = {9: ["The job has exceeded the maximum execution time of 20m0s"]}
        self.report_run(1, [timeout], annotations, issues=issues)
        other_part = {**timeout, "name": "quint (fixtures)"}
        failure = {"name": "quint (specs)", "conclusion": "failure"}
        timeout_body, failure_body = self.report_run(2, [other_part, failure], annotations, issues=issues)

        self.assertIn("- quint (fixtures)（時間切れ）", timeout_body)
        self.assertIn("- quint (specs)\n", failure_body)
        self.assertIn("MERGE_GROUP_SELECTIVE = False", failure_body)
        self.assertEqual(issues[1]["comments"], [])

    def test_a_closed_issue_does_not_absorb_a_new_occurrence(self):
        issues = {}
        failure = {"name": "quint (specs)", "conclusion": "failure"}
        self.report_run(1, [failure], {}, issues=issues)
        issues[1]["state"] = "closed"
        self.assertEqual(len(self.report_run(2, [failure], {}, issues=issues)), 1)
        self.assertEqual(issues[1]["comments"], [])

    def test_an_already_reported_attempt_does_not_reopen_a_closed_issue(self):
        issues = {}
        failure = {"name": "quint (specs)", "conclusion": "failure"}
        self.report_run(1, [failure], {}, issues=issues)
        self.report_run(1, [failure], {}, issues=issues, attempt=2, sha="b" * 40)
        issues[1]["state"] = "closed"

        self.assertEqual(self.report_run(1, [failure], {}, issues=issues), [])
        self.assertEqual(self.report_run(1, [failure], {}, issues=issues, attempt=2, sha="b" * 40), [])
        self.assertEqual(issues[1]["state"], "closed")
        self.assertEqual(len(issues[1]["comments"]), 1)

    def test_reuses_the_jobs_in_the_body_of_an_open_legacy_issue(self):
        run_url = "https://github.com/fraktor-io/fraktor-rs/actions/runs/1/attempts/1"
        issue = {
            "state": "open",
            "user": self.actions_user,
            "body": (
                f"<!-- quint-net {run_url} failure quint%20%28specs%29 -->\n"
                f"<!-- quint-net {run_url} failure quint%20%28fixtures%29 -->"
            ),
        }
        jobs = [{"name": name, "conclusion": "failure"} for name in ("quint (specs)", "quint (fixtures)")]

        self.assertEqual(self.report_run(2, jobs, {}, issues={1: issue}, sha="b" * 40), [])
        self.assertEqual(len(issue["comments"]), 2)

    def test_a_failed_issue_creation_does_not_stop_creating_a_different_part(self):
        issues = {}
        specs = {"name": "quint (specs)", "conclusion": "failure"}
        fixtures = {"name": "quint (fixtures)", "conclusion": "failure"}

        (created,) = self.report_run(
            1, [fixtures, specs], {}, issues=issues, status=1, create_error_part="quint (fixtures)"
        )
        self.assertIn("- quint (specs)\n", created)
        (retried,) = self.report_run(1, [fixtures, specs], {}, issues=issues)
        self.assertIn("- quint (fixtures)\n", retried)
        self.assertEqual(issues[1]["comments"], [])

    def test_a_receipt_on_any_matching_open_issue_suppresses_replay(self):
        failure = {"name": "quint (specs)", "conclusion": "failure"}
        oldest, duplicate = {}, {}
        self.report_run(1, [failure], {}, issues=oldest)
        self.report_run(2, [failure], {}, issues=duplicate)
        self.report_run(2, [failure], {}, issues=duplicate, attempt=2)
        issues = {1: oldest[1], 2: duplicate[1]}

        for attempt in (1, 2):
            with self.subTest(attempt=attempt):
                self.assertEqual(self.report_run(2, [failure], {}, issues=issues, attempt=attempt), [])
                self.assertEqual(issues[1]["comments"], [])
        self.report_run(3, [failure], {}, issues=issues)
        self.assertEqual(len(issues[1]["comments"]), 1)
        self.assertEqual(len(issues[2]["comments"]), 1)

    def test_a_legacy_comment_on_the_same_commit_suppresses_replay(self):
        issues = {}
        specs = {"name": "quint (specs)", "conclusion": "failure"}
        fixtures = {"name": "quint (fixtures)", "conclusion": "failure"}
        self.report_run(1, [specs], {}, issues=issues)
        marker = "<!-- quint-net https://github.com/fraktor-io/fraktor-rs/actions/runs/1/attempts/2 failure quint%20%28fixtures%29 -->"
        issues[1]["comments"].append(marker)

        self.assertEqual(self.report_run(1, [fixtures], {}, issues=issues, attempt=2), [])
        self.assertEqual(issues[1]["comments"], [marker])
        (new_report,) = self.report_run(1, [fixtures], {}, issues=issues, attempt=3)
        self.assertIn("- quint (fixtures)\n", new_report)

    def test_an_unreadable_issue_does_not_stop_reporting_a_different_part(self):
        issues = {}
        specs = {"name": "quint (specs)", "conclusion": "failure"}
        fixtures = {"name": "quint (fixtures)", "conclusion": "failure"}
        self.report_run(1, [specs], {}, issues=issues)
        issues[1]["comments_error"] = True

        (new_report,) = self.report_run(2, [specs, fixtures], {}, issues=issues, sha="b" * 40, status=1)
        self.assertIn("- quint (fixtures)\n", new_report)
        self.assertEqual(issues[1]["comments"], [])
        del issues[1]["comments_error"]
        self.assertEqual(self.report_run(2, [specs, fixtures], {}, issues=issues, sha="b" * 40), [])
        self.assertEqual(len(issues[1]["comments"]), 1)

    def test_annotation_error_reports_known_results_and_retries_the_missing_result(self):
        issues = {}
        run_id, job_id = 48727941304, 149792383637
        failure = {"name": "quint (fixtures)", "conclusion": "failure"}
        timeout = self.cancelled_job(
            "quint (specs)", job_id, 1000080811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z"
        )
        jobs = [failure, timeout]
        created = self.report_run(
            run_id, jobs, {job_id: subprocess.CalledProcessError(1, "gh api")}, issues=issues, status=1
        )
        self.assertEqual(len(created), 1)
        self.assertIn("- quint (fixtures)", created[0])
        self.assertNotIn("quint (specs)（時間切れ）", created[0])
        annotations = {job_id: ["The job has exceeded the maximum execution time of 20m0s"]}
        (timeout_body,) = self.report_run(run_id, jobs, annotations, issues=issues)
        self.assertIn("- quint (specs)（時間切れ）", timeout_body)
        self.assertNotIn("- quint (fixtures)", timeout_body)
        self.assertEqual(self.report_run(run_id, jobs, annotations, issues=issues), [])
        self.assertEqual(issues[1]["comments"], [])
        self.assertEqual(issues[2]["comments"], [])

    def test_unknown_cancellation_fails_without_creating_an_issue(self):
        job_id = 149792383637
        job = self.cancelled_job("quint (specs)", job_id, 1000080811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z")
        error = subprocess.CalledProcessError(1, "gh api")
        self.assertEqual(self.report_run(48727941304, [job], {job_id: error}, status=1), [])

    def test_annotation_timeout_preserves_a_confirmed_normal_failure(self):
        job_id = 149792383637
        cancelled = self.cancelled_job(
            "quint (specs)", job_id, 1000080811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z"
        )
        failed = {"name": "quint (fixtures)", "conclusion": "failure"}
        error = subprocess.TimeoutExpired("gh api", 15)
        issues = self.report_run(48727941304, [cancelled, failed], {job_id: error}, status=1)
        self.assertEqual(len(issues), 1)
        self.assertIn("- quint (fixtures)\n", issues[0])
        self.assertNotIn("quint (specs)（時間切れ）", issues[0])

    def test_annotation_subprocess_has_a_short_deadline(self):
        job = self.cancelled_job("quint (specs)", 9, 1, "2026-12-11T00:00:00Z", "2026-12-11T00:20:15Z")
        response = subprocess.CompletedProcess(["gh", "api"], 0, stdout="[[]]")
        with patch.object(quint_net_report.subprocess, "run", return_value=response) as run:
            self.assertFalse(quint_net_report.timed_out("fraktor-io/fraktor-rs", job))
        timeout = run.call_args.kwargs.get("timeout") or 0
        self.assertGreater(timeout, 0)
        self.assertLessEqual(timeout, 30)

    def test_a_comment_from_another_author_cannot_suppress_a_normal_failure(self):
        run_id = 48727941304
        issues = {}
        failure = {"name": "quint (fixtures)", "conclusion": "failure"}
        self.report_run(run_id, [failure], {}, issues=issues)
        (foreign_text,) = self.report_run(run_id, [failure], {}, attempt=2)
        issues[1]["other_comments"] = [{"body": foreign_text, "user": {"id": 123}}]
        self.assertEqual(self.report_run(run_id, [failure], {}, issues=issues, attempt=2), [])
        (comment,) = issues[1]["comments"]
        self.assertIn("- quint (fixtures)\n", comment)
        self.assertIn("MERGE_GROUP_SELECTIVE = False", comment)

    def test_a_non_actions_issue_cannot_suppress_a_normal_failure(self):
        run_id = 48727941304
        issues = {}
        failure = {"name": "quint (fixtures)", "conclusion": "failure"}
        self.report_run(run_id, [failure], {}, issues=issues)
        issues[1]["user"] = {"id": 123}
        self.assertEqual(len(self.report_run(run_id, [failure], {}, issues=issues)), 1)

    def test_first_attempt_already_named_in_a_legacy_issue_is_not_reposted(self):
        run_id = 48727941304
        issue = {
            "state": "open",
            "user": self.actions_user,
            "body": f"# 起票のきっかけ\nmain への push の CI（https://github.com/fraktor-io/fraktor-rs/actions/runs/{run_id}）で、"
            "次のジョブが落ちた。#1786 の網が拾った。\n- CI / quint (specs)\n\n# 再現手順",
        }
        failure = {"name": "quint (specs)", "conclusion": "failure"}
        self.assertEqual(self.report_run(run_id, [failure], {}, issues={1: issue}), [])
        self.assertEqual(issue.get("comments", []), [])

    def test_only_failures_of_the_net_parts_are_reported(self):
        jobs = [
            {"name": "quint (specs)", "conclusion": "failure"},
            {"name": "quint (fixtures)", "conclusion": "success"},
            {"name": "quint (mbt)", "conclusion": "failure"},
            {"name": "check", "conclusion": "failure"},
        ]
        self.assertEqual(quint_net_report.failed_parts(jobs), ["quint (specs)"])
        self.assertEqual(quint_net_report.failed_parts(jobs[1:]), [])

    def test_failures_of_the_shards_of_a_net_part_are_reported(self):
        # specs and fixtures run as shards since #2541; the names before it matched only by suffix.
        jobs = [
            {"name": "Run CI / quint (specs 3/3)", "conclusion": "failure"},
            {"name": "quint (fixtures 2/2)", "conclusion": "failure"},
            {"name": "quint (specs 2/3)", "conclusion": "success"},
            {"name": "quint (mbt)", "conclusion": "failure"},
        ]
        self.assertEqual(quint_net_report.failed_parts(jobs), ["Run CI / quint (specs 3/3)", "quint (fixtures 2/2)"])
        before = [
            job["name"]
            for job in jobs
            if job["conclusion"] == "failure" and job["name"].endswith(quint_net_report.NET_PARTS)
        ]
        self.assertEqual(before, [])
        self.assertEqual(quint_net_report.quint_part("Run CI / quint (specs 10/12)"), "quint (specs)")
        self.assertEqual(quint_net_report.quint_part("quint (mbt)"), "quint (mbt)")
        self.assertEqual(quint_net_report.quint_part("check"), "check")

    def test_reports_a_timeout_of_a_spec_shard(self):
        job_id = 149792383637
        job = self.cancelled_job(
            "quint (specs 2/2)", job_id, 1000080811, "2026-12-11T06:29:18Z", "2026-12-11T06:49:35Z"
        )
        messages = ["The job has exceeded the maximum execution time of 20m0s"]
        issues = self.report_run(48727941304, [job], {job_id: messages})
        self.assertEqual(len(issues), 1)
        self.assertIn("- quint (specs)（時間切れ）", issues[0])

    def test_failures_of_both_shards_of_a_part_share_one_issue(self):
        # The issue is per part and reason (#2556), whichever shard failed (#2541).
        jobs = [
            {"name": "quint (specs 1/2)", "conclusion": "failure"},
            {"name": "quint (specs 2/2)", "conclusion": "failure"},
        ]
        issues = self.report_run(2541, jobs, {})
        self.assertEqual(len(issues), 1)
        self.assertIn("- quint (specs)\n", issues[0])

    def test_reports_a_mutants_failure_with_the_merge_group_recovery(self):
        jobs = [{"name": "quint (mutants)", "conclusion": "failure"}]
        issues = self.report_run(2515, jobs, {})
        self.assertEqual(len(issues), 1)
        self.assertIn("- quint (mutants)\n", issues[0])
        self.assertIn("MERGE_GROUP_SELECTIVE = False", issues[0])

    def test_reports_a_mutants_job_that_reached_its_five_minute_limit(self):
        job = self.cancelled_job("quint (mutants)", 9, 1, "2026-12-11T00:00:00Z", "2026-12-11T00:05:15Z")
        annotations = {9: ["The job has exceeded the maximum execution time of 5m0s"]}
        issues = self.report_run(2515, [job], annotations)
        self.assertEqual(len(issues), 1)
        self.assertIn("- quint (mutants)（時間切れ）", issues[0])

    def test_the_pr_comes_from_the_squash_title(self):
        self.assertEqual(quint_net_report.pr_number("ci: x (#1786) (#1790)\n\nbody (#1)"), "1790")
        self.assertIsNone(quint_net_report.pr_number("no number"))

    def test_the_issue_names_the_switch_line(self):
        text = (ROOT / quint_net_report.SWITCH_FILE).read_text(encoding="utf-8")
        line = quint_net_report.switch_line(text)
        self.assertIsNotNone(line)
        self.assertRegex(text.splitlines()[line - 1], quint_net_report.SWITCH)
        self.assertEqual(quint_net_report.switch_line("x = 1\nMERGE_GROUP_SELECTIVE = False\n"), 2)
        commits = quint_net_report.commit_range("b" * 40, [("c" * 40, "x (#1789)"), ("a" * 40, "y (#1790)")])
        issue = quint_net_report.body("a" * 40, "https://run", ("quint (specs)", "failure"), "1790", line, commits)
        self.assertIn(f"{quint_net_report.SWITCH_FILE}` の {line} 行目", issue)
        self.assertIn("MERGE_GROUP_SELECTIVE = False", issue)
        self.assertIn("#1790", issue)
        for heading in (
            "起票のきっかけ",
            "再現手順",
            "期待される動作",
            "実際の動作",
            "影響範囲",
            "受け入れ条件",
            "やらないこと",
            "検証方法・完了の証拠",
            "制約",
        ):
            self.assertIn(f"# {heading}\n", issue)

    def test_the_issue_lists_the_commits_since_the_last_green_push(self):
        commits = [("c" * 40, "x (#1789)"), ("a" * 40, "y (#1790)")]
        issue = quint_net_report.body(
            "a" * 40,
            "https://run",
            ("quint (specs)", "failure"),
            "1790",
            3,
            quint_net_report.commit_range("b" * 40, commits),
        )
        self.assertIn("最後に緑だった main は bbbbbbbbb。そこから落ちたコミットまでの 2 本", issue)
        self.assertIn("- ccccccccc x (#1789)", issue)
        self.assertIn("- aaaaaaaaa y (#1790)", issue)
        self.assertIn("範囲は分からない", quint_net_report.commit_range(None, []))

    def test_the_range_reads_every_page_and_an_unread_range_is_unknown(self):
        pages = {
            1: [{"sha": f"{i:040x}", "commit": {"message": f"c{i} (#{i})\nbody"}} for i in range(100)],
            2: [{"sha": f"{i:040x}", "commit": {"message": f"c{i} (#{i})"}} for i in range(100, 130)],
        }

        def fake_gh(*args):
            page = int(args[-1].rsplit("page=", 1)[1])
            return json.dumps({"commits": pages[page]})

        original = quint_net_report.gh
        self.addCleanup(setattr, quint_net_report, "gh", original)
        quint_net_report.gh = fake_gh
        commits = quint_net_report.commits_between("o/r", "b" * 40, "a" * 40)
        self.assertEqual(len(commits), 130)
        self.assertEqual(commits[-1], (f"{129:040x}", "c129 (#129)"))

        def failing_gh(*args):
            raise subprocess.CalledProcessError(1, "gh")

        quint_net_report.gh = failing_gh
        self.assertIsNone(quint_net_report.commits_between("o/r", "b" * 40, "a" * 40))
        self.assertIn("一覧は読めなかった", quint_net_report.commit_range("b" * 40, None))

    def test_the_net_runs_after_the_push_run_of_ci(self):
        workflow = load("quint-net.yml")
        self.assertEqual(
            workflow["on"]["workflow_run"], {"workflows": ["CI"], "types": ["completed"], "branches": ["main"]}
        )
        job = workflow["jobs"]["report"]
        cases = (
            ("push", "main", "failure", True),
            ("push", "main", "cancelled", True),
            ("push", "main", "success", False),
            ("push", "other", "cancelled", False),
            ("workflow_dispatch", "main", "cancelled", False),
            ("merge_group", "main", "cancelled", False),
        )
        for event, branch, conclusion, runs in cases:
            with self.subTest(event=event, branch=branch, conclusion=conclusion):
                run = {"event": event, "head_branch": branch, "conclusion": conclusion}
                context = {"github": {"event": {"workflow_run": run}}}
                self.assertEqual(evaluate(job["if"], context), runs)
        self.assertEqual(workflow["permissions"], {})
        self.assertEqual(
            job["permissions"], {"actions": "read", "checks": "read", "contents": "read", "issues": "write"}
        )
        # Replays use the event's attempt and all reports take turns, including different commits.
        self.assertEqual(job["steps"][-1]["env"]["RUN_ATTEMPT"], "${{ github.event.workflow_run.run_attempt }}")
        self.assertEqual(job["concurrency"], {"group": "quint-net", "queue": "max"})
        self.assertIn("/attempts/{attempt}/jobs", (ROOT / "scripts/quint_net_report.py").read_text(encoding="utf-8"))
        self.assertNotIn(
            "issues", {k for k, v in load("ci.yml")["jobs"].get("quint", {}).get("permissions", {}).items()}
        )


def check_limit_agrees(job: dict) -> bool:
    """The warning's limit is the job's own limit."""
    return str(job["env"]["CHECK_TIMEOUT_MINUTES"]) == str(job["timeout-minutes"])


class CheckTimeLimit(unittest.TestCase):
    def test_the_warning_uses_the_jobs_limit(self):
        self.assertTrue(check_limit_agrees(load("ci.yml")["jobs"]["check"]))

    def test_a_limit_changed_on_one_side_is_caught(self):
        job = dict(load("ci.yml")["jobs"]["check"])
        job["timeout-minutes"] = int(job["timeout-minutes"]) + 1
        self.assertFalse(check_limit_agrees(job))

    def test_the_last_step_warns_past_half_of_the_limit(self):
        steps = load("ci.yml")["jobs"]["check"]["steps"]
        self.assertEqual(steps[0]["name"], "Record the job's start")
        self.assertEqual(steps[-1]["name"], "Run time against the limit")
        self.assertIn("elapsed * 2 > limit", steps[-1]["run"])


ARM64_LABELS = ["self-hosted", "linux", "ARM64", "fraktor"]
ARM64_PR_LABELS = ["self-hosted", "linux", "ARM64", "fraktor", "fraktor-pr"]
COMMON_LABELS = ["self-hosted", "linux", "fraktor"]
COMMON_PR_LABELS = ["self-hosted", "linux", "fraktor", "fraktor-pr"]


def ci_context(
    event: str,
    run_id: int = 7,
    attempt: int = 1,
    ref: str = "refs/heads/main",
    head_repo: str | None = "fraktor-io/fraktor-rs",
) -> dict:
    pr = {"number": PR, "head": {"repo": {"full_name": head_repo} if head_repo is not None else None}}
    return {
        "github": {
            "event_name": event,
            "run_id": str(run_id),
            "run_attempt": str(attempt),
            "ref": ref,
            "repository": "fraktor-io/fraktor-rs",
            "event": {"pull_request": pr, "merge_group": {"head_sha": "abc"}},
        }
    }


def ci_group(workflow: dict, context: dict) -> object:
    concurrency = workflow.get("concurrency")
    return evaluate(concurrency["group"], context) if concurrency else None


def push_runs_take_turns(workflow: dict) -> bool:
    """Two pushes to main share one group that never cancels the running one."""
    first, second = ci_group(workflow, ci_context("push", 1)), ci_group(workflow, ci_context("push", 2))
    return first is not None and first == second and not workflow["concurrency"].get("cancel-in-progress")


class PushToMainRunsTheNewestCommit(unittest.TestCase):
    def setUp(self):
        self.ci = load("ci.yml")

    def test_pushes_to_main_take_turns_without_cancelling_the_running_one(self):
        self.assertTrue(push_runs_take_turns(self.ci))

    def test_before_every_push_ran(self):
        before = dict(self.ci)
        del before["concurrency"]
        self.assertFalse(push_runs_take_turns(before))

    def test_a_rerun_of_a_push_run_never_replaces_the_newest_waiting_one(self):
        self.assertNotEqual(ci_group(self.ci, ci_context("push", 1, attempt=2)), "ci-push-main")
        self.assertNotEqual(
            ci_group(self.ci, ci_context("push", 1, attempt=2)), ci_group(self.ci, ci_context("push", 1, attempt=3))
        )

    def test_before_a_rerun_joined_the_push_group(self):
        before = {
            "concurrency": {
                "group": self.ci["concurrency"]["group"].replace(" && github.run_attempt == '1'", ""),
                "cancel-in-progress": False,
            }
        }
        self.assertNotEqual(before["concurrency"]["group"], self.ci["concurrency"]["group"])
        self.assertEqual(ci_group(before, ci_context("push", 1, attempt=2)), "ci-push-main")

    def test_called_and_other_runs_never_share_a_group(self):
        caller = load("main-pr-ci.yml")
        for event in ("pull_request", "merge_group", "workflow_dispatch"):
            first, second = ci_group(self.ci, ci_context(event, 1)), ci_group(self.ci, ci_context(event, 2))
            self.assertNotEqual(first, second, event)
            self.assertNotEqual(first, ci_group(self.ci, ci_context("push", 1)), event)
            self.assertNotEqual(first, evaluate(caller["concurrency"]["group"], ci_context(event, 1)), event)
        rerun = ci_group(self.ci, ci_context("merge_group", 1, attempt=2))
        self.assertNotEqual(rerun, ci_group(self.ci, ci_context("merge_group", 1)))


class MergeGroupGateTakesASelfHostedRunner(unittest.TestCase):
    def setUp(self):
        self.runs_on = {
            "gate": load("main-pr-ci.yml")["jobs"]["gate"]["runs-on"],
            "quint-parts": load("ci.yml")["jobs"]["quint-parts"]["runs-on"],
        }

    def test_a_merge_group_runs_them_self_hosted(self):
        for job, runs_on in self.runs_on.items():
            self.assertEqual(evaluate(runs_on, ci_context("merge_group")), COMMON_LABELS, job)

    def test_gate_uses_ubuntu_latest_for_pr_and_other_non_merge_group_events(self):
        runs_on = self.runs_on["gate"]
        self.assertEqual(evaluate(runs_on, ci_context("pull_request")), "ubuntu-latest")
        self.assertEqual(evaluate(runs_on, ci_context("pull_request", head_repo="fork/fraktor-rs")), "ubuntu-latest")
        self.assertEqual(evaluate(runs_on, ci_context("pull_request", head_repo=None)), "ubuntu-latest")
        for event in ("push", "workflow_dispatch"):
            self.assertEqual(evaluate(runs_on, ci_context(event)), "ubuntu-latest", event)

    def test_quint_parts_uses_fraktor_pr_for_same_repo_pr_and_github_otherwise(self):
        runs_on = self.runs_on["quint-parts"]
        self.assertEqual(evaluate(runs_on, ci_context("pull_request")), COMMON_PR_LABELS)
        self.assertEqual(evaluate(runs_on, ci_context("pull_request", head_repo="fork/fraktor-rs")), "ubuntu-latest")
        for event in ("push", "workflow_dispatch"):
            self.assertEqual(evaluate(runs_on, ci_context(event)), "ubuntu-latest", event)

    def test_a_manual_run_takes_the_merge_group_runner_only_when_asked(self):
        # The runner input measures quint as a merge group runs it (#2541); other events ignore it.
        ci = load("ci.yml")
        self.assertEqual(ci["on"]["workflow_dispatch"]["inputs"]["runner"]["default"], "ubuntu-latest")
        for job, part, labels, pr_labels in (
            ("quint-parts", None, COMMON_LABELS, COMMON_PR_LABELS),
            ("quint", "specs", COMMON_LABELS, COMMON_PR_LABELS),
            ("quint", "mbt", ARM64_LABELS, ARM64_PR_LABELS),
        ):
            runs_on = ci["jobs"][job]["runs-on"]
            matrix = {"matrix": {"part": part}}
            for runner, expected in (("fraktor", labels), ("ubuntu-latest", "ubuntu-latest")):
                context = {**ci_context("workflow_dispatch"), "inputs": {"runner": runner}, **matrix}
                self.assertEqual(evaluate(runs_on, context), expected, (job, part, runner))
            for event, expected in (("push", "ubuntu-latest"), ("merge_group", labels), ("pull_request", pr_labels)):
                context = {**ci_context(event), "inputs": {"runner": "fraktor"}, **matrix}
                self.assertEqual(evaluate(runs_on, context), expected, (job, part, event))

    def test_before_the_merge_group_queued_behind_github(self):
        self.assertNotEqual(evaluate("ubuntu-latest", ci_context("merge_group")), ARM64_LABELS)
        pre_2081_gate = (
            "${{ github.event_name == 'merge_group'"
            ' && fromJSON(\'["self-hosted", "linux", "ARM64", "fraktor"]\')'
            " || (github.event_name == 'pull_request'"
            " && github.event.pull_request.head.repo.full_name == github.repository"
            ' && fromJSON(\'["self-hosted", "linux", "ARM64", "fraktor", "fraktor-pr"]\')'
            " || 'ubuntu-latest') }}"
        )
        self.assertEqual(evaluate(pre_2081_gate, ci_context("pull_request")), ARM64_PR_LABELS)
        self.assertEqual(evaluate(pre_2081_gate, ci_context("merge_group")), ARM64_LABELS)


INDEPENDENT = "architecture-independent"
ARM64_ONLY = "ARM64-only"
APALACHE = "Apalache on the JVM; the action keys its cache with runner.arch"
QUINT = "quint on node; its evaluator is pinned per architecture"

# Every self-hosted job, or matrix row of one, picks a side (#598). An
# architecture-independent job asks for no CPU label, so the ARM64 slots and
# the x64 slot both take it; an ARM64-only job keeps asking for ARM64. A key is
# (workflow, job, row), where row is the matrix value runs-on reads, or "".
SELF_HOSTED_RUNNERS = {
    ("ci.yml", "check", ""): (ARM64_ONLY, "builds and runs the Rust workspace tests; #167 keeps Rust tests on ARM64"),
    ("ci.yml", "fast-gates", ""): (ARM64_ONLY, "python tests build Rust, and check:aislop runs cargo clippy"),
    ("ci.yml", "quint-parts", ""): (INDEPENDENT, "a python script picks the quint parts"),
    ("ci.yml", "quint", "specs"): (INDEPENDENT, QUINT),
    ("ci.yml", "quint", "fixtures"): (INDEPENDENT, QUINT),
    ("ci.yml", "quint", "mutants"): (INDEPENDENT, QUINT),
    ("ci.yml", "quint", "mbt"): (ARM64_ONLY, "replays the traces with native Rust tests (cargo test)"),
    ("ci.yml", "no-std-reentry", ""): (ARM64_ONLY, "native Rust tests (cargo test)"),
    ("ci.yml", "kernel-no-std", ""): (ARM64_ONLY, "native Rust tests (cargo test)"),
    ("ci.yml", "execution-host-link-check", "ubuntu-latest"): (ARM64_ONLY, "links with the host linker"),
    ("ci.yml", "embedded-link-check", ""): (ARM64_ONLY, "builds Rust and its build scripts on the host"),
    ("ci.yml", "fsm-timer-scan-coverage", ""): (ARM64_ONLY, "coverage counts of a native test binary"),
    ("ci.yml", "condition-one-coverage", ""): (ARM64_ONLY, "coverage counts of a native test binary"),
    ("main-pr-ci.yml", "gate", ""): (INDEPENDENT, "a shell step reads the job results"),
    ("quint-verify.yml", "quint-verify-pr", ""): (INDEPENDENT, APALACHE),
    ("quint-verify.yml", "quint-verify-full-changed", ""): (INDEPENDENT, APALACHE),
    ("quint-verify.yml", "quint-time-margin", ""): (INDEPENDENT, "a python script reads the job logs"),
    ("quint-verify.yml", "quint-verify-full", ""): (INDEPENDENT, APALACHE),
    ("lean-verify.yml", "verify", ""): (ARM64_ONLY, "the fraktor-lean slot, whose image carries the Lean toolchain"),
}

# The matrix rows whose value runs-on reads; quint's matrix is built by ci_quint_parts.
RUNNER_ROWS = {
    ("ci.yml", "quint"): ("part", [part for part, _, _ in ci_quint_parts.PARTS]),
    ("ci.yml", "execution-host-link-check"): ("os", None),
}


def runner_contexts() -> list[tuple[str, dict]]:
    contexts = []
    for event in ("pull_request", "merge_group", "push", "schedule"):
        contexts.append((event, {**ci_context(event), "inputs": {"jobs": "all", "runner": "ubuntu-latest"}}))
    for runner in ("fraktor", "ubuntu-latest"):
        contexts.append(("workflow_dispatch", {**ci_context("workflow_dispatch"), "inputs": {"runner": runner}}))
    fork = ci_context("pull_request", head_repo="fork/fraktor-rs")
    contexts.append(("fork pull_request", {**fork, "inputs": {"jobs": "all"}}))
    return contexts


def runner_rows(workflow: str, job_id: str, job: dict) -> list[tuple[str, dict]]:
    if (workflow, job_id) not in RUNNER_ROWS:
        return [("", {})]
    key, values = RUNNER_ROWS[(workflow, job_id)]
    return [(value, {key: value}) for value in values or job["strategy"]["matrix"][key]]


def runner_label_gaps(workflows: dict[str, dict]) -> list[str]:
    """Each self-hosted runner a job can ask for, checked against its side."""
    gaps, seen = [], set()
    for workflow, document in workflows.items():
        for job_id, job in document.get("jobs", {}).items():
            runs_on = job.get("runs-on")
            if "self-hosted" not in str(runs_on):
                continue
            for row, matrix in runner_rows(workflow, job_id, job):
                key = (workflow, job_id, row)
                side = SELF_HOSTED_RUNNERS.get(key, (None, ""))[0]
                contexts = runner_contexts() if isinstance(runs_on, str) else [("every event", {})]
                for event, context in contexts:
                    labels = evaluate(runs_on, {**context, "matrix": matrix}) if context else runs_on
                    if not isinstance(labels, list) or "self-hosted" not in labels:
                        continue
                    seen.add(key)
                    name = f"{workflow} {job_id}{f' ({row})' if row else ''} on {event}"
                    if side is None:
                        gaps.append(f"{name}: self-hosted job without a side in SELF_HOSTED_RUNNERS")
                        break
                    if event.startswith("fork"):
                        gaps.append(f"{name}: a fork PR reaches a self-hosted runner")
                    if "X64" in labels:
                        gaps.append(f"{name}: asks for X64")
                    if side == ARM64_ONLY and "ARM64" not in labels:
                        gaps.append(f"{name}: ARM64-only job does not ask for ARM64")
                    if side == INDEPENDENT and "ARM64" in labels:
                        gaps.append(f"{name}: architecture-independent job asks for ARM64")
                    pool_event = event in ("pull_request", "merge_group") and "fraktor" in labels
                    if pool_event and ("fraktor-pr" in labels) != (event == "pull_request"):
                        gaps.append(f"{name}: fraktor-pr must be asked for on pull_request only")
    unseen = SELF_HOSTED_RUNNERS.keys() - seen
    gaps += [f"{' '.join(key)}: listed in SELF_HOSTED_RUNNERS but never self-hosted" for key in sorted(unseen)]
    return gaps


class SelfHostedJobsPickAnArchitecture(unittest.TestCase):
    def setUp(self):
        self.workflows = all_workflows()

    def test_every_self_hosted_job_asks_for_the_labels_of_its_side(self):
        self.assertEqual(runner_label_gaps(self.workflows), [])

    def test_the_independent_jobs_take_the_common_pool(self):
        for (workflow, job_id, row), (side, _) in SELF_HOSTED_RUNNERS.items():
            runs_on = self.workflows[workflow]["jobs"][job_id]["runs-on"]
            if side != INDEPENDENT or not isinstance(runs_on, str):
                continue
            matrix = {"part": row} if row else {}
            with self.subTest(workflow=workflow, job=job_id, row=row):
                self.assertEqual(evaluate(runs_on, {**ci_context("merge_group"), "matrix": matrix}), COMMON_LABELS)
                if workflow != "main-pr-ci.yml":
                    pr = {**ci_context("pull_request"), "matrix": matrix}
                    self.assertEqual(evaluate(runs_on, pr), COMMON_PR_LABELS)

    def test_every_quint_part_picks_a_side(self):
        parts = {row for workflow, job_id, row in SELF_HOSTED_RUNNERS if job_id == "quint"}
        self.assertEqual(parts, {part for part, _, _ in ci_quint_parts.PARTS})

    def test_a_new_self_hosted_job_without_a_side_is_caught(self):
        self.workflows["ci.yml"]["jobs"]["new-job"] = {"runs-on": ["self-hosted", "linux", "fraktor"]}
        self.assertIn(
            "ci.yml new-job on every event: self-hosted job without a side in SELF_HOSTED_RUNNERS",
            runner_label_gaps(self.workflows),
        )

    def test_dropping_arm64_from_an_arm64_only_job_is_caught(self):
        job = self.workflows["ci.yml"]["jobs"]["check"]
        job["runs-on"] = job["runs-on"].replace('"ARM64", ', "")
        self.assertIn(
            "ci.yml check on merge_group: ARM64-only job does not ask for ARM64", runner_label_gaps(self.workflows)
        )

    def test_the_mbt_part_on_the_common_pool_is_caught(self):
        job = self.workflows["ci.yml"]["jobs"]["quint"]
        job["runs-on"] = job["runs-on"].replace("matrix.part == 'mbt'", "matrix.part == 'none'")
        self.assertIn(
            "ci.yml quint (mbt) on merge_group: ARM64-only job does not ask for ARM64",
            runner_label_gaps(self.workflows),
        )

    def test_before_598_the_independent_jobs_asked_for_arm64(self):
        before = (
            "${{ github.event_name == 'merge_group'"
            ' && fromJSON(\'["self-hosted", "linux", "ARM64", "fraktor"]\')'
            " || 'ubuntu-latest' }}"
        )
        self.workflows["main-pr-ci.yml"]["jobs"]["gate"]["runs-on"] = before
        self.assertEqual(
            runner_label_gaps(self.workflows),
            ["main-pr-ci.yml gate on merge_group: architecture-independent job asks for ARM64"],
        )

    def test_a_fork_pr_on_a_self_hosted_runner_is_caught(self):
        job = self.workflows["ci.yml"]["jobs"]["quint-parts"]
        job["runs-on"] = job["runs-on"].replace(
            "&& github.event.pull_request.head.repo.full_name == github.repository", ""
        )
        self.assertIn(
            "ci.yml quint-parts on fork pull_request: a fork PR reaches a self-hosted runner",
            runner_label_gaps(self.workflows),
        )


def queue_run(
    run_id: int,
    branch: str,
    created_at: str,
    event: str = "merge_group",
    status: str = "in_progress",
    name: str = "Main PR CI",
    conclusion: str | None = None,
) -> Run:
    if conclusion is None:
        return Run(run_id, name, event, status, branch, f"sha{run_id}", created_at)
    return Run(run_id, name, event, status, branch, f"sha{run_id}", created_at, conclusion)


GONE = "gh-readonly-queue/main/pr-1-aaa"
LIVE = "gh-readonly-queue/main/pr-2-bbb"
OWN = queue_run(9, "gh-readonly-queue/main/pr-3-ccc", "2026-12-07T08:00:00Z")


class FakeGitHub(GitHub):
    def __init__(
        self,
        runs,
        live,
        recheck=None,
        merged=(),
        fail_refs=False,
        *,
        run_states=None,
        live_sequence=None,
        cancel_errors=None,
        force_cancel_errors=None,
    ):
        super().__init__("o/r")
        self.runs, self.live, self.recheck, self.merged_shas, self.fail_refs = runs, live, recheck, merged, fail_refs
        self.run_states = {run_id: list(states) for run_id, states in (run_states or {}).items()}
        self.live_sequence = list(live_sequence) if live_sequence is not None else None
        self.cancel_errors = dict(cancel_errors or {})
        self.force_cancel_errors = dict(force_cancel_errors or {})
        self.cancelled = []
        self.force_cancelled = []
        self.events = []
        self._runs_by_id = {run.id: run for run in runs}

    def run(self, run_id):
        if str(run_id) == str(OWN.id):
            return OWN
        numeric_id = int(run_id)
        self.events.append(("run", numeric_id))
        if numeric_id in self.run_states and self.run_states[numeric_id]:
            state = (
                self.run_states[numeric_id].pop(0)
                if len(self.run_states[numeric_id]) > 1
                else self.run_states[numeric_id][0]
            )
            if isinstance(state, Exception):
                raise state
            return state
        base = self._runs_by_id[numeric_id]
        if numeric_id in self.cancelled or numeric_id in self.force_cancelled:
            return queue_run(
                base.id, base.head_branch, base.created_at, base.event, "completed", base.name, "cancelled"
            )
        return base

    def queue_branches(self, prefix="gh-readonly-queue/"):
        self.events.append(("queue_branches", prefix))
        if self.fail_refs:
            raise subprocess.CalledProcessError(1, "gh")
        if prefix == "gh-readonly-queue/" and self.live_sequence is not None:
            current = self.live_sequence.pop(0) if len(self.live_sequence) > 1 else self.live_sequence[0]
            if isinstance(current, Exception):
                raise current
            return {branch for branch in current if branch.startswith(prefix)}
        live = self.recheck if self.recheck is not None and prefix != "gh-readonly-queue/" else self.live
        return {branch for branch in live if branch.startswith(prefix)}

    def unfinished_merge_group_runs(self):
        return self.runs

    def merged(self, sha, default_branch):
        return sha in self.merged_shas

    def cancel(self, run_id):
        self.events.append(("cancel", run_id))
        if run_id in self.cancel_errors:
            raise self.cancel_errors[run_id]
        self.cancelled.append(run_id)

    def force_cancel(self, run_id):
        self.events.append(("force_cancel", run_id))
        if run_id in self.force_cancel_errors:
            raise self.force_cancel_errors[run_id]
        self.force_cancelled.append(run_id)


class MergeGroupSweep(unittest.TestCase):
    live = {LIVE, OWN.head_branch}

    def cancelled(self, *runs):
        return [run.id for run in runs_to_cancel(list(runs), self.live, OWN)]

    def test_an_older_unfinished_run_of_a_gone_group_is_cancelled(self):
        self.assertEqual(
            self.cancelled(
                queue_run(1, GONE, "2026-12-07T07:50:00Z"), queue_run(2, GONE, "2026-12-07T07:50:00Z", status="queued")
            ),
            [1, 2],
        )

    def test_runs_that_may_still_count_are_left_alone(self):
        self.assertEqual(
            self.cancelled(
                queue_run(1, LIVE, "2026-12-07T07:50:00Z"),
                queue_run(2, GONE, "2026-12-07T08:00:01Z"),
                queue_run(3, GONE, "2026-12-07T07:50:00Z", event="pull_request"),
                queue_run(4, GONE, "2026-12-07T07:50:00Z", status="completed"),
                OWN,
            ),
            [],
        )

    def test_before_the_guards_every_one_of_them_was_cancelled(self):
        def unguarded(runs, live, own):
            return [run for run in runs if run.head_branch not in live]

        runs = [
            queue_run(2, GONE, "2026-12-07T08:00:01Z"),
            queue_run(3, GONE, "2026-12-07T07:50:00Z", event="pull_request"),
            queue_run(4, GONE, "2026-12-07T07:50:00Z", status="completed"),
        ]
        self.assertEqual(len(unguarded(runs, self.live, OWN)), 3)

    def test_an_empty_list_or_one_without_the_own_branch_cancels_nothing(self):
        stale = queue_run(1, GONE, "2026-12-07T07:50:00Z")
        self.assertEqual(runs_to_cancel([stale], set(), OWN), [])
        self.assertEqual(runs_to_cancel([stale], {LIVE}, OWN), [])

    def test_unreadable_branches_cancel_nothing(self):
        github = FakeGitHub([queue_run(1, GONE, "2026-12-07T07:50:00Z")], self.live, fail_refs=True)
        lines = sweep(github, "9", "main")
        self.assertEqual(github.cancelled, [])
        self.assertIn("何も止めない", lines[0])

    def test_a_branch_back_on_the_second_read_is_left_alone(self):
        github = FakeGitHub([queue_run(1, GONE, "2026-12-07T07:50:00Z")], self.live, recheck={GONE})
        lines = sweep(github, "9", "main")
        self.assertEqual(github.cancelled, [])
        self.assertIn("止めない", lines[-1])

    def test_the_summary_tells_merged_groups_from_dropped_ones(self):
        merged = queue_run(1, GONE, "2026-12-07T07:50:00Z")
        dropped = queue_run(2, "gh-readonly-queue/main/pr-5-eee", "2026-12-07T07:51:00Z")
        github = FakeGitHub([merged, dropped], self.live, recheck=set(), merged={merged.head_sha})
        lines = sweep(github, "9", "main")
        self.assertEqual(github.cancelled, [1, 2])
        self.assertEqual(github.force_cancelled, [])
        self.assertIn(f"| 1 | Main PR CI | `{GONE}` | マージ済みのグループ | 止めた |", lines)
        self.assertIn("| 2 | Main PR CI | `gh-readonly-queue/main/pr-5-eee` | 消えたグループ | 止めた |", lines)

    def test_stuck_queued_run_calls_force_cancel_and_never_reports_stopped_when_still_queued(self):
        stuck = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="queued", name="Review Thread Resolution")

        def pre_1911_sweep_result(gh: FakeGitHub, run: Run) -> str:
            gh.cancel(run.id)
            return "止めた"

        pre_fix_gh = FakeGitHub([stuck], self.live, recheck=set(), run_states={1: [stuck]})
        self.assertEqual(pre_1911_sweep_result(pre_fix_gh, stuck), "止めた")
        self.assertEqual(pre_fix_gh.force_cancelled, [])

        github = FakeGitHub([stuck], self.live, recheck=set(), run_states={1: [stuck]})
        lines = sweep(github, "9", "main", PollConfig(attempts=2, interval=0))
        self.assertEqual(github.cancelled, [1])
        self.assertEqual(github.force_cancelled, [1])
        cancel_idx = github.events.index(("cancel", 1))
        force_idx = github.events.index(("force_cancel", 1))
        self.assertIn(("queue_branches", "gh-readonly-queue/"), github.events[cancel_idx + 1 : force_idx])
        self.assertIn(
            f"| 1 | Review Thread Resolution | `{GONE}` | 消えたグループ | 止まらなかった（status=queued） |", lines
        )
        self.assertNotIn("止めた", lines[-1])

    def test_normal_cancel_polls_before_escalating_to_force_cancel(self):
        slow = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="in_progress")
        done = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="completed", conclusion="cancelled")
        sleeps = []
        github = FakeGitHub([slow], self.live, recheck=set(), run_states={1: [slow, done]})
        lines = sweep(github, "9", "main", PollConfig(attempts=3, interval=1.0, sleep=sleeps.append))
        self.assertEqual(github.cancelled, [1])
        self.assertEqual(github.force_cancelled, [])
        self.assertEqual(sleeps, [1.0])
        self.assertIn(f"| 1 | Main PR CI | `{GONE}` | 消えたグループ | 止めた |", lines)

    def test_force_cancel_that_completes_records_final_state(self):
        stuck = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="queued", name="Review Thread Resolution")
        done = queue_run(
            1, GONE, "2026-12-07T07:50:00Z", status="completed", name="Review Thread Resolution", conclusion="cancelled"
        )
        github = FakeGitHub([stuck], self.live, recheck=set(), run_states={1: [stuck, stuck, done]})
        lines = sweep(github, "9", "main", PollConfig(attempts=2, interval=0))
        self.assertEqual(github.cancelled, [1])
        self.assertEqual(github.force_cancelled, [1])
        cancel_idx = github.events.index(("cancel", 1))
        force_idx = github.events.index(("force_cancel", 1))
        self.assertIn(("queue_branches", "gh-readonly-queue/"), github.events[cancel_idx + 1 : force_idx])
        self.assertIn(f"| 1 | Review Thread Resolution | `{GONE}` | 消えたグループ | 止めた（force-cancel） |", lines)

    def test_reappearing_ref_before_force_cancel_skips_force_cancel(self):
        stuck = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="queued", name="Review Thread Resolution")
        github = FakeGitHub(
            [stuck], self.live, recheck=set(), run_states={1: [stuck]}, live_sequence=[self.live, self.live | {GONE}]
        )
        lines = sweep(github, "9", "main", PollConfig(attempts=1, interval=0))
        self.assertEqual(github.cancelled, [1])
        self.assertEqual(github.force_cancelled, [])
        self.assertIn("止めない", lines[-1])
        self.assertNotIn("止めた", lines[-1])

    def test_own_missing_before_force_cancel_skips_force_cancel_and_stops_sweep(self):
        first = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="queued", name="Review Thread Resolution")
        second = queue_run(2, "gh-readonly-queue/main/pr-5-eee", "2026-12-07T07:51:00Z", status="in_progress")
        github = FakeGitHub(
            [first, second], self.live, recheck=set(), run_states={1: [first]}, live_sequence=[self.live, {LIVE}]
        )
        lines = sweep(github, "9", "main", PollConfig(attempts=1, interval=0))
        self.assertEqual(github.cancelled, [1])
        self.assertEqual(github.force_cancelled, [])
        self.assertIn("止めない", lines[-1])
        self.assertNotIn("止めた", lines[-1])

    def test_ref_read_error_before_force_cancel_skips_force_cancel_and_stops_sweep(self):
        first = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="queued", name="Review Thread Resolution")
        second = queue_run(2, "gh-readonly-queue/main/pr-5-eee", "2026-12-07T07:51:00Z", status="in_progress")
        github = FakeGitHub(
            [first, second],
            self.live,
            recheck=set(),
            run_states={1: [first]},
            live_sequence=[self.live, subprocess.CalledProcessError(1, "gh")],
        )
        lines = sweep(github, "9", "main", PollConfig(attempts=1, interval=0))
        self.assertEqual(github.cancelled, [1])
        self.assertEqual(github.force_cancelled, [])
        self.assertIn("止めない", lines[-1])
        self.assertNotIn("止めた", lines[-1])

    def test_http_409_on_normal_cancel_is_recorded_without_force_cancel(self):
        ghost = queue_run(1, GONE, "2026-12-07T07:50:00Z", status="queued")
        err = subprocess.CalledProcessError(
            1, "gh", stderr="gh: Cannot cancel a workflow run that has not been queued yet (HTTP 409)"
        )
        github = FakeGitHub([ghost], self.live, recheck=set(), cancel_errors={1: err})
        lines = sweep(github, "9", "main", PollConfig(attempts=1, interval=0))
        self.assertEqual(github.cancelled, [])
        self.assertEqual(github.force_cancelled, [])
        self.assertIn(
            "止められなかった（gh: Cannot cancel a workflow run that has not been queued yet (HTTP 409)）", lines[-1]
        )

    def test_the_workflow_runs_only_on_merge_groups_and_may_cancel_runs(self):
        workflow = load("merge-group-sweep.yml")
        self.assertEqual(list(workflow["on"]), ["merge_group"])
        self.assertEqual(workflow["permissions"], {})
        job = workflow["jobs"]["sweep"]
        self.assertEqual(job["permissions"], {"actions": "write", "contents": "read"})
        self.assertIn("scripts/merge_group_sweep.py", job["steps"][-1]["run"])


class ExecutionHostLinkCheckRunners(unittest.TestCase):
    """The macOS row of execution-host-link-check takes the Intel pool of macOS 15 (#1971)."""

    def test_the_macos_row_is_macos_15_intel(self):
        os_list = load("ci.yml")["jobs"]["execution-host-link-check"]["strategy"]["matrix"]["os"]
        self.assertEqual(os_list, ["ubuntu-latest", "macos-15-intel"])

    def test_the_macos_row_has_three_times_its_cold_job(self):
        limit = load("ci.yml")["jobs"]["execution-host-link-check"]["timeout-minutes"]
        self.assertEqual(evaluate(limit, {"matrix": {"os": "macos-15-intel"}}), 17)
        self.assertEqual(evaluate(limit, {"matrix": {"os": "ubuntu-latest"}}), 5)

    def test_before_the_row_took_the_arm64_pool(self):
        self.assertNotIn("macos-15", load("ci.yml")["jobs"]["execution-host-link-check"]["strategy"]["matrix"]["os"])


class DocsCiPushExclusionsAndHygiene(unittest.TestCase):
    """ci.yml push paths-ignore keeps *.qnt included and docs-ci.yml runs docs-hygiene fail-closed (#249)."""

    def test_ci_push_paths_ignore_keeps_quint_specs_and_pr_has_no_path_filter(self):
        on = load("ci.yml")["on"]
        self.assertNotIn("paths", on["pull_request"] or {})
        self.assertNotIn("paths-ignore", on["pull_request"] or {})
        ignored = (on["push"] or {}).get("paths-ignore") or []
        self.assertIn("!**/*.qnt", ignored)
        self.assertEqual(ignored[-1], "!**/*.qnt")

    def test_docs_ci_runs_docs_hygiene_on_ubuntu_and_enforces_it_in_gate(self):
        workflow = load("docs-ci.yml")
        jobs = workflow["jobs"]
        self.assertIn("run_docs_hygiene", jobs["detect-doc-changes"]["outputs"])
        hygiene = jobs["docs-hygiene"]
        self.assertEqual(hygiene["runs-on"], "ubuntu-latest")
        self.assertEqual(hygiene["needs"], "detect-doc-changes")
        self.assertIn("needs.detect-doc-changes.outputs.run_docs_hygiene == 'true'", hygiene["if"])
        self.assertTrue(any("scripts/check_public_hygiene.py" in str(step.get("run", "")) for step in hygiene["steps"]))
        gate = jobs["gate"]
        self.assertIn("docs-hygiene", gate["needs"])
        env = gate["steps"][0]["env"]
        self.assertEqual(env["RUN_HYGIENE"], "${{ needs.detect-doc-changes.outputs.run_docs_hygiene }}")
        self.assertEqual(env["HYGIENE_RESULT"], "${{ needs.docs-hygiene.result }}")


class LineCountWorkflowTests(unittest.TestCase):
    """Tokei line-count workflow stays pinned, least-privilege, and off merge_group (#417).

    Only the main-only publish-badges job may write, and it pushes the badges
    branch through GIT_ASKPASS without the token in any URL or argument (#502).
    """

    def setUp(self):
        self.workflow = load("line-count.yml")
        self.job = self.workflow["jobs"]["line-count"]
        self.publish = self.workflow["jobs"]["publish-badges"]

    def test_triggers_permissions_and_runner_are_read_only_and_off_merge_group(self):
        on = self.workflow["on"]
        self.assertEqual(on["push"]["branches"], ["main"])
        self.assertTrue(on["schedule"])
        self.assertIn("workflow_dispatch", on)
        self.assertNotIn("merge_group", on)
        self.assertNotIn("pull_request", on)
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertNotIn("permissions", self.job)
        self.assertEqual(self.job["runs-on"], "ubuntu-latest")

    def test_actions_and_binary_digest_are_pinned(self):
        sha_pin = re.compile(r"^[^@]+@[0-9a-f]{40}$")
        uses_steps = [step for job in self.workflow["jobs"].values() for step in job["steps"] if "uses" in step]
        self.assertGreaterEqual(len(uses_steps), 4)
        for step in uses_steps:
            self.assertRegex(step["uses"], sha_pin)
            if step["uses"].startswith("actions/checkout@"):
                self.assertIs(step.get("with", {}).get("persist-credentials"), False)
        env = self.workflow["env"]
        self.assertRegex(env["TOKEI_SHA256"], re.compile(r"^[0-9a-f]{64}$"))
        self.assertTrue(env["TOKEI_VERSION"].startswith("v"))
        install_step = next(s for s in self.job["steps"] if s.get("name") == "Install pinned tokei binary")
        self.assertIn("sha256sum -c -", install_step["run"])

    def test_summary_script_renders_markdown_table_including_embedded_blobs(self):
        step = next(s for s in self.job["steps"] if s.get("name") == "Count lines and write step summary")
        sample = {
            "Rust": {
                "blanks": 2,
                "code": 10,
                "comments": 3,
                "reports": [{"name": "src/lib.rs"}],
                "children": {
                    "Markdown": [
                        {
                            "stats": {
                                "blanks": 1,
                                "code": 0,
                                "comments": 4,
                                "blobs": {"Rust": {"blanks": 0, "code": 2, "comments": 1, "blobs": {}}},
                            }
                        }
                    ]
                },
            },
            "Total": {"blanks": 3, "code": 12, "comments": 8},
        }
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            stub = bin_dir / "tokei"
            stub.write_text(
                "#!/bin/sh\n"
                'if [ "$1" = "--version" ]; then echo "tokei 12.1.2"; exit 0; fi\n'
                f"cat '{root / 'sample.json'}'\n",
                encoding="utf-8",
            )
            stub.chmod(0o755)
            (root / "sample.json").write_text(json.dumps(sample), encoding="utf-8")
            summary = root / "summary.md"
            summary.touch()
            env = {
                **os.environ,
                "PATH": f"{bin_dir}:{os.environ.get('PATH', '')}",
                "RUNNER_TEMP": str(root),
                "GITHUB_STEP_SUMMARY": str(summary),
                "GITHUB_SHA": "0" * 40,
                "GITHUB_REF_NAME": "main",
            }
            res = subprocess.run(["bash", "-c", step["run"]], env=env, capture_output=True, text=True, check=False)
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            text = summary.read_text(encoding="utf-8")
            self.assertIn("| Rust | 1 | 23 | 12 | 8 | 3 |", text)
            self.assertIn("| **Total** | **1** | **23** | **12** | **8** | **3** |", text)

    def test_runs_are_queued_not_cancelled_so_a_badge_push_is_never_interrupted(self):
        self.assertIs(self.workflow["concurrency"]["cancel-in-progress"], False)
        self.assertIn("${{ github.ref }}", self.workflow["concurrency"]["group"])

    def test_publish_badges_is_the_only_writer_and_runs_only_on_main(self):
        self.assertEqual(self.publish["needs"], ["line-count"])
        self.assertEqual(self.publish["permissions"], {"contents": "write"})
        self.assertEqual(self.publish["runs-on"], "ubuntu-latest")
        self.assertEqual(self.publish["timeout-minutes"], 10)
        writers = [name for name, job in self.workflow["jobs"].items() if "permissions" in job]
        self.assertEqual(writers, ["publish-badges"])
        guard = self.publish["if"]
        self.assertTrue(evaluate(guard, {"github": {"ref": "refs/heads/main"}}))
        for ref in ("refs/heads/feature", "refs/pull/1/merge", "refs/heads/gh-readonly-queue/main/pr-1", "refs/tags/v1"):
            with self.subTest(ref=ref):
                self.assertFalse(evaluate(guard, {"github": {"ref": ref}}))

    def publish_step(self) -> dict:
        return next(s for s in self.publish["steps"] if s.get("name") == "Publish badges branch")

    def render_step(self) -> dict:
        return next(s for s in self.publish["steps"] if s.get("name") == "Render badges")

    def test_badges_are_rendered_in_a_step_without_the_token(self):
        self.assertNotIn("env", self.render_step())
        self.assertIn("scripts/render_loc_badges.py", self.render_step()["run"])
        self.assertNotIn("render_loc_badges", self.publish_step()["run"])

    def test_askpass_helper_answers_username_and_password_from_the_environment(self):
        run = self.publish_step()["run"]
        body = run.split("<<'ASKPASS'\n", 1)[1].split("\nASKPASS\n", 1)[0]
        with tempfile.TemporaryDirectory() as tmp:
            helper = Path(tmp) / "askpass.sh"
            helper.write_text(body + "\n", encoding="utf-8")
            env = {"PATH": os.environ.get("PATH", ""), "BADGES_TOKEN": TOKEN}
            answers = {
                "Username for 'https://github.com': ": "x-access-token\n",
                "Password for 'https://x-access-token@github.com': ": f"{TOKEN}\n",
            }
            for prompt, expected in answers.items():
                with self.subTest(prompt=prompt):
                    res = subprocess.run(["sh", str(helper), prompt], env=env, capture_output=True, text=True, check=True)
                    self.assertEqual(res.stdout, expected)

    def test_token_reaches_git_only_through_askpass(self):
        step = self.publish_step()
        self.assertEqual(step["env"], {"BADGES_TOKEN": "${{ github.token }}"})
        self.assertEqual([s["name"] for s in self.publish["steps"] if "env" in s], ["Publish badges branch"])
        run = step["run"]
        self.assertNotIn("${{", run)
        self.assertNotIn("x-access-token:", run)
        self.assertNotIn("@github.com", run)
        self.assertIn('remote="https://github.com/${GITHUB_REPOSITORY}.git"', run)
        self.assertIn("chmod 700", run)
        self.assertIn("export GIT_ASKPASS=", run)
        self.assertIn("GIT_TERMINAL_PROMPT=0", run)
        self.assertIn("trap 'rm -rf \"$work\"' EXIT", run)
        token_lines = [line.strip() for line in run.splitlines() if "BADGES_TOKEN" in line]
        self.assertEqual(token_lines, ["*) printf '%s\\n' \"$BADGES_TOKEN\" ;;"])
        for step in self.publish["steps"]:
            if step.get("uses", "").startswith("actions/checkout@"):
                self.assertIs(step["with"]["persist-credentials"], False)

    def run_publish(self, root: Path, bare: Path, sha: str) -> subprocess.CompletedProcess:
        tokei_dir = root / "tokei"
        tokei_dir.mkdir(exist_ok=True)
        (tokei_dir / "loc.json").write_text(
            json.dumps({"Rust": {"code": 4321}, "Total": {"code": 1_234_567}}), encoding="utf-8"
        )
        summary = root / "summary.md"
        summary.touch()
        shim_dir = root / "shim"
        shim_dir.mkdir(exist_ok=True)
        real_git = subprocess.run(["sh", "-c", "command -v git"], capture_output=True, text=True, check=True).stdout.strip()
        shim = shim_dir / "git"
        shim.write_text(f'#!/bin/sh\nprintf \'%s\\n\' "$*" >> "{root / "git-argv.log"}"\nexec "{real_git}" "$@"\n')
        shim.chmod(0o755)
        env = {
            "PATH": f"{shim_dir}:{os.environ.get('PATH', '')}",
            "HOME": str(root),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_COUNT": "1",
            "GIT_CONFIG_KEY_0": f"url.{bare}.insteadOf",
            "GIT_CONFIG_VALUE_0": f"https://github.com/{REPOSITORY}.git",
            "RUNNER_TEMP": str(root),
            "GITHUB_STEP_SUMMARY": str(summary),
            "GITHUB_REPOSITORY": REPOSITORY,
            "GITHUB_SHA": sha,
        }
        shutil.rmtree(root / "badges", ignore_errors=True)
        steps = [(self.render_step(), {}), (self.publish_step(), {"BADGES_TOKEN": TOKEN})]
        for step, step_env in steps:
            res = subprocess.run(
                ["bash", "-c", step["run"]],
                cwd=ROOT,
                env={**env, **step_env},
                capture_output=True,
                text=True,
                check=False,
            )
            if res.returncode != 0:
                return res
        argv = (root / "git-argv.log").read_text(encoding="utf-8")
        self.assertNotIn(TOKEN, argv + res.stdout + res.stderr)
        return res

    def bare_remote(self, root: Path) -> tuple[Path, str]:
        bare = root / "remote.git"
        git = ["git", "-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
        subprocess.run([*git, "init", "-q", "--bare", "-b", "main", str(bare)], check=True)
        seed = root / "seed"
        subprocess.run([*git, "init", "-q", "-b", "main", str(seed)], check=True)
        subprocess.run([*git, "-C", str(seed), "commit", "-q", "--allow-empty", "-m", "seed"], check=True)
        subprocess.run([*git, "-C", str(seed), "push", "-q", str(bare), "main"], check=True)
        sha = subprocess.run(
            ["git", "-C", str(bare), "rev-parse", "main"], capture_output=True, text=True, check=True
        ).stdout.strip()
        return bare, sha

    def test_publish_force_pushes_a_single_commit_orphan_badges_branch(self):
        download = next(s for s in self.publish["steps"] if s.get("uses", "").startswith("actions/download-artifact@"))
        self.assertEqual(download["with"]["name"], "line-count-loc-json")
        self.assertEqual(download["with"]["path"], "${{ runner.temp }}/tokei")
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bare, sha = self.bare_remote(root)
            for _ in range(2):
                res = self.run_publish(root, bare, sha)
                self.assertEqual(res.returncode, 0, res.stdout + res.stderr)

            def git(*args: str) -> str:
                return subprocess.run(
                    ["git", "-C", str(bare), *args], capture_output=True, text=True, check=True
                ).stdout.strip()

            self.assertEqual(git("rev-list", "--count", "badges"), "1")
            self.assertEqual(git("rev-list", "--max-parents=0", "badges"), git("rev-parse", "badges"))
            self.assertEqual(git("ls-tree", "--name-only", "badges").split(), ["loc-rust.json", "loc.json"])
            total = json.loads(git("show", "badges:loc.json"))
            rust = json.loads(git("show", "badges:loc-rust.json"))
            self.assertEqual((total["schemaVersion"], total["message"]), (1, "1.2M"))
            self.assertEqual((rust["schemaVersion"], rust["message"]), (1, "4k"))
            self.assertEqual(git("rev-parse", "main"), sha)

    def test_publish_skips_a_rerun_whose_commit_is_no_longer_main(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bare, _ = self.bare_remote(root)
            res = self.run_publish(root, bare, "0" * 40)
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            refs = subprocess.run(
                ["git", "-C", str(bare), "for-each-ref", "--format=%(refname)"], capture_output=True, text=True, check=True
            ).stdout.split()
            self.assertEqual(refs, ["refs/heads/main"])
            self.assertIn("Skipped badge publish", (root / "summary.md").read_text(encoding="utf-8"))


def _match_gha_glob(pattern: str, path: str) -> bool:
    """Match a GitHub Actions path filter glob against a repository-relative POSIX path."""
    parts = pattern.split("/")
    regex_parts = []
    for index, part in enumerate(parts):
        if part == "**":
            if index == len(parts) - 1:
                regex_parts.append(".*")
            else:
                regex_parts.append("(?:.+/)?")
        else:
            segment = re.escape(part).replace(r"\*", "[^/]*").replace(r"\?", "[^/]")
            if index < len(parts) - 1:
                regex_parts.append(f"{segment}/")
            else:
                regex_parts.append(segment)
    return re.fullmatch("".join(regex_parts), path) is not None


def _paths_ignored(patterns: list[str], changed_paths: list[str]) -> bool:
    """Return True when GitHub Actions `paths-ignore` skips a PR changing `changed_paths`.

    GitHub documents `!` re-inclusion only for `paths`, so a `!` entry here re-includes nothing.
    """
    return bool(changed_paths) and all(
        any(_match_gha_glob(raw, path) for raw in patterns if not raw.startswith("!")) for path in changed_paths
    )


def _paths_triggered(patterns: list[str], changed_paths: list[str]) -> bool:
    """Return True when an ordered GitHub Actions `paths` filter runs for a PR changing `changed_paths`."""

    def included(path: str) -> bool:
        state = False
        for raw in patterns:
            negated = raw.startswith("!")
            if _match_gha_glob(raw[1:] if negated else raw, path):
                state = not negated
        return state

    return any(included(path) for path in changed_paths)


def codeql_run(action: str, attempt: str = "1", number: int = PR, run_id: int = 5000) -> dict:
    payload = {"action": action, "pull_request": {"number": number}}
    github = {
        "event_name": "pull_request",
        "event": payload,
        "ref": f"refs/pull/{number}/merge",
        "workflow": "CodeQL",
        "run_id": str(run_id),
        "run_attempt": attempt,
    }
    return {"github": github, "inputs": {}}


def codeql_main_run(event: str = "push", run_id: int = 6000) -> dict:
    github = {
        "event_name": event,
        "event": {},
        "ref": "refs/heads/main",
        "workflow": "CodeQL",
        "run_id": str(run_id),
        "run_attempt": "1",
    }
    return {"github": github, "inputs": {}}


# The cancel condition before the main-push fix, kept as the negative control.
BEFORE_CODEQL_CANCEL = "${{ github.event.action == 'synchronize' || github.event_name == 'push' }}"


class CodeqlWorkflowTests(unittest.TestCase):
    """CodeQL workflow stays SHA-pinned, least-privilege, rerun-safe, docs-skipping, and off merge_group (#498)."""

    def setUp(self):
        self.workflow = load("codeql.yml")
        self.job = self.workflow["jobs"]["analyze"]
        self.group = self.workflow["concurrency"]["group"]
        self.cancel = self.workflow["concurrency"]["cancel-in-progress"]

    def test_triggers_runner_matrix_and_permissions_match_issue_498(self):
        on = self.workflow["on"]
        self.assertEqual(on["push"]["branches"], ["main"])
        pr = on["pull_request"]
        self.assertEqual(pr["branches"], ["main"])
        self.assertEqual(pr["types"], ["opened", "synchronize", "reopened"])
        self.assertTrue(on["schedule"])
        self.assertIn("workflow_dispatch", on)
        self.assertNotIn("merge_group", on)
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertEqual(
            self.job["permissions"],
            {"contents": "read", "actions": "read", "security-events": "write"},
        )
        self.assertEqual(self.job["runs-on"], "ubuntu-latest")
        self.assertEqual(self.job["timeout-minutes"], 60)
        self.assertIs(self.job["strategy"]["fail-fast"], False)
        entries = self.job["strategy"]["matrix"]["include"]
        self.assertEqual(
            entries,
            [
                {"language": "rust", "build-mode": "none"},
                {"language": "python", "build-mode": "none"},
                {"language": "actions", "build-mode": "none"},
                {"language": "javascript-typescript", "build-mode": "none"},
            ],
        )

    def test_actions_are_40_char_sha_pinned_and_checkout_disables_credentials(self):
        sha_pin = re.compile(r"^[^@]+@[0-9a-f]{40}$")
        uses_steps = [step for step in self.job["steps"] if "uses" in step]
        self.assertEqual(len(uses_steps), 3)
        for step in uses_steps:
            self.assertRegex(step["uses"], sha_pin)
            if step["uses"].startswith("actions/checkout@"):
                self.assertIs(step.get("with", {}).get("persist-credentials"), False)

    def test_paths_ignore_cannot_re_include_and_ordered_paths_can(self):
        docs_ignore = ["docs/**", "**/*.md", "website/docs/**", "!website/docs/assets/**/*.js"]
        self.assertTrue(_paths_ignored(docs_ignore, ["website/docs/assets/lang-switch.js"]))
        self.assertFalse(_paths_ignored(docs_ignore, ["crates/fraktor-actor/src/lib.rs"]))
        ordered = ["**", "!website/docs/**", "website/docs/assets/**/*.js"]
        self.assertTrue(_paths_triggered(ordered, ["website/docs/assets/lang-switch.js"]))
        self.assertFalse(_paths_triggered(ordered, ["website/docs/en/index.md"]))
        self.assertFalse(_paths_triggered(["**", "website/docs/assets/**/*.js", "!website/docs/**"], ["website/docs/assets/lang-switch.js"]))

    def test_pure_docs_only_prs_are_skipped_while_code_and_js_trigger_codeql(self):
        pr = self.workflow["on"]["pull_request"]
        self.assertNotIn("paths-ignore", pr)
        paths = pr["paths"]
        self.assertEqual(paths[0], "**")
        for skipped in (
            ["docs/foo.md"],
            ["website/docs/foo.md"],
            ["docs/guides/coding-rules.md", "README.md", "website/docs/en/index.md"],
            ["docs/pekko-differences/1282.yaml"],
        ):
            with self.subTest(skipped=skipped):
                self.assertFalse(_paths_triggered(paths, skipped))
        for active in (
            "crates/foo/src/lib.rs",
            "crates/fraktor-actor/src/lib.rs",
            "scripts/check_workflows.py",
            "scripts/aislop-check-bootstrap.mjs",
            "website/scripts/build_site.py",
            "website/docs/assets/lang-switch.js",
            ".github/workflows/codeql.yml",
        ):
            with self.subTest(path=active):
                self.assertTrue(_paths_triggered(paths, [active]))
        self.assertTrue(_paths_triggered(paths, ["docs/foo.md", "website/docs/assets/lang-switch.js"]))

    def test_concurrency_is_rerun_safe_and_cancels_only_older_pr_head(self):
        older = codeql_run("synchronize", run_id=5000)
        self.assertTrue(cancels(self.group, self.cancel, older, codeql_run("synchronize", run_id=5001)))
        self.assertFalse(cancels(self.group, self.cancel, older, codeql_run("synchronize", number=PR + 1, run_id=5001)))
        current = codeql_run("synchronize", run_id=5001)
        self.assertFalse(cancels(self.group, self.cancel, current, codeql_run("synchronize", attempt="2", run_id=5000)))
        self.assertFalse(cancels(self.group, self.cancel, current, codeql_run("reopened", run_id=5002)))
        # Negative control: naive workflow-ref concurrency cancels the current head on rerun.
        self.assertTrue(
            cancels(BEFORE_SECURITY_GROUP, "true", current, codeql_run("synchronize", attempt="2", run_id=5000))
        )

    def test_a_push_to_main_never_cancels_the_running_analysis_of_main(self):
        running = codeql_main_run("push", run_id=6000)
        for newer in (
            codeql_main_run("push", run_id=6001),
            codeql_main_run("schedule", run_id=6001),
            codeql_main_run("workflow_dispatch", run_id=6001),
        ):
            with self.subTest(event=newer["github"]["event_name"]):
                self.assertFalse(cancels(self.group, self.cancel, running, newer))
        # Negative control: a cancelled Rust analysis uploads a failed SARIF and
        # leaves main's tool status as "unsuccessful execution".
        self.assertTrue(cancels(self.group, BEFORE_CODEQL_CANCEL, running, codeql_main_run("push", run_id=6001)))


class ScorecardWorkflowTests(unittest.TestCase):
    """OpenSSF Scorecard publishes from main only, with pinned allowlisted actions and least privilege (#504)."""

    SHA_PIN = re.compile(r"^(?P<action>[^@]+)@[0-9a-f]{40}$")
    # The Scorecard API rejects published results from a job using any other action.
    PUBLISH_ALLOWLIST = {
        "actions/checkout",
        "actions/upload-artifact",
        "github/codeql-action/upload-sarif",
        "ossf/scorecard-action",
    }

    def setUp(self):
        self.workflow = load("scorecard.yml")
        self.job = self.workflow["jobs"]["analysis"]

    def step(self, action: str) -> dict:
        return next(s for s in self.job["steps"] if s["uses"].split("@")[0] == action)

    def test_triggers_never_run_for_pull_requests_or_merge_groups(self):
        on = self.workflow["on"]
        self.assertEqual(set(on), {"branch_protection_rule", "schedule", "push", "workflow_dispatch"})
        self.assertEqual(on["push"], {"branches": ["main"]})
        self.assertEqual(len(on["schedule"]), 1)

    def test_publishing_runs_only_on_the_default_branch(self):
        condition = self.job["if"]
        self.assertTrue(evaluate(condition, {"github": {"ref_name": "main", "event": {"repository": {"default_branch": "main"}}}}))
        self.assertFalse(evaluate(condition, {"github": {"ref_name": "topic", "event": {"repository": {"default_branch": "main"}}}}))

    def test_permissions_are_least_privilege(self):
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertEqual(
            self.job["permissions"],
            {"security-events": "write", "id-token": "write", "contents": "read", "actions": "read"},
        )

    def test_job_meets_the_scorecard_publish_restrictions(self):
        for scope in (self.workflow, self.job):
            self.assertNotIn("env", scope)
            self.assertNotIn("defaults", scope)
        self.assertNotIn("container", self.job)
        self.assertNotIn("services", self.job)
        self.assertEqual(self.job["runs-on"], "ubuntu-latest")
        self.assertIsInstance(self.job["timeout-minutes"], int)
        for step in self.job["steps"]:
            self.assertNotIn("run", step)
            match = self.SHA_PIN.match(step["uses"])
            self.assertIsNotNone(match, step["uses"])
            self.assertIn(match["action"], self.PUBLISH_ALLOWLIST)

    def test_checkout_drops_credentials_and_results_are_published_as_sarif(self):
        self.assertIs(self.step("actions/checkout")["with"]["persist-credentials"], False)
        analysis = self.step("ossf/scorecard-action")["with"]
        self.assertEqual(analysis["results_file"], "results.sarif")
        self.assertEqual(analysis["results_format"], "sarif")
        self.assertIs(analysis["publish_results"], True)
        artifact = self.step("actions/upload-artifact")["with"]
        self.assertEqual(artifact["path"], "results.sarif")
        self.assertEqual(artifact["retention-days"], 5)
        self.assertEqual(self.step("github/codeql-action/upload-sarif")["with"]["sarif_file"], "results.sarif")

    def test_a_newer_run_never_cancels_one_in_progress(self):
        concurrency = self.workflow["concurrency"]
        self.assertIs(concurrency["cancel-in-progress"], False)
        self.assertIn("github.ref", concurrency["group"])



# A Draft PR runs only the jobs on GitHub's runners; marking it ready runs the
# heavy jobs on the self-hosted runners (#640).
PR_WORKFLOWS = ("main-pr-ci.yml", "ci.yml", "quint-verify.yml", "lean-verify.yml")
HEAVY_WORKFLOWS = ("ci.yml", "quint-verify.yml", "lean-verify.yml")
# Needs outputs of a change that touches every input: every heavy job is chosen.
EVERY_INPUT_CHANGED = {
    "pr-ci-jobs": {
        "docs-only": "false",
        **{job: "true" for job in HEAVY_SELECTED_CI_JOBS},
    },
    "quint-parts": {"specs": "true", "matrix": "[]"},
    "changes": {"should_run": "true", "full_count": "1", "full_minutes": "30"},
    "quint-full-specs": {},
}
LEAN_LABELS = ["self-hosted", "linux", "ARM64", "fraktor-lean"]
HEAVY_PR_RUNNERS = {
    "ci.yml": {
        "check": [ARM64_PR_LABELS],
        "fast-gates": [ARM64_PR_LABELS],
        # The specs, fixtures and mutants parts of quint ask for no CPU label
        # (#600); its mbt part, pinned by MergeGroupGateTakesASelfHostedRunner, stays on ARM64.
        "quint-parts": [COMMON_PR_LABELS],
        "quint": [COMMON_PR_LABELS],
        "no-std-reentry": [ARM64_PR_LABELS],
        "kernel-no-std": [ARM64_PR_LABELS],
        "execution-host-link-check": [ARM64_PR_LABELS, "macos-15-intel"],
        "embedded-link-check": [ARM64_PR_LABELS],
        "fsm-timer-scan-coverage": [ARM64_PR_LABELS],
        "condition-one-coverage": [ARM64_PR_LABELS],
        "pr-ci-jobs": ["ubuntu-latest"],
        "id-allocator": ["ubuntu-latest"],
        "windows": ["windows-latest"],
    },
    "quint-verify.yml": {
        "changes": ["ubuntu-latest"],
        "quint-verify-pr": [COMMON_PR_LABELS],
        "quint-verify-full-changed": [COMMON_PR_LABELS],
        "quint-time-margin": [COMMON_PR_LABELS],
        "gate": ["ubuntu-latest"],
    },
    "lean-verify.yml": {
        "changes": ["ubuntu-latest"],
        "verify": [LEAN_LABELS],
        "gate": ["ubuntu-latest"],
    },
}
DRAFT_RUNNERS = {
    "ci.yml": {
        "fast-gates": ["ubuntu-latest"],
        "pr-ci-jobs": ["ubuntu-latest"],
        "id-allocator": ["ubuntu-latest"],
        "windows": ["windows-latest"],
    },
    "quint-verify.yml": {"changes": ["ubuntu-latest"], "gate": ["ubuntu-latest"]},
    "lean-verify.yml": {"changes": ["ubuntu-latest"], "gate": ["ubuntu-latest"]},
}
MERGE_GROUP_RUNNERS = {
    "ci.yml": {
        **{
            job: [ARM64_LABELS]
            for job in HEAVY_PR_RUNNERS["ci.yml"]
            if job not in ("pr-ci-jobs", "id-allocator", "windows", "quint-parts", "quint")
        },
        "quint-parts": [COMMON_LABELS],
        "quint": [COMMON_LABELS],
        "execution-host-link-check": [ARM64_LABELS, "macos-15-intel"],
        "pr-ci-jobs": ["ubuntu-latest"],
        "id-allocator": ["ubuntu-latest"],
        "windows": ["windows-latest"],
    },
    "quint-verify.yml": {
        "changes": ["ubuntu-latest"],
        "quint-verify-pr": [COMMON_LABELS],
        "quint-verify-full-changed": [COMMON_LABELS],
        "quint-time-margin": [COMMON_LABELS],
        "gate": ["ubuntu-latest"],
    },
    "lean-verify.yml": {"changes": ["ubuntu-latest"], "verify": [LEAN_LABELS], "gate": ["ubuntu-latest"]},
}
PUSH_MAIN_RUNNERS = {
    "ci.yml": {
        **{job: ["ubuntu-latest"] for job in ("check", "fast-gates", "quint-parts", "quint", "no-std-reentry")},
        **{job: ["ubuntu-latest"] for job in ("kernel-no-std", "embedded-link-check", "fsm-timer-scan-coverage")},
        "execution-host-link-check": ["ubuntu-latest", "macos-15-intel"],
        "condition-one-coverage": ["ubuntu-latest"],
        "id-allocator": ["ubuntu-latest"],
        "windows": ["windows-latest"],
    },
    "lean-verify.yml": {"changes": ["ubuntu-latest"], "verify": [LEAN_LABELS]},
}


def run_context(event: str, action: str = "", draft: bool | None = None, attempt: str = "1") -> dict:
    ctx = ci_context(event, attempt=int(attempt))
    ctx["github"]["base_ref"] = "main" if event == "pull_request" else ""
    ctx["github"]["event"]["action"] = action
    if draft is not None:
        ctx["github"]["event"]["pull_request"]["draft"] = draft
    ctx["inputs"] = {}
    return ctx


def started_jobs(workflow: dict, ctx: dict) -> dict[str, list]:
    """The jobs a run starts, with the runner of each matrix row, for a change touching every input.

    A job whose `if` holds no `always()` or `cancelled()` is skipped when a need
    was skipped, as GitHub skips it.
    """
    jobs = workflow["jobs"]
    ran: dict[str, bool] = {}

    def runs(name: str) -> bool:
        if name not in ran:
            job = jobs[name]
            needs = job.get("needs") or []
            direct = [needs] if isinstance(needs, str) else list(needs)
            condition = str(job.get("if", "success()"))
            if not re.search(r"\b(?:always|cancelled)\s*\(", condition) and not all(map(runs, direct)):
                ran[name] = False
                return False
            results = {
                need: {"result": "success" if runs(need) else "skipped", "outputs": EVERY_INPUT_CHANGED.get(need, {})}
                for need in direct
            }
            for call, value in STATUS_FUNCTIONS:
                condition = condition.replace(call, value)
            ran[name] = bool(evaluate(condition, {**ctx, "needs": results}))
        return ran[name]

    started = {}
    for name, job in jobs.items():
        if "runs-on" not in job or not runs(name):
            continue
        rows = (job.get("strategy") or {}).get("matrix", {}).get("os") or [None]
        runs_on = job["runs-on"]
        started[name] = [
            evaluate(runs_on, {**ctx, "matrix": {"os": row}}) if "${{" in str(runs_on) else runs_on for row in rows
        ]
    return started


def self_hosted(started: dict[str, list]) -> list[str]:
    return sorted(name for name, runners in started.items() if any(isinstance(r, list) and "self-hosted" in r for r in runners))


def gate_env(workflow: dict, ctx: dict, needs: dict) -> dict[str, str]:
    """The env of the gate step, each expression evaluated as GitHub turns it into a string."""
    env = {}
    for key, expression in workflow["jobs"]["gate"]["steps"][0]["env"].items():
        value = evaluate(str(expression), {**ctx, "needs": needs})
        env[key] = "" if value is None else str(value).lower() if isinstance(value, bool) else str(value)
    return env


def run_gate(workflow: dict, ctx: dict, needs: dict) -> subprocess.CompletedProcess:
    with tempfile.NamedTemporaryFile("r", suffix=".md") as summary:
        env = {**os.environ, **gate_env(workflow, ctx, needs), "GITHUB_STEP_SUMMARY": summary.name}
        result = subprocess.run(
            ["bash", "-c", workflow["jobs"]["gate"]["steps"][0]["run"]], env=env, capture_output=True, text=True
        )
        result.summary = Path(summary.name).read_text(encoding="utf-8")
    return result


def draft_needs(
    name: str, light: str = "success", fast_gates: str | None = None, heavy: str = "skipped", due: bool = True
) -> dict:
    """The needs of each gate for a run whose light jobs ended `light` and heavy jobs ended `heavy`.

    `due` says whether the change selected any heavy job of Quint or Lean.
    """
    if name == "main-pr-ci.yml":
        outputs = {
            "fast-gates-result": light if fast_gates is None else fast_gates,
            "docs-only": "false",
            "check-result": "" if heavy == "skipped" else heavy,
            "full-check": "",
        }
        return {"ci": {"result": light, "outputs": outputs}}
    selected = {"should_run": "true", "full_count": "1"} if due else {"should_run": "false", "full_count": "0"}
    changes = {"result": light, "outputs": selected}
    if name == "quint-verify.yml":
        return {
            "changes": changes,
            "quint-verify-pr": {"result": heavy, "outputs": {}},
            "quint-verify-full-changed": {"result": heavy, "outputs": {}},
        }
    return {"changes": changes, "verify": {"result": heavy, "outputs": {}}}


DRAFT_REASON = "skipped because the PR is a Draft"


def codspeed_run(action: str, attempt: str = "1", number: int = PR, run_id: int = 7000, head_repo: str = REPOSITORY) -> dict:
    payload = {"action": action, "pull_request": {"number": number, "head": {"repo": {"full_name": head_repo}}}}
    github = {
        "event_name": "pull_request",
        "event": payload,
        "ref": f"refs/pull/{number}/merge",
        "repository": REPOSITORY,
        "workflow": "CodSpeed",
        "run_id": str(run_id),
        "run_attempt": attempt,
    }
    return {"github": github, "inputs": {}}


def codspeed_main_run(event: str = "push", run_id: int = 8000) -> dict:
    github = {
        "event_name": event,
        "event": {},
        "ref": "refs/heads/main",
        "repository": REPOSITORY,
        "workflow": "CodSpeed",
        "run_id": str(run_id),
        "run_attempt": "1",
    }
    return {"github": github, "inputs": {}}


class CodspeedWorkflowTests(unittest.TestCase):
    """CodSpeed stays SHA-pinned, least-privilege, rerun-safe, path-filtered, same-repo only, and off merge_group (#499)."""

    def setUp(self):
        self.workflow = load("codspeed.yml")
        self.job = self.workflow["jobs"]["benchmarks"]
        self.group = self.workflow["concurrency"]["group"]
        self.cancel = self.workflow["concurrency"]["cancel-in-progress"]

    def test_triggers_runner_and_permissions_match_issue_499(self):
        on = self.workflow["on"]
        self.assertEqual(on["push"]["branches"], ["main"])
        self.assertNotIn("paths", on["push"])
        pr = on["pull_request"]
        self.assertEqual(pr["branches"], ["main"])
        self.assertEqual(pr["types"], ["opened", "synchronize", "reopened"])
        self.assertIn("workflow_dispatch", on)
        self.assertNotIn("merge_group", on)
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertEqual(self.job["permissions"], {"contents": "read", "id-token": "write"})
        self.assertEqual(self.job["runs-on"], "ubuntu-latest")
        run_step = next(step for step in self.job["steps"] if step.get("uses", "").startswith("CodSpeedHQ/action@"))
        self.assertEqual(run_step["with"]["mode"], "simulation")

    def test_actions_are_40_char_sha_pinned_and_checkout_disables_credentials(self):
        sha_pin = re.compile(r"^[^@]+@[0-9a-f]{40}$")
        uses_steps = [step for step in self.job["steps"] if "uses" in step]
        self.assertEqual(len(uses_steps), 3)
        for step in uses_steps:
            self.assertRegex(step["uses"], sha_pin)
            if step["uses"].startswith("actions/checkout@"):
                self.assertIs(step.get("with", {}).get("persist-credentials"), False)

    def test_only_benchmark_inputs_start_a_pr_run(self):
        paths = self.workflow["on"]["pull_request"]["paths"]
        for active in (
            "crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs",
            "benchmarks/codspeed/benches/typed_actor.rs",
            "benchmarks/codspeed/Cargo.lock",
            "Cargo.toml",
            "rust-toolchain.toml",
            ".github/workflows/codspeed.yml",
        ):
            with self.subTest(path=active):
                self.assertTrue(_paths_triggered(paths, [active]))
        for skipped in (
            ["docs/guides/coding-rules.md"],
            ["README.md", "website/docs/en/index.md"],
            ["benchmarks/actor-compare/Cargo.toml"],
            ["scripts/check_workflows.py"],
            [".github/workflows/security.yml"],
        ):
            with self.subTest(skipped=skipped):
                self.assertFalse(_paths_triggered(paths, skipped))

    def test_a_fork_pr_starts_no_job(self):
        condition = str(self.job["if"])
        self.assertTrue(evaluate(condition, codspeed_run("opened")))
        self.assertFalse(evaluate(condition, codspeed_run("opened", head_repo="someone/fraktor-rs")))
        for event in ("push", "workflow_dispatch"):
            with self.subTest(event=event):
                self.assertTrue(evaluate(condition, codspeed_main_run(event)))

    def test_concurrency_is_rerun_safe_and_cancels_only_older_pr_head(self):
        older = codspeed_run("synchronize", run_id=7000)
        self.assertTrue(cancels(self.group, self.cancel, older, codspeed_run("synchronize", run_id=7001)))
        self.assertFalse(
            cancels(self.group, self.cancel, older, codspeed_run("synchronize", number=PR + 1, run_id=7001))
        )
        current = codspeed_run("synchronize", run_id=7001)
        self.assertFalse(
            cancels(self.group, self.cancel, current, codspeed_run("synchronize", attempt="2", run_id=7000))
        )
        self.assertFalse(cancels(self.group, self.cancel, current, codspeed_run("reopened", run_id=7002)))
        # Negative control: naive workflow-ref concurrency cancels the current head on rerun.
        self.assertTrue(
            cancels(BEFORE_SECURITY_GROUP, "true", current, codspeed_run("synchronize", attempt="2", run_id=7000))
        )

    def test_a_push_to_main_never_cancels_the_baseline_run_of_main(self):
        running = codspeed_main_run("push", run_id=8000)
        for newer in (codspeed_main_run("push", run_id=8001), codspeed_main_run("workflow_dispatch", run_id=8001)):
            with self.subTest(event=newer["github"]["event_name"]):
                self.assertFalse(evaluate(self.cancel, newer))
                self.assertFalse(cancels(self.group, self.cancel, running, newer))
        shared = "${{ format('codspeed-{0}', github.ref) }}"
        self.assertTrue(cancels(shared, BEFORE_CODEQL_CANCEL, running, codspeed_main_run(run_id=8001)))

    def test_later_push_or_backfill_cannot_replace_a_pending_main_baseline(self):
        # GitHub replaces the pending run in a shared group even with cancel-in-progress disabled.
        running = codspeed_main_run(run_id=8000)
        pending = codspeed_main_run(run_id=8001)
        for event in ("push", "workflow_dispatch"):
            with self.subTest(event=event):
                incoming = codspeed_main_run(event, run_id=8002)
                groups = {evaluate(self.group, run) for run in (running, pending, incoming)}
                self.assertEqual(len(groups), 3)


class DraftPrRunsOnlyTheLightChecks(unittest.TestCase):
    """A Draft PR takes no self-hosted runner; ready_for_review and later pushes run the heavy jobs (#640)."""

    def setUp(self):
        self.workflows = {name: load(name) for name in PR_WORKFLOWS}

    def test_a_draft_pr_takes_no_self_hosted_runner(self):
        for action in ("opened", "synchronize", "reopened"):
            for name in HEAVY_WORKFLOWS:
                with self.subTest(action=action, workflow=name):
                    started = started_jobs(self.workflows[name], run_context("pull_request", action, draft=True))
                    self.assertEqual(self_hosted(started), [])
                    self.assertEqual({job: started[job] for job in started if job != "gate"}, {
                        job: runners for job, runners in DRAFT_RUNNERS[name].items() if job != "gate"
                    })

    def test_marking_ready_and_pushing_after_run_the_heavy_jobs(self):
        for action in ("ready_for_review", "synchronize", "opened", "reopened"):
            for name in HEAVY_WORKFLOWS:
                with self.subTest(action=action, workflow=name):
                    started = started_jobs(self.workflows[name], run_context("pull_request", action, draft=False))
                    self.assertEqual(started, HEAVY_PR_RUNNERS[name])

    def test_marking_a_pr_ready_starts_a_run_of_every_pr_workflow(self):
        for name in PR_WORKFLOWS:
            with self.subTest(workflow=name):
                types = (self.workflows[name]["on"]["pull_request"] or {}).get("types", DEFAULT_PR_TYPES)
                self.assertEqual(sorted(types), sorted([*DEFAULT_PR_TYPES, "ready_for_review"]))

    def test_merge_group_and_push_to_main_run_the_same_jobs_on_the_same_runners(self):
        for name, expected in MERGE_GROUP_RUNNERS.items():
            with self.subTest(event="merge_group", workflow=name):
                self.assertEqual(started_jobs(self.workflows[name], run_context("merge_group")), expected)
        for name, expected in PUSH_MAIN_RUNNERS.items():
            with self.subTest(event="push", workflow=name):
                self.assertEqual(started_jobs(self.workflows[name], run_context("push")), expected)
        self.assertNotIn("push", self.workflows["quint-verify.yml"]["on"])
        self.assertNotIn("push", self.workflows["main-pr-ci.yml"]["on"])

    def test_the_ready_run_waits_for_the_draft_run_instead_of_cancelling_it(self):
        # Both runs share the PR's group, so the ready run's suite is the
        # newest on the head and holds the required check; the Draft run is
        # short and is not cancelled midway.
        for name in PR_WORKFLOWS:
            if name == "ci.yml":
                continue
            with self.subTest(workflow=name):
                concurrency = self.workflows[name]["concurrency"]
                draft = run_context("pull_request", "synchronize", draft=True)
                ready = run_context("pull_request", "ready_for_review", draft=False)
                self.assertEqual(evaluate(concurrency["group"], ready), evaluate(concurrency["group"], draft))
                self.assertFalse(evaluate(str(concurrency["cancel-in-progress"]), ready))

    def test_each_gate_passes_a_draft_and_says_why_the_heavy_checks_were_skipped(self):
        for name in ("main-pr-ci.yml", "quint-verify.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                result = run_gate(self.workflows[name], run_context("pull_request", "opened", draft=True), draft_needs(name))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(DRAFT_REASON, result.stdout)
                self.assertIn(DRAFT_REASON, result.summary)

    def test_a_draft_gate_still_fails_a_failed_light_job(self):
        for name in ("main-pr-ci.yml", "quint-verify.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                ctx = run_context("pull_request", "opened", draft=True)
                self.assertNotEqual(run_gate(self.workflows[name], ctx, draft_needs(name, light="failure")).returncode, 0)

    def test_a_draft_gate_fails_a_fast_gates_job_that_did_not_pass(self):
        # ci.result counts a skipped job as a pass (#2477), so the gate reads
        # the fast gates' own result on a Draft too.
        ctx = run_context("pull_request", "opened", draft=True)
        for result in ("skipped", "cancelled", "failure", ""):
            with self.subTest(fast_gates=result):
                needs = draft_needs("main-pr-ci.yml", fast_gates=result)
                self.assertNotEqual(run_gate(self.workflows["main-pr-ci.yml"], ctx, needs).returncode, 0)

    def test_a_draft_gate_fails_a_heavy_job_that_ran(self):
        ctx = run_context("pull_request", "opened", draft=True)
        for name in ("quint-verify.yml", "lean-verify.yml"):
            for heavy in ("success", "failure", "cancelled"):
                with self.subTest(workflow=name, heavy=heavy):
                    result = run_gate(self.workflows[name], ctx, draft_needs(name, heavy=heavy))
                    self.assertNotEqual(result.returncode, 0)

    def test_a_draft_with_no_heavy_job_due_passes_without_the_draft_notice(self):
        ctx = run_context("pull_request", "opened", draft=True)
        for name in ("quint-verify.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                result = run_gate(self.workflows[name], ctx, draft_needs(name, due=False))
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertNotIn(DRAFT_REASON, result.stdout + result.summary)

    def test_a_draft_runs_cargo_fmt_in_the_fast_gates_job(self):
        # check runs cargo fmt and a Draft skips check, so fast-gates runs it
        # on a Draft only and each run formats once.
        steps = self.workflows["ci.yml"]["jobs"]["fast-gates"]["steps"]
        fmt = next(step for step in steps if step.get("name") == "cargo fmt")
        self.assertEqual(fmt["run"], "cargo fmt --check")
        for draft, expected in ((True, True), (False, False)):
            with self.subTest(draft=draft):
                self.assertEqual(bool(evaluate(fmt["if"], run_context("pull_request", "opened", draft=draft))), expected)
        for event in ("merge_group", "push"):
            with self.subTest(event=event):
                self.assertFalse(evaluate(fmt["if"], run_context(event)))

    def test_a_ready_pr_does_not_pass_with_the_heavy_jobs_skipped(self):
        for name in ("main-pr-ci.yml", "quint-verify.yml", "lean-verify.yml"):
            for action in ("ready_for_review", "synchronize"):
                with self.subTest(workflow=name, action=action):
                    ctx = run_context("pull_request", action, draft=False)
                    result = run_gate(self.workflows[name], ctx, draft_needs(name))
                    self.assertNotEqual(result.returncode, 0)
                    self.assertNotIn(DRAFT_REASON, result.stdout + result.summary)

    def test_a_merge_group_never_takes_the_draft_branch(self):
        # A merge_group payload carries no pull_request, so a gate given a
        # skipped heavy job fails it however the run came to be.
        for name in ("main-pr-ci.yml", "quint-verify.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                ctx = run_context("merge_group")
                ctx["github"]["event"]["pull_request"]["draft"] = True
                self.assertNotEqual(run_gate(self.workflows[name], ctx, draft_needs(name)).returncode, 0)

    def test_dropping_the_draft_guard_puts_a_draft_back_on_the_self_hosted_runners(self):
        # Negative control: the guard each heavy job carries is what keeps a
        # Draft off the self-hosted runners.
        guard = "&& !(github.event_name == 'pull_request' && github.event.pull_request.draft)"
        for name in HEAVY_WORKFLOWS:
            with self.subTest(workflow=name):
                text = (WORKFLOWS / name).read_text(encoding="utf-8")
                self.assertIn(guard, text)
                unguarded = parse(text.replace(guard, "").replace("!github.event.pull_request.draft && ", ""))
                started = started_jobs(unguarded, run_context("pull_request", "opened", draft=True))
                self.assertNotEqual(self_hosted(started), [])


LABELER_CONFIG = ROOT / ".github" / "labeler.yml"
LABELER_PIN = "actions/github-script@3a2844b7e9c422d3c10d287c895573f7108da1b3"
LABELER_GLOBS = {
    "area:actor-classic": [
        "crates/fraktor-actor/**",
        "crates/fraktor-actor-kernel/**",
        "crates/fraktor-actor-kernel-domain/**",
        "crates/fraktor-actor-port/**",
        "crates/fraktor-actor-adaptor-*/**",
        "crates/fraktor-testkit/**",
    ],
    "area:actor-typed": [
        "crates/fraktor-actor-typed/**",
        "crates/fraktor-actor-typed-domain/**",
        "crates/fraktor-testkit-typed/**",
    ],
    "area:stream": ["crates/fraktor-stream*/**"],
    "area:remote": ["crates/fraktor-remote*/**"],
    "area:examples": ["examples/**"],
    "area:formal-verification": [
        "**/*.qnt",
        "quint-verify/**",
        "tools/lean/**",
        "specs/**",
        "mbt-replays/**",
        "ledger/**",
    ],
    "area:benchmarks": ["benchmarks/**"],
    "area:release": [
        ".github/release-gate.py",
        ".github/release_gate_*.py",
        ".github/crates-io.py",
        ".github/crates_io_*.py",
        ".github/workflows/lib-*.yml",
        ".github/quint/release_path.qnt",
        "scripts/check_crate_packaging.py",
    ],
    "ci": [".github/**", "scripts/**", "renovate.json", "deny.toml"],
    "documentation": ["docs/**", "website/**", "**/*.md"],
}
# The pre-v5 schema: a bare glob list per label. v5 and later read it as no match at all.
LABELER_V4_CONFIG = """
area:stream:
  - 'crates/fraktor-stream*/**'
"""


def labeler_globs(config: object) -> tuple[dict[str, list[str]], list[str]]:
    """The globs of each label of a v5+ `changed-files` / `any-glob-to-any-file` config, and its shape errors."""
    if not isinstance(config, dict):
        return {}, ["the config is not a mapping of labels"]
    globs, errors = {}, []
    for label, rules in config.items():
        found = []
        for rule in rules if isinstance(rules, list) else [rules]:
            changed = rule.get("changed-files") if isinstance(rule, dict) else None
            if not isinstance(changed, list):
                errors.append(f"{label}: a rule is not `changed-files`")
                continue
            for matcher in changed:
                patterns = matcher.get("any-glob-to-any-file") if isinstance(matcher, dict) else None
                if not isinstance(patterns, list) or not all(isinstance(p, str) for p in patterns):
                    errors.append(f"{label}: a `changed-files` entry is not `any-glob-to-any-file`")
                    continue
                found.extend(patterns)
        globs[label] = found
    return globs, errors


# Run the workflow's own script with a local Octokit double. No credentials or network are needed.
LABELER_API = r"""
const assert = require('node:assert/strict');
const {config, paths, existing, concurrent, runs, override, current,
       numbers, scheduled, sibling, base} = JSON.parse(require('node:fs').readFileSync(0, 'utf8'));
const run = {head_repository: {id: 7, full_name: 'fork/repo'}, head_branch: 'topic', head_sha: 'abc',
             pull_requests: numbers.map(number => ({number, base: {ref: 'main'}}))};
const context = {repo: {owner: 'org', repo: 'repo'}, sha: 'default',
                 eventName: scheduled ? 'schedule' : 'workflow_run', payload: scheduled ? {} : {workflow_run: run}};
const head = {repo: {id: 7}, ref: 'topic', sha: 'abc'};
const labels = new Set(existing);
function pr(changes, ref = 'main', number = 42) {
  return {number, state: 'open', base: {ref, sha: 'base'}, head: {...head, ...changes}, labels: [...labels].map(name => ({name}))};
}
const writes = [];
const github = {
  rest: {
    repos: {getContent: async args => {
      assert.deepEqual(args, {...context.repo, path: '.github/labeler.yml', ref: 'default'});
      return {data: {content: Buffer.from(config).toString('base64')}};
    }},
    pulls: {
      list: Symbol('list'), listFiles: Symbol('listFiles'),
      get: async args => {
        assert.deepEqual(args, {...context.repo, pull_number: 42});
        return {data: pr(current, base)};
      }
    },
    issues: {addLabels: async args => {
      assert.deepEqual(args, {...context.repo, issue_number: 42, labels: args.labels});
      assert.ok(args.labels.length);
      concurrent.forEach(label => labels.add(label));
      writes.push(args.labels);
      args.labels.forEach(label => labels.add(label));
    }}
  },
  paginate: async (endpoint, args) => {
    if (endpoint === github.rest.pulls.list) {
      const filter = scheduled ? {} : {head: 'fork:topic'};
      assert.deepEqual(args, {...context.repo, state: 'open', ...filter, per_page: 100});
      const pulls = [pr(override)];
      if (sibling) pulls.unshift(pr({}, 'release', 43));
      return pulls;
    }
    assert.equal(endpoint, github.rest.pulls.listFiles);
    assert.deepEqual(args, {...context.repo, pull_number: 42, per_page: 100});
    return paths.map(filename => ({filename}));
  }
};
async function label() {
"""


def run_labeler(paths, *, existing=(), concurrent=(), runs=1, override=None, current=None,
                numbers=(42,), scheduled=False, sibling=False, base="main"):
    workflow = parse((WORKFLOWS / "labeler.yml").read_text(encoding="utf-8"))
    script = workflow["jobs"]["label"]["steps"][0]["with"]["script"]
    inputs = dict(config=LABELER_CONFIG.read_text(), paths=paths, existing=existing, concurrent=concurrent, runs=runs,
                  override=override, current=current, numbers=numbers, scheduled=scheduled, sibling=sibling, base=base)
    program = LABELER_API + script + """
}
(async () => {
  for (let i = 0; i < runs; i++) await label();
  process.stdout.write(JSON.stringify({labels: [...labels].sort(), writes}));
})();
"""
    result = subprocess.run(["node", "-e", program], input=json.dumps(inputs), text=True, stdout=subprocess.PIPE, check=True)
    return json.loads(result.stdout)


def labeler_workflow_errors(workflow: dict) -> list[str]:
    """Only the default branch workflow may grant the label job write access (#735)."""
    errors = []
    on = workflow["on"] or {}
    if on != {
        "workflow_run": {"workflows": ["Security"], "types": ["requested"]},
        "schedule": [{"cron": "37 * * * *"}],
    }:
        errors.append(f"unexpected triggers {on}")
    if workflow.get("permissions") != {}:
        errors.append("workflow permissions are not empty")
    jobs = workflow.get("jobs") or {}
    if len(jobs) != 1:
        errors.append(f"{len(jobs)} jobs, not one")
    for name, job in jobs.items():
        if job.get("if") != "${{ github.event_name == 'schedule' || github.event.workflow_run.event == 'pull_request' }}":
            errors.append(f"{name}: missing PR guard")
        if job.get("permissions") != {"contents": "read", "pull-requests": "write"}:
            errors.append(f"{name}: permissions are not contents: read and pull-requests: write")
        if job.get("runs-on") != "ubuntu-latest":
            errors.append(f"{name}: runs on {job.get('runs-on')!r}, not ubuntu-latest")
        if not isinstance(job.get("timeout-minutes"), int) or job["timeout-minutes"] > 10:
            errors.append(f"{name}: timeout-minutes is not at most 10")
        steps = job.get("steps") or []
        for step in steps:
            uses = str(step.get("uses", ""))
            if uses.lower().startswith("actions/checkout"):
                errors.append(f"{name}: checks out code on workflow_run")
            if "run" in step:
                errors.append(f"{name}: runs a shell step on workflow_run")
            if uses and not re.fullmatch(r"[^@]+@[0-9a-f]{40}", uses):
                errors.append(f"{name}: {uses} is not pinned to a 40-character SHA")
        if len(steps) != 1 or steps[0].get("uses") != LABELER_PIN:
            errors.append(f"{name}: expected only {LABELER_PIN}")
        elif "${{" in steps[0]["with"]["script"]:
            errors.append(f"{name}: interpolates expressions into executable code")
    return errors


class LabelerConfig(unittest.TestCase):
    """`.github/labeler.yml` maps every #501 label through the v5+ `changed-files` schema."""

    def setUp(self):
        self.text = LABELER_CONFIG.read_text(encoding="utf-8")
        self.globs, self.errors = labeler_globs(yaml.safe_load(self.text))

    def test_the_config_uses_changed_files_any_glob_to_any_file(self):
        self.assertEqual(self.errors, [])

    def test_every_label_maps_exactly_the_issue_globs(self):
        self.assertEqual(self.globs, LABELER_GLOBS)

    def test_paths_take_their_area_labels(self):
        cases = {
            "crates/fraktor-actor-kernel/src/lib.rs": {"area:actor-classic"},
            "crates/fraktor-actor-adaptor-tokio/src/lib.rs": {"area:actor-classic"},
            "crates/fraktor-actor-typed/src/lib.rs": {"area:actor-typed"},
            "crates/fraktor-stream-typed/src/lib.rs": {"area:stream"},
            "crates/fraktor-remote-kernel/src/lib.rs": {"area:remote"},
            "crates/fraktor-actor-kernel/specs/lifecycle.qnt": {"area:actor-classic", "area:formal-verification"},
            "specs/actor/mailbox.qnt": {"area:formal-verification"},
            ".github/release-gate.py": {"area:release", "ci"},
            ".github/workflows/labeler.yml": {"ci"},
            "README.md": {"documentation"},
            "crates/fraktor-remote/README.md": {"area:remote", "documentation"},
            ".hidden/.notes.md": {"documentation"},
            ".github/quint/release_path.qnt": {"area:formal-verification", "area:release", "ci"},
            "crates/fraktor-actor-adaptor-a/b/src/lib.rs": {"area:actor-classic"},
            "crates/fraktor-actor-typed-other/lib.rs": set(),
            "Cargo.lock": set(),
        }
        for path, labels in cases.items():
            with self.subTest(path=path):
                self.assertEqual(set(run_labeler([path])["labels"]), labels)

    def test_manual_addition_at_write_time_survives(self):
        result = run_labeler(["scripts/ci.py"], existing=["enhancement"], concurrent=["bug"])
        self.assertEqual(result["labels"], ["bug", "ci", "enhancement"])
        self.assertEqual(result["writes"], [["ci"]])

    def test_no_matches_send_no_write(self):
        result = run_labeler(["Cargo.lock"], existing=["bug", "ci"])
        self.assertEqual(result, {"labels": ["bug", "ci"], "writes": []})

    def test_already_labeled_pr_and_repeated_runs(self):
        result = run_labeler(["scripts/a", "scripts/b"], existing=["ci", "points:3"], runs=2)
        self.assertEqual(result["labels"], ["ci", "points:3"])
        self.assertEqual(result["writes"], [])
        result = run_labeler(["scripts/a", "scripts/b"], runs=2)
        self.assertEqual(result["writes"], [["ci"]])

    def test_an_unrelated_or_stale_fork_head_never_gets_labels(self):
        for change in ({"repo": {"id": 8}}, {"repo": None}, {"ref": "other"}, {"sha": "old"}):
            with self.subTest(change=change):
                self.assertEqual(run_labeler(["scripts/a"], override=change)["writes"], [])
        self.assertEqual(run_labeler(["scripts/a"], current={"sha": "new"})["writes"], [])

    def test_only_the_originating_pr_gets_labels_for_a_shared_head(self):
        self.assertEqual(run_labeler(["scripts/a"], sibling=True)["writes"], [["ci"]])
        for numbers in ((), (99,), (42, 43)):
            with self.subTest(numbers=numbers):
                self.assertEqual(run_labeler(["scripts/a"], numbers=numbers, sibling=True)["writes"], [])

    def test_an_unassociated_fork_waits_for_reconciliation(self):
        self.assertEqual(run_labeler(["scripts/a"], numbers=())["writes"], [])

    def test_retargeting_before_write_skips_both_paths(self):
        for scheduled in (False, True):
            with self.subTest(scheduled=scheduled):
                self.assertEqual(run_labeler(["scripts/a"], scheduled=scheduled, base="release")["writes"], [])

    def test_schedule_recovers_without_a_security_request(self):
        result = run_labeler(["scripts/a"], scheduled=True, numbers=(), existing=["bug"])
        self.assertEqual(result, {"labels": ["bug", "ci"], "writes": [["ci"]]})

    def test_security_rerun_needs_no_new_request_to_recover(self):
        source = load("labeler.yml")["on"]["workflow_run"]
        self.assertEqual(source["types"], ["requested"])
        result = run_labeler(["scripts/a"], scheduled=True, numbers=(), runs=2)
        self.assertEqual(result["writes"], [["ci"]])

    def test_the_v4_schema_does_not_pass(self):
        _, errors = labeler_globs(yaml.safe_load(LABELER_V4_CONFIG))
        self.assertEqual(errors, ["area:stream: a rule is not `changed-files`"])

    def test_an_unquoted_leading_star_glob_is_not_yaml(self):
        with self.assertRaises(yaml.YAMLError):
            yaml.safe_load("documentation:\n  - changed-files:\n      - any-glob-to-any-file:\n          - **/*.md\n")


class LabelerWorkflowSafety(unittest.TestCase):
    """labeler.yml runs no PR code on workflow_run and never removes a manual label (#501)."""

    def setUp(self):
        self.text = (WORKFLOWS / "labeler.yml").read_text(encoding="utf-8")
        self.workflow = parse(self.text)

    def mutated(self, edit) -> list[str]:
        workflow = parse(self.text)
        edit(workflow, next(iter(workflow["jobs"].values())))
        return labeler_workflow_errors(workflow)

    def test_the_workflow_keeps_every_safety_invariant(self):
        self.assertEqual(labeler_workflow_errors(self.workflow), [])
        self.assertIn(f"{LABELER_PIN} # v9.0.0", self.text)

    def test_a_checkout_step_does_not_pass(self):
        for uses in ("actions/checkout@11d5960a326750d5838078e36cf38b85af677262", "Actions/Checkout@v4"):
            with self.subTest(uses=uses):
                errors = self.mutated(lambda _, job: job["steps"].insert(0, {"uses": uses}))
                self.assertIn("label: checks out code on workflow_run", errors)

    def test_pr_data_cannot_be_interpolated_into_the_script(self):
        script = "const title = '${{ github.event.pull_request.title }}'"
        errors = self.mutated(lambda _, job: job["steps"][0]["with"].update(script=script))
        self.assertIn("label: interpolates expressions into executable code", errors)

    def test_a_merge_group_or_pull_request_trigger_does_not_pass(self):
        for trigger in ("merge_group", "pull_request", "pull_request_target"):
            with self.subTest(trigger=trigger):
                errors = self.mutated(lambda workflow, _: workflow["on"].update({trigger: None}))
                self.assertEqual(len(errors), 1)
                self.assertIn(trigger, errors[0])

    def test_wider_permissions_do_not_pass(self):
        self.assertEqual(
            self.mutated(lambda workflow, _: workflow.update({"permissions": {"pull-requests": "write"}})),
            ["workflow permissions are not empty"],
        )
        self.assertEqual(
            self.mutated(lambda _, job: job["permissions"].update({"issues": "write"})),
            ["label: permissions are not contents: read and pull-requests: write"],
        )

    def test_a_tag_pin_or_a_self_hosted_runner_does_not_pass(self):
        self.assertIn(
            "label: actions/github-script@v9 is not pinned to a 40-character SHA",
            self.mutated(lambda _, job: job["steps"][0].update({"uses": "actions/github-script@v9"})),
        )
        self.assertEqual(
            self.mutated(lambda _, job: job.update({"runs-on": "self-hosted"})),
            ["label: runs on 'self-hosted', not ubuntu-latest"],
        )

    def test_non_pr_runs_cannot_start_the_label_job(self):
        self.assertIn("label: missing PR guard", self.mutated(lambda _, job: job.pop("if", None)))

    def test_source_covers_all_pr_heads(self):
        source = load("security.yml")
        self.assertEqual(source["name"], "Security")
        self.assertEqual(source["on"]["pull_request"], {"types": DEFAULT_PR_TYPES})


if __name__ == "__main__":
    unittest.main()
