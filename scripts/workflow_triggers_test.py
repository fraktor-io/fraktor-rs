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
own (#1839). quint-parts runs on ubuntu-latest on every event (#1066).
Gates never wait behind a build (#852): the Quint and Lean gates use
ubuntu-latest on every event, and the Fraktor CI and Docs CI gates take the
fraktor-light pool, which runs no build of the workspace (#3094).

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

The mirror job of itf-cache-publish.yml runs against a stand-in `gh` (#4112). It
sends no asset twice, deletes all but the newest 300, and the jobs that know the
address of the bucket mask it with its bare host.

sync-first-party-crates.yml reads the event of a first-party release and a run by hand
alike, one run at a time for each source, and stops with a warning without its App.
"""

from __future__ import annotations

import itertools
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


class DraftReadyTriggers(unittest.TestCase):
    def test_only_main_code_can_promote(self):
        workflow = load("draft-ready.yml")
        events = workflow["on"]
        self.assertEqual(set(events), {"workflow_run", "check_suite", "schedule", "workflow_dispatch"})
        self.assertEqual(
            events["workflow_run"]["workflows"], ["Main PR CI", "Docs CI", "Quint Verify", "Lean Verify", "Bug PR MBT"]
        )
        for event in ("check_suite", "workflow_run"):
            self.assertEqual(events[event]["types"], ["completed"])
        self.assertEqual(events["schedule"], [{"cron": "*/5 * * * *"}])
        self.assertEqual(workflow["concurrency"], {"group": "draft-ready", "cancel-in-progress": False})
        self.assertEqual(workflow["permissions"], {})
        job = workflow["jobs"]["promote"]
        self.assertEqual(
            job["permissions"],
            {"contents": "read", "pull-requests": "read", "checks": "read", "statuses": "read", "actions": "read"},
        )
        self.assertIn("github.ref == 'refs/heads/main'", job["if"])
        checkout, token, runners_token = [step for step in job["steps"] if "uses" in step]
        for step in (checkout, token, runners_token):
            self.assertRegex(step["uses"], r"@[a-f0-9]{40}$")
        self.assertEqual(checkout["with"]["ref"], "refs/heads/main")
        self.assertFalse(checkout["with"]["persist-credentials"])
        sparse = {line.strip() for line in checkout["with"]["sparse-checkout"].splitlines() if line.strip()}
        self.assertIn("tools/xtask/retry-backoff-domain", sparse)
        self.assertEqual(token["if"], "${{ vars.AUTO_READY_MODE == 'act' }}")
        permissions = {k: v for k, v in token["with"].items() if k.startswith("permission-")}
        self.assertEqual(permissions, {"permission-contents": "write", "permission-pull-requests": "write"})
        self.assertEqual(runners_token["if"], "${{ vars.DRAFT_READY_MIN_FREE_PR_RUNNERS != '' }}")
        self.assertTrue(runners_token["continue-on-error"])
        runner_permissions = {k: v for k, v in runners_token["with"].items() if k.startswith("permission-")}
        self.assertEqual(runner_permissions, {"permission-administration": "read"})
        env = job["steps"][-1]["env"]
        self.assertEqual(env["DRAFT_READY_READ_TOKEN"], "${{ github.token }}")
        self.assertEqual(env["DRAFT_READY_WRITE_TOKEN"], "${{ steps.app.outputs.token }}")
        self.assertEqual(env["DRAFT_READY_RUNNERS_TOKEN"], "${{ steps.runners-app.outputs.token }}")
        self.assertEqual(env["AUTO_READY_MODE"], "${{ vars.AUTO_READY_MODE }}")
        self.assertEqual(env["DRAFT_READY_MAX_ACTIVE_READY"], "${{ vars.DRAFT_READY_MAX_ACTIVE_READY }}")
        self.assertEqual(env["DRAFT_READY_BOOST_MAX_READY"], "${{ vars.DRAFT_READY_BOOST_MAX_READY }}")
        self.assertEqual(env["DRAFT_READY_TARGET_MQ_DEPTH"], "${{ vars.DRAFT_READY_TARGET_MQ_DEPTH }}")
        self.assertEqual(env["DRAFT_READY_HARD_MAX_READY"], "${{ vars.DRAFT_READY_HARD_MAX_READY }}")
        self.assertEqual(env["DRAFT_READY_MAX_QUEUED_RUNS"], "${{ vars.DRAFT_READY_MAX_QUEUED_RUNS }}")
        self.assertEqual(env["DRAFT_READY_MIN_FREE_PR_RUNNERS"], "${{ vars.DRAFT_READY_MIN_FREE_PR_RUNNERS }}")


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
        # main is scanned daily, not on each push (#1217).
        self.assertNotIn("push", self.workflow["on"])
        self.assertEqual(self.workflow["on"]["schedule"], [{"cron": "17 3 * * *"}])

    def test_draft_retry_runs_both_scans_without_using_the_old_diff(self):
        jobs = self.workflow["jobs"]
        trivy = jobs["trivy"]
        steps = {step.get("id"): step for step in trivy["steps"]}
        retry = security_run("synchronize", attempt="2")
        retry["github"]["event"]["pull_request"]["draft"] = True
        self.assertTrue(evaluate(trivy["if"], retry))
        self.assertFalse(evaluate(steps["scope"]["if"], retry))
        self.assertTrue(evaluate(steps["vulnerabilities"]["if"], retry))
        self.assertTrue(evaluate(jobs["cargo-audit"]["if"].replace("cancelled()", "false"), retry))

    def test_security_scan_scope(self):
        jobs = self.workflow["jobs"]
        trivy, audit = jobs["trivy"], jobs["cargo-audit"]
        steps = {step.get("id"): step for step in trivy["steps"]}
        audit_if = audit["if"].replace("cancelled()", "false")
        context = security_run("ready_for_review")
        pr = context["github"]["event"]["pull_request"]
        for draft in (True, False):
            pr["draft"] = draft
            self.assertEqual(evaluate(trivy["if"], context), not draft)
            self.assertEqual(evaluate(audit_if, context), not draft)
        self.assertTrue(evaluate(steps["vulnerabilities"]["if"], context))
        self.assertEqual(steps["secrets"]["if"], "${{ !cancelled() }}")
        self.assertEqual(audit["needs"], "trivy")
        for event in ("schedule", "workflow_dispatch"):
            self.assertIn(event, self.workflow["on"])
            run = {"github": {"event_name": event}}
            self.assertFalse(evaluate(steps["scope"]["if"], run))
            self.assertTrue(evaluate(trivy["if"], run))
            self.assertTrue(evaluate(steps["vulnerabilities"]["if"], run))
            self.assertTrue(evaluate(audit_if, run))

    def test_security_changed_paths(self):
        trivy = self.workflow["jobs"]["trivy"]
        steps = {step.get("id"): step for step in trivy["steps"]}
        audit_if = self.workflow["jobs"]["cargo-audit"]["if"].replace("cancelled()", "false")
        context = security_run("ready_for_review")
        self.assertTrue(evaluate(steps["scope"]["if"], context))
        with tempfile.TemporaryDirectory() as tmp:

            def git(*args):
                subprocess.run(
                    ["git", "-c", "user.name=test", "-c", "user.email=test@example.org", *args],
                    cwd=tmp,
                    check=True,
                    stdout=subprocess.DEVNULL,
                )

            git("init", "-q")
            git("config", "commit.gpgsign", "false")
            git("commit", "--allow-empty", "-m", "base")
            output = Path(tmp, "output")
            env = dict(os.environ, GITHUB_OUTPUT=str(output), BASE="HEAD^", HEAD_SHA="HEAD")
            for path, full, cargo in (
                ("README.md", False, False),
                ("src/lib.rs", False, False),
                ("Cargo.lock", True, True),
                ("tools/a/Cargo.lock", True, True),
                (".github/workflows/security.yml", True, True),
                ("scripts/check_cargo_audit.py", False, True),
                ("scripts/check_cargo_deny_licenses.py", False, True),
                ("containers/Containerfile", True, False),
                ("dev.Dockerfile", True, False),
                ("charts/templates/helpers.tpl", True, False),
                ("go.mod", True, False),
                ("app/pom.xml", True, False),
                ("gradle.lockfile", True, False),
                ("app/Dockerfile.md", True, False),
                (".github/actions/build/README.md", True, False),
                ("future.manifest", True, False),
                ("spec.qnt", False, False),
                ("website/requirements.txt", True, False),
                (".github/workflows/ci.yml", True, False),
                ("package-lock.json", True, False),
                (".trivy/config.yaml", True, False),
            ):
                file = Path(tmp, path)
                file.parent.mkdir(parents=True, exist_ok=True)
                file.touch()
                git("add", "-f", path)
                git("commit", "-m", path)
                output.write_text("")
                subprocess.run(["bash", "-ec", steps["scope"]["run"]], cwd=tmp, env=env, check=True)
                outputs = dict(line.split("=") for line in output.read_text().splitlines())
                context["steps"] = {"scope": {"outputs": outputs}}
                skip = evaluate(trivy["outputs"]["skip_audit"], context)
                context["needs"] = {"trivy": {"outputs": {"skip_audit": skip}}}
                with self.subTest(path=path):
                    self.assertEqual(evaluate(steps["vulnerabilities"]["if"], context), full)
                    self.assertEqual(evaluate(audit_if, context), cargo)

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
        if (
            uses
            and uses.startswith("actions/checkout@")
            and (step.get("with") or {}).get("persist-credentials") is not False
        ):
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
# Required checks of main (branch protection) and where each is produced. Quint
# Verify runs hourly on main, not on a pull request or merge group, so its gate
# is not one of them.
REQUIRED_CHECKS = {"Fraktor CI Gate": ("main-pr-ci.yml", "gate"), "Lean Verify Gate": ("lean-verify.yml", "gate")}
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
PARENTS_CHECKED_JOBS = (("lean-verify.yml", "changes"), ("docs-ci.yml", "detect-doc-changes"))


def parents_step_script(workflow: str, job_id: str) -> str:
    job = load(workflow)["jobs"][job_id]
    return next(step["run"] for step in job["steps"] if step.get("name") == "Verify merge group parents")


def ci_ref_overrides(ci: dict) -> list[str]:
    return [
        job_id
        for job_id, job in ci["jobs"].items()
        for step in job.get("steps", [])
        if step.get("uses", "").startswith("actions/checkout@") and "ref" in step.get("with", {})
    ]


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

    def test_dispatchable_ci_uses_trigger_commit(self):
        ci = self.workflows["ci.yml"]
        self.assertIn("workflow_dispatch", ci["on"])
        self.assertEqual(ci_ref_overrides(ci), [])

    def test_dispatchable_ci_rejects_merge_group_checkout_ref(self):
        ci = self.workflows["ci.yml"]
        steps = ci["jobs"]["check"]["steps"]
        checkout = next(step for step in steps if step.get("uses", "").startswith("actions/checkout@"))
        checkout.setdefault("with", {})["ref"] = "${{ github.event.merge_group.head_sha || github.sha }}"
        self.assertEqual(ci_ref_overrides(ci), ["check"])

    def test_every_required_check_is_produced_on_the_merge_group_head(self):
        self.assertEqual(merge_group_gaps(self.workflows), [])

    def test_dropping_merge_group_from_main_pr_ci_is_caught(self):
        del self.workflows["main-pr-ci.yml"]["on"]["merge_group"]
        self.assertEqual(
            merge_group_gaps(self.workflows), ["Fraktor CI Gate: main-pr-ci.yml does not run on merge_group"]
        )

    def test_skipping_the_gate_on_merge_group_is_caught(self):
        self.workflows["lean-verify.yml"]["jobs"]["gate"]["if"] = "${{ github.event_name == 'pull_request' }}"
        self.assertEqual(merge_group_gaps(self.workflows), ["Lean Verify Gate: job gate is skipped on merge_group"])

    def test_quint_verify_runs_on_neither_a_pull_request_nor_a_merge_group(self):
        on = self.workflows["quint-verify.yml"]["on"]
        self.assertEqual(sorted(on), ["schedule", "workflow_dispatch"])

    def test_dropping_the_parents_check_from_lean_is_caught(self):
        for name in ("lean-verify.yml",):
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

            for name, job_id in (*PARENTS_CHECKED_JOBS, ("ci.yml", "docs-check")):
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
    "crates/actor/kernel/specs/interface/fsm_timing_contract.qnt",
    "docs/design/specs/bounded_mailbox.qnt",
    "crates/fraktor-actor/tests/actor_system_close_traces.json",
    "crates/actor/bundle/tests/actor_system_close_traces.json",
    "crates/fraktor-actor/tests/fixtures/test_actor_ref/handle_traces.json",
    "crates/actor/bundle/tests/fixtures/test_actor_ref/handle_traces.json",
    "crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/0x1756.txt",
    "tools/no-std-reentry-verify/tests/typed_pipe_to_self_deferred_traces.json",
    "tools/xtask/generate.py",
    "tools/xtask/tests/workflows.json",
    "scripts/quint-check-specs.sh",
    "scripts/quint_fixtures/death_watch.py",
    "scripts/bounded_death_watch_traces.py",
    "tools/xtask/draft-ready/generate.sh",
    "tools/xtask/draft-ready/tests/decisions.json",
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
    "crates/actor/bundle/src/lib.rs",
    "crates/fraktor-actor/tests/ask_test.rs",
    "crates/actor/bundle/tests/ask_test.rs",
    "crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/0x1756.txt.bak",
    "crates/actor/bundle/tests/fixtures/test_fsm_ref_decision/notes.txt",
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
    itf_mbt_ran: str = "true",
    quint_pr_checks_needed: str = "false",
    quint_pr_checks_ran: str = "",
    fast_gates: str = "success",
    merge_group_preflight: str = "success",
    merge_group_tests: str = "success",
) -> bool:
    env = {
        **os.environ,
        "CI_RESULT": ci,
        "CHECK_RESULT": check,
        "FAST_GATES_RESULT": fast_gates,
        "MERGE_GROUP_PREFLIGHT_RESULT": merge_group_preflight,
        "MERGE_GROUP_TESTS_RESULT": merge_group_tests,
        "EVENT": event,
        "FULL_CHECK": full_check,
        "QUINT_SPECS": specs,
        "QUINT_RAN": quint_ran,
        "ITF_MBT_RAN": itf_mbt_ran,
        "QUINT_PR_CHECKS_NEEDED": quint_pr_checks_needed,
        "QUINT_PR_CHECKS_RAN": quint_pr_checks_ran,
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

    def test_every_kind_of_quint_input_runs_every_part_in_a_merge_group(self):
        missed = [path for path in SPEC_INPUT_PATHS if parts("merge_group", "", [path]) != ALL_PARTS]
        self.assertEqual(missed, [])

    def test_a_pull_request_runs_only_the_mbt_part_whatever_it_changes(self):
        # The spec, fixture and mutant parts check the specs themselves and run hourly on main;
        # mbt replays the Rust code and gates every PR.
        for base_ref in ("main", "j5ik2o/stack"):
            for paths in ([], OTHER_PATHS, *([path] for path in SPEC_INPUT_PATHS)):
                with self.subTest(base_ref=base_ref, paths=paths[:1]):
                    self.assertEqual(parts("pull_request", base_ref, paths), ["mbt"])
        self.assertEqual(specs_output("pull_request", choose("pull_request", "main", SPEC_INPUT_PATHS)), "false")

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
        for event, base_ref in (("schedule", ""), ("push", ""), ("workflow_dispatch", "")):
            with self.subTest(event=event, base_ref=base_ref):
                self.assertEqual(parts(event, base_ref, []), ALL_PARTS)

    def test_the_mbt_part_keeps_the_job_id_the_replays_name(self):
        jobs = load("ci.yml")["jobs"]
        named = {json.loads(path.read_text(encoding="utf-8"))["job"] for path in (ROOT / "mbt-replays").glob("*.json")}
        self.assertEqual(sorted(named - set(jobs)), [])
        self.assertNotIn("mbt", SPEC_PARTS)

    def test_ci_quint_parts_has_no_pr_mbt_toggle_and_accepts_itf_cache_input(self):
        script = str(Path(__file__).resolve().parent / "ci_quint_parts.py")
        env = {k: v for k, v in os.environ.items() if k != "GITHUB_OUTPUT"}
        for event in ("schedule", "workflow_dispatch"):
            with self.subTest(event=event):
                res = subprocess.run(
                    [sys.executable, script, "--event", event],
                    cwd=ROOT,
                    env=env,
                    check=True,
                    capture_output=True,
                    text=True,
                )
                self.assertIn("specs=true", res.stdout.splitlines())
                self.assertNotIn("skip-mbt=", res.stdout)
        self.assertTrue(ci_quint_parts.touches_spec_inputs(["itf-cache/manifests/demo.json"]))

    def test_the_quint_matrix_comes_from_the_chosen_parts(self):
        workflow = load("ci.yml")
        quint = workflow["jobs"]["quint"]
        self.assertEqual(quint["needs"], "quint-parts")
        self.assertEqual(quint["strategy"]["matrix"]["include"], "${{ fromJSON(needs.quint-parts.outputs.matrix) }}")
        self.assertIn("needs.quint-parts.result == 'success'", quint["if"])
        self.assertIn("github.event_name != 'pull_request'", quint["if"])
        self.assertIn("github.event_name != 'pull_request'", workflow["jobs"]["quint-parts"]["if"])
        outputs = workflow["on"]["workflow_call"]["outputs"]
        self.assertNotIn("quint-specs", outputs)
        self.assertNotIn("quint-ran", outputs)
        self.assertIn("itf-mbt-ran", outputs)
        self.assertEqual(outputs["quint-pr-checks-needed"]["value"], "${{ jobs.pr-ci-jobs.outputs.quint-pr-checks }}")
        self.assertEqual(outputs["quint-pr-checks-ran"]["value"], "${{ jobs.quint-pr-checks.outputs.ran }}")
        env = load("main-pr-ci.yml")["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["ITF_MBT_RAN"], "${{ needs.ci.outputs.itf-mbt-ran }}")
        self.assertEqual(env["QUINT_PR_CHECKS_NEEDED"], "${{ needs.ci.outputs.quint-pr-checks-needed }}")
        self.assertEqual(env["QUINT_PR_CHECKS_RAN"], "${{ needs.ci.outputs.quint-pr-checks-ran }}")
        self.assertNotIn("PR_CI_QUINT_MBT_MODE", env)
        self.assertEqual(env["CI_RESULT"], "${{ needs.ci.result }}")

    def test_the_last_step_of_every_part_reports_that_it_ran(self):
        workflow = load("ci.yml")
        quint = workflow["jobs"]["quint"]
        last = quint["steps"][-1]
        self.assertEqual((last.get("id"), last.get("if")), ("ran", None))
        self.assertIn('echo "ran=true"', last["run"])
        for part in ("specs", "mbt", "fixtures"):
            self.assertEqual(steps_of_part(quint, part)[-1], last["name"], part)
        self.assertEqual(quint["outputs"]["ran"], "${{ steps.ran.outputs.ran }}")
        for job_name in ("itf-cache-verify", "quint-pr-checks"):
            job = workflow["jobs"][job_name]
            job_last = job["steps"][-1]
            self.assertEqual((job_last.get("id"), job_last.get("if")), ("ran", None), job_name)
            self.assertIn('echo "ran=true"', job_last["run"], job_name)
        self.assertEqual(workflow["jobs"]["quint-pr-checks"]["outputs"]["ran"], "${{ steps.ran.outputs.ran }}")
        outputs = workflow["on"]["workflow_call"]["outputs"]
        self.assertNotIn("quint-ran", outputs)
        self.assertEqual(outputs["quint-pr-checks-ran"]["value"], "${{ jobs.quint-pr-checks.outputs.ran }}")
        env = load("main-pr-ci.yml")["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["ITF_MBT_RAN"], "${{ needs.ci.outputs.itf-mbt-ran }}")
        self.assertEqual(env["QUINT_PR_CHECKS_RAN"], "${{ needs.ci.outputs.quint-pr-checks-ran }}")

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
        self.assertEqual({p: n for p, _, n in ci_quint_parts.PARTS if n > 1}, {"specs": 2, "mbt": 6, "fixtures": 3})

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
                ("specs 1/2", 35),
                ("specs 2/2", 35),
                ("mbt 1/6", 30),
                ("mbt 2/6", 30),
                ("mbt 3/6", 30),
                ("mbt 4/6", 30),
                ("mbt 5/6", 30),
                ("mbt 6/6", 30),
                ("fixtures 1/3", 40),
                ("fixtures 2/3", 40),
                ("fixtures 3/3", 40),
                ("mutants", 20),
            ],
        )
        for name in (
            "quint typecheck, test, and a short run",
            "MBT replays are selected",
            "Verify MBT trace evidence (#1982)",
            "quint run fixtures match the specs",
        ):
            step = next(step for step in job["steps"] if step.get("name") == name)
            self.assertEqual(
                step["env"], {"QUINT_SHARD": "${{ matrix.shard }}", "QUINT_SHARDS": "${{ matrix.shards }}"}, name
            )
        mbt = next(step for step in job["steps"] if step.get("name") == "quint-connect MBT")
        self.assertEqual(
            mbt["env"],
            {
                "FRAKTOR_MBT_MODE": "live",
                "QUINT_SHARD": "${{ matrix.shard }}",
                "QUINT_SHARDS": "${{ matrix.shards }}",
                "FRAKTOR_MBT_TRACE_EVIDENCE": "${{ runner.temp }}/mbt-trace-evidence.jsonl",
                "FRAKTOR_REPO_ROOT": "${{ github.workspace }}",
            },
        )
        fixtures = next(step for step in job["steps"] if step.get("name") == "quint run fixtures match the specs")
        self.assertEqual(fixtures["run"].strip(), "python3 scripts/quint_fixture_checks.py")
        xtask = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- replay-pool"
        self.assertEqual(mbt["run"].strip(), f'PATH="$PWD/node_modules/.bin:$PATH" {xtask}')
        mbt_check = next(step for step in job["steps"] if step.get("name") == "MBT replays are selected")
        self.assertEqual(mbt_check["run"].strip(), f"{xtask} --check-selection")
        evidence_check = next(step for step in job["steps"] if step.get("name") == "Verify MBT trace evidence (#1982)")
        self.assertIn("mbt-trace-evidence", evidence_check["run"])
        rust_caches = [
            step for step in job["steps"] if str(step.get("uses", "")).lower().startswith("swatinem/rust-cache@")
        ]
        self.assertEqual(len(rust_caches), 1)
        self.assertEqual(rust_caches[0]["if"], "${{ matrix.part == 'mbt' }}")
        self.assertEqual(rust_caches[0]["with"]["key"], "quint-mbt")
        self.assertEqual(rust_caches[0]["with"]["workspaces"], "tools/kernel-source-tests")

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

            def first_parent() -> str:
                return subprocess.run(
                    ["git", "rev-parse", "HEAD^1"], cwd=repo, check=True, capture_output=True, text=True
                ).stdout.strip()

            # A pull request runs only the mbt part, even when it changes a spec; the spec parts run hourly on main.
            self.assertIn("specs=false", run("--event", "pull_request", "--base-ref", "main"))
            self.assertIn("specs=true", run("--event", "merge_group", "--merge-group-base", first_parent()))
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
            self.assertIn("specs=true", run("--event", "merge_group", "--merge-group-base", first_parent()))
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

    def test_a_pr_passes_with_full_check_and_only_the_mbt_part(self):
        self.assertTrue(gate_passes(self.script, "pull_request", "false", full_check="true"))

    def test_a_pr_fails_when_itf_mbt_did_not_run(self):
        for bad in ("", "false", "skipped", "cache true, shards "):
            with self.subTest(itf_mbt_ran=bad):
                self.assertFalse(gate_passes(self.script, "pull_request", "false", full_check="true", itf_mbt_ran=bad))

    def test_a_pr_needs_the_cache_verification_and_every_shard_of_itf_mbt(self):
        # The gate job gives a result only when every shard passed (#3430).
        workflow = load("ci.yml")
        matrix = {"shard": "${{ fromJSON(needs.matrix-plan.outputs.itf-mbt-shards-json) }}"}
        self.assertEqual(workflow["jobs"]["itf-mbt"]["strategy"]["matrix"], matrix)
        gate = workflow["jobs"]["itf-mbt-gate"]
        self.assertEqual(gate["if"], "${{ !cancelled() && needs.itf-mbt.result == 'success' }}")
        self.assertEqual(gate["outputs"], {"result": "${{ steps.verdict.outputs.result }}"})
        cache_outputs = workflow["jobs"]["itf-cache-verify"]["outputs"]
        self.assertEqual(cache_outputs, {"ran": "${{ steps.ran.outputs.ran }}"})
        value = workflow["on"]["workflow_call"]["outputs"]["itf-mbt-ran"]["value"]
        for cache, joined in itertools.product(("true", ""), ("success", "")):
            jobs = {"itf-mbt-gate": {"outputs": {"result": joined}}, "itf-cache-verify": {"outputs": {"ran": cache}}}
            itf_mbt_ran = evaluate(value, {"jobs": jobs})
            with self.subTest(cache=cache, joined=joined, itf_mbt_ran=itf_mbt_ran):
                passed = gate_passes(
                    self.script, "pull_request", "false", full_check="true", itf_mbt_ran=str(itf_mbt_ran)
                )
                self.assertEqual(passed, (cache, joined) == ("true", "success"))
        # A merge group skips both jobs, so it reports the last value above, and the gate does not read it.
        self.assertTrue(gate_passes(self.script, "merge_group", "skipped", itf_mbt_ran=str(itf_mbt_ran)))

    def test_a_pr_fails_when_full_check_is_not_true(self):
        # Negative control 1 (#2043): #1778's gate allowed FULL_CHECK=false on pull_request;
        # the new gate rejects it.
        self.assertTrue(gate_passes(BEFORE_GATE_1778, "pull_request", "false", full_check="false"))
        for full_check in ("false", ""):
            with self.subTest(full_check=full_check):
                self.assertFalse(gate_passes(self.script, "pull_request", "false", full_check=full_check))

    def test_a_pr_fails_when_check_fails(self):
        self.assertFalse(gate_passes(self.script, "pull_request", "false", full_check="true", check="failure"))

    def test_a_merge_group_run_passes_with_two_stage_pipeline(self):
        self.assertTrue(
            gate_passes(
                self.script,
                "merge_group",
                "skipped",
                check="skipped",
                full_check="false",
                merge_group_preflight="success",
                merge_group_tests="success",
            )
        )

    def test_a_merge_group_fails_when_preflight_or_stage2_tests_missing_or_failed(self):
        for bad in ("failure", "cancelled", "skipped", ""):
            with self.subTest(preflight=bad):
                self.assertFalse(gate_passes(self.script, "merge_group", "skipped", merge_group_preflight=bad))
            with self.subTest(tests=bad):
                self.assertFalse(gate_passes(self.script, "merge_group", "skipped", merge_group_tests=bad))

    def test_unchanged_does_not_excuse_a_failed_run(self):
        # Negative control 3 (#2043, #2070): skipped secondary jobs yield CI_RESULT=success,
        # but a core job failure must still fail the gate.
        self.assertFalse(gate_passes(self.script, "merge_group", "unchanged", ci="failure"))
        self.assertFalse(gate_passes(self.script, "merge_group", "unchanged", merge_group_preflight="failure"))
        self.assertFalse(gate_passes(self.script, "merge_group", "unchanged", merge_group_tests="failure"))

    def test_a_failed_spec_part_fails_the_gate(self):
        self.assertFalse(gate_passes(self.script, "merge_group", "true", ci="failure", full_check="true"))

    def test_the_gate_before_let_a_merge_group_run_through_without_them(self):
        self.assertTrue(gate_passes(BEFORE_GATE, "merge_group", "false", full_check="false"))
        self.assertTrue(gate_passes(BEFORE_GATE, "merge_group", "", full_check=""))

    def test_pr_itf_mbt_gate_enforces_itf_mbt_ran_with_no_pr_quint_toggle(self):
        env = {
            **os.environ,
            "CI_RESULT": "success",
            "CHECK_RESULT": "success",
            "FAST_GATES_RESULT": "success",
            "EVENT": "pull_request",
            "FULL_CHECK": "true",
            "ITF_MBT_RAN": "true",
            "QUINT_PR_CHECKS_NEEDED": "false",
            "QUINT_PR_CHECKS_RAN": "",
            "GITHUB_STEP_SUMMARY": "",
        }
        res = subprocess.run(["bash", "-c", self.script], env=env, capture_output=True, text=True)
        self.assertEqual(res.returncode, 0, res.stderr)
        self.assertNotIn("PR_CI_QUINT_MBT_MODE", self.script)

        # Strictly enforces CI_RESULT, CHECK_RESULT, FAST_GATES_RESULT, FULL_CHECK, ITF_MBT_RAN.
        self.assertFalse(gate_passes(self.script, "pull_request", "false", ci="failure", itf_mbt_ran="true"))
        self.assertFalse(gate_passes(self.script, "pull_request", "false", check="failure", itf_mbt_ran="true"))
        self.assertFalse(gate_passes(self.script, "pull_request", "false", fast_gates="skipped", itf_mbt_ran="true"))
        self.assertFalse(gate_passes(self.script, "pull_request", "false", full_check="false", itf_mbt_ran="true"))
        self.assertFalse(gate_passes(self.script, "pull_request", "false", itf_mbt_ran=""))
        self.assertFalse(gate_passes(self.script, "pull_request", "false", itf_mbt_ran="false"))


# The pull_request check of the gate while the spec parts ran on PRs: it took true or false.
GATE_WITH_SPECS_ON_PRS = r"""if [[ "$QUINT_SPECS" != true && "$QUINT_SPECS" != false ]]; then
  exit 1
fi"""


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
        for ci, check in (("failure", "success"), ("success", "failure"), ("failure", "skipped")):
            with self.subTest(event="pull_request", ci=ci, check=check):
                self.assertFalse(gate_passes(self.script, "pull_request", "false", ci=ci, check=check))
        for ci, pre, tests in (
            ("failure", "success", "success"),
            ("success", "failure", "success"),
            ("success", "success", "failure"),
            ("success", "success", "skipped"),
        ):
            with self.subTest(event="merge_group", ci=ci, pre=pre, tests=tests):
                self.assertFalse(
                    gate_passes(
                        self.script, "merge_group", "skipped", ci=ci, merge_group_preflight=pre, merge_group_tests=tests
                    )
                )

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


CORE_CI_JOBS = ("check", "fast-gates", "fast-gates-aislop", "quint-parts", "quint")
PR_AND_PUSH_ONLY_CI_JOBS = ("no-std-reentry", "kernel-no-std", "id-allocator", "execution-host-link-check", "windows")
HEAVY_SELECTED_CI_JOBS = ("no-std-reentry", "kernel-no-std", "execution-host-link-check")
SELF_HOSTED_PR_JOBS = ("fast-gates", "fast-gates-aislop", "quint", "no-std-reentry", "kernel-no-std")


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


def shard_setup(job: dict) -> list[str]:
    """What the job provides for test shards: the root workspace's cache, nextest, makers and uv."""
    found = []
    for step in job["steps"]:
        uses = str(step.get("uses", "")).split("@")[0]
        run = str(step.get("run", ""))
        workspaces = str(step.get("with", {}).get("workspaces", ".")).split()
        if uses == "Swatinem/rust-cache" and "." in workspaces:
            found.append("root rust-cache")
        if uses == "./.github/actions/cargo-make":
            found.append("cargo-make")
        if uses == "astral-sh/setup-uv":
            found.append("setup-uv")
        if "ci-check-workflows-download" in run or "check-workflows --download" in run:
            found.append("nextest archive")
        if "install-nextest" in run:
            found.append("install-nextest")
    return found


class CheckOnlyJoinsTheShards(unittest.TestCase):
    """Every pull request waits for check after its last shard, so the job sets up only what it uses."""

    def setUp(self):
        self.jobs = load("ci.yml")["jobs"]

    def test_check_provides_nothing_that_only_a_shard_uses(self):
        self.assertEqual(shard_setup(self.jobs["check"]), ["cargo-make"])
        caches = [s["with"] for s in self.jobs["check"]["steps"] if "rust-cache@" in s.get("uses", "")]
        self.assertEqual([(cache["workspaces"], cache["cache-targets"]) for cache in caches], [("tools/xtask", False)])

    def test_check_tests_compiles_nothing_and_waits_for_no_shard(self):
        job = self.jobs["check-tests"]
        self.assertEqual(job["needs"], ["pr-ci-jobs", "schedule-gate"])
        self.assertEqual(shard_setup(job), [])
        self.assertEqual([step for step in job["steps"] if "cargo" in str(step)], [])

    def test_the_same_scan_finds_that_setup_in_the_shards(self):
        shard = ["root rust-cache", "cargo-make", "nextest archive", "install-nextest"]
        self.assertEqual(shard_setup(self.jobs["check-tests-workspace"]), shard)
        self.assertEqual(shard_setup(self.jobs["merge-group-tests"]), shard)

    def test_check_joins_and_verifies_the_evidence_of_every_shard_in_order(self):
        steps = self.jobs["check"]["steps"]
        xtask = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- "
        verified = [
            ("check-inventory", xtask + "check-inventory --merge-shards "),
            ("check-run", xtask + "check-run --merge-shards "),
            ("MBT replays are selected", "python3 scripts/mbt_test_selection.py --job check check --scope product"),
            ("Record tests evidence", xtask + "check-workflows --receipt tests"),
        ]
        names = [step.get("name") for step in steps]
        places = [names.index(name) for name, _ in verified]
        self.assertEqual(places, sorted(places))
        for place, (name, command) in zip(places, verified, strict=True):
            self.assertTrue(steps[place]["run"].startswith(command), name)
            self.assertNotIn("continue-on-error", steps[place], name)
        self.assertEqual(names[places[-1] + 1 :], ["Verify check evidence", "Publish verified completion"])
        self.assertEqual(steps[places[0] - 4]["run"], "makers ci-check-workflows-needs")
        artifacts = [s["with"] for s in steps[: places[0]] if s.get("uses", "").startswith("actions/download-artifact@")]
        self.assertEqual(
            [artifact.get("name", artifact.get("pattern")) for artifact in artifacts],
            ["check-tests-feature-lists", "check-tests-shard-*"],
        )


class HeavyPrCiAndLightMergeGroup(unittest.TestCase):
    """PRs run the full matrix (heavy Linux on fraktor-pr); a merge group runs the jobs its change selects (#576)."""

    def setUp(self):
        self.ci = load("ci.yml")
        self.main_pr_ci = load("main-pr-ci.yml")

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
                if event_name == "pull_request" and name in ("quint-parts", "quint"):
                    with self.subTest(event=event_name, base_ref=base_ref, job=name):
                        self.assertFalse(ci_job_runs(jobs, name, event_name, base_ref))
                    continue
                with self.subTest(event=event_name, base_ref=base_ref, job=name):
                    self.assertTrue(ci_job_runs(jobs, name, event_name, base_ref))
            for name in ("itf-mbt", "itf-cache-verify"):
                with self.subTest(event=event_name, base_ref=base_ref, job=name):
                    self.assertEqual(ci_job_runs(jobs, name, event_name, base_ref), event_name == "pull_request")

    def test_the_fast_gates_job_survives_the_skipped_pr_ci_jobs(self):
        # Negative control (#2477, #249): without `!cancelled()` the job is skipped
        # whenever pr-ci-jobs is skipped (workflow_dispatch and non-main push).
        jobs = self.ci["jobs"]
        for name in ("fast-gates", "fast-gates-aislop"):
            stripped = {**jobs, name: {**jobs[name], "if": jobs[name]["if"].replace("!cancelled() && ", "")}}
            self.assertNotEqual(stripped[name]["if"], jobs[name]["if"])
            for event_name, base_ref in (
                ("workflow_dispatch", ""),
                ("push", ""),
                ("pull_request", "main"),
                ("merge_group", ""),
            ):
                with self.subTest(job=name, event=event_name):
                    self.assertTrue(ci_job_runs(jobs, name, event_name, base_ref))
                    self.assertFalse(ci_job_runs(stripped, name, event_name, base_ref))

    def test_schedule_gate_runs_only_on_schedule_and_on_ubuntu_latest(self):
        for wf_name, job_id in (("ci.yml", "schedule-gate"), ("quint-verify.yml", "schedule-gate")):
            job = load(wf_name)["jobs"][job_id]
            self.assertEqual(job["runs-on"], "ubuntu-latest", wf_name)
            self.assertEqual(job["permissions"], {"actions": "read"}, wf_name)
            for event_name in ("pull_request", "merge_group", "workflow_dispatch"):
                ctx = {"github": {"event_name": event_name, "event": {}}, "inputs": {}}
                self.assertFalse(evaluate(job["if"], ctx), (wf_name, event_name))
        # Both crons of ci.yml ask the gate: the daily run takes the runners of pull requests too.
        for cron in ("17 3 * * *", "17 0,6,9,12,15,18,21 * * *"):
            ctx = {"github": {"event_name": "schedule", "event": {"schedule": cron}}}
            self.assertTrue(evaluate(self.ci["jobs"]["schedule-gate"]["if"], ctx), cron)

        def eval_if(expr: str, ctx: dict) -> bool:
            cond = str(expr)
            for call, value in STATUS_FUNCTIONS:
                cond = cond.replace(call, value)
            return bool(evaluate(cond, ctx))

        # The platform jobs of the daily run start whatever the gate says, and its other jobs only
        # when the gate found no waiting pull request.
        platform = ("windows", "id-allocator", "execution-host-link-check")
        for result, defer in (("success", "false"), ("success", "true"), ("failure", ""), ("skipped", "")):
            daily_ctx = {
                "github": {"event_name": "schedule", "event": {"schedule": "17 3 * * *"}},
                "inputs": {"jobs": "all", "hourly": False},
                "needs": {
                    "pr-ci-jobs": {"outputs": {"docs-only": "", "execution-host-link-check": ""}},
                    "schedule-gate": {"result": result, "outputs": {"defer": defer}},
                    "matrix-plan": {"result": "success"},
                },
            }
            for job_id in platform:
                self.assertTrue(eval_if(self.ci["jobs"][job_id]["if"], daily_ctx), (job_id, result, defer))
            for job_id in (
                "check-tests-workspace",
                "check-loom",
                "check-lints",
                "check-lints-build",
                "fast-gates",
                "quint-parts",
            ):
                ran = eval_if(self.ci["jobs"][job_id]["if"], daily_ctx)
                self.assertEqual(ran, (result, defer) == ("success", "false"), (job_id, result, defer))
        # 3-hour scheduled runs fail closed when schedule-gate fails (result == 'failure', defer == '').
        failed_ci_ctx = {
            "github": {"event_name": "schedule", "event": {"schedule": "17 0,6,9,12,15,18,21 * * *"}},
            "inputs": {"jobs": "all", "hourly": False},
            "needs": {
                "pr-ci-jobs": {"outputs": {"docs-only": "", "run-check-tools": "", "execution-host-link-check": ""}},
                "schedule-gate": {"result": "failure", "outputs": {"defer": ""}},
                "matrix-plan": {"result": "success"},
            },
        }
        for job_id in (
            "check-tests-workspace",
            "check-loom",
            "check-lints",
            "check-lints-build",
            "check-tools",
            "fast-gates",
            "fast-gates-aislop",
            "quint-parts",
        ):
            self.assertFalse(eval_if(self.ci["jobs"][job_id]["if"], failed_ci_ctx), job_id)
        quint_hourly_if = load("quint-verify.yml")["jobs"]["quint-verify-hourly"]["if"]
        for cron in ("37 */3 * * 0-5", "37 0,3,6,9,12,15,21 * * 6"):
            self.assertFalse(
                eval_if(
                    quint_hourly_if,
                    {
                        "github": {"event_name": "schedule", "event": {"schedule": cron}},
                        "inputs": {"spec": ""},
                        "needs": {"schedule-gate": {"result": "failure", "outputs": {"defer": ""}}},
                    },
                )
            )
            self.assertTrue(
                eval_if(
                    quint_hourly_if,
                    {
                        "github": {"event_name": "schedule", "event": {"schedule": cron}},
                        "inputs": {"spec": ""},
                        "needs": {"schedule-gate": {"result": "success", "outputs": {"defer": "false"}}},
                    },
                )
            )
        self.assertTrue(
            eval_if(
                quint_hourly_if,
                {
                    "github": {"event_name": "workflow_dispatch", "event": {}},
                    "inputs": {"spec": ""},
                    "needs": {"schedule-gate": {"result": "skipped", "outputs": {"defer": ""}}},
                },
            )
        )
        lean_changes = load("lean-verify.yml")["jobs"]["changes"]
        self.assertEqual(evaluate(lean_changes["runs-on"], ci_context("schedule")), "ubuntu-latest")
        self.assertEqual(lean_changes["permissions"], {"actions": "read", "contents": "read"})
        defer_step = next(s for s in lean_changes["steps"] if s.get("id") == "defer")
        self.assertEqual(defer_step["if"], "github.event_name == 'schedule'")

    def test_schedule_gate_counts_pull_requests_and_merge_groups_together(self):
        # One pull request run and one heavy run of main need more runners than the pool has, so one run is enough.
        main_ci = ".github/workflows/main-pr-ci.yml"
        for name in ("ci.yml", "quint-verify.yml"):
            (step,) = [step for step in load(name)["jobs"]["schedule-gate"]["steps"] if step.get("id") == "defer"]
            for queued_pr, queued_mq, running_pr, running_mq, defer in (
                (0, 0, 0, 0, False),
                (1, 0, 0, 0, True),
                (0, 1, 0, 0, True),
                (0, 0, 1, 0, True),
                (0, 0, 0, 1, True),
                (0, 0, 1, 1, True),
                (0, 0, 3, 0, True),
            ):
                counts = {
                    "event=pull_request&status=queued": queued_pr,
                    "event=merge_group&status=queued": queued_mq,
                    "event=pull_request&status=in_progress": running_pr,
                    "event=merge_group&status=in_progress": running_mq,
                }
                with self.subTest(workflow=name, counts=counts), tempfile.TemporaryDirectory() as tmp:
                    root = Path(tmp)
                    for query, count in counts.items():
                        # A run of another workflow never counts.
                        runs = [{"path": main_ci}] * count + [{"path": ".github/workflows/cla.yml"}]
                        (root / query).write_text(json.dumps({"workflow_runs": runs}))
                    gh = 'gh() { local q="${2#*\\?}"; jq -r "$4" "$MOCK/${q%&per_page=100}"; }\n'
                    env = {**os.environ, "MOCK": tmp, "GH_REPO": "o/r", "GITHUB_OUTPUT": f"{tmp}/out"}
                    subprocess.run(["bash", "-c", gh + step["run"]], env=env, check=True, capture_output=True)
                    self.assertEqual((root / "out").read_text(), f"defer={str(defer).lower()}\n")

    def test_the_fast_gates_result_is_the_last_step_wired_to_the_gate(self):
        for name, step in (("fast-gates", "gates"), ("fast-gates-aislop", "aislop")):
            with self.subTest(job=name):
                job = self.ci["jobs"][name]
                last = job["steps"][-1]
                self.assertEqual(last.get("id"), step)
                self.assertNotIn("if", last)
                self.assertNotIn("continue-on-error", last)
                self.assertEqual(job["outputs"]["last-step-result"], f"${{{{ steps.{step}.outcome }}}}")
        env = self.main_pr_ci["jobs"]["gate"]["steps"][0]["env"]
        self.assertEqual(env["FAST_GATES_RESULT"], "${{ needs.ci.outputs.fast-gates-result }}")

    def test_the_gate_needs_both_halves_of_the_fast_gates(self):
        # The output is empty when a job was skipped, and ci.result counts that as a pass.
        value = self.ci["on"]["workflow_call"]["outputs"]["fast-gates-result"]["value"]
        script = gate_script(self.main_pr_ci)
        for gates in ("success", "failure", "cancelled", "skipped", ""):
            for aislop in ("success", "failure", "cancelled", "skipped", ""):
                jobs = {
                    "fast-gates": {"outputs": {"last-step-result": gates}},
                    "fast-gates-aislop": {"outputs": {"last-step-result": aislop}},
                }
                result = evaluate(value, {"jobs": jobs})
                with self.subTest(gates=gates, aislop=aislop, result=result):
                    passed = gates == aislop == "success"
                    self.assertEqual(result == "success", passed)
                    for event, specs in (("pull_request", "false"), ("merge_group", "true")):
                        self.assertEqual(gate_passes(script, event, specs, fast_gates=result), passed)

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
                pr_labels, labels = (ARM64_PR_LABELS, ARM64_LABELS) if arm64 else (COMMON_PR_LABELS, MQ_LABELS)
                matrix = {"matrix": {"part": row}}
                self.assertEqual(evaluate(runs_on, {**same_pr, **matrix}), pr_labels, (name, row))
                self.assertEqual(evaluate(runs_on, {**fork_pr, **matrix}), "ubuntu-latest", (name, row))
                self.assertEqual(evaluate(runs_on, {**deleted_fork_pr, **matrix}), "ubuntu-latest", (name, row))
                self.assertEqual(evaluate(runs_on, {**ci_context("push"), **matrix}), "ubuntu-latest", (name, row))
                self.assertEqual(evaluate(runs_on, {**ci_context("merge_group"), **matrix}), labels, (name, row))

        # execution-host-link-check runs on macos-15-intel only (#2187; Linux runs in kernel-no-std).
        self.assertEqual(self.ci["jobs"]["execution-host-link-check"]["runs-on"], "macos-15-intel")

        # Negative control: stripping the head.repo guard leaks self-hosted to fork PRs.
        unguarded = self.ci["jobs"]["no-std-reentry"]["runs-on"].replace(
            "&& github.event.pull_request.head.repo.full_name == github.repository", ""
        )
        self.assertEqual(evaluate(unguarded, fork_pr), COMMON_PR_LABELS)

    def test_wasm_browser_runtime_runs_chrome_on_ubuntu_latest_only(self):
        jobs = self.ci["jobs"]
        no_std_uses = [step.get("uses", "") for step in jobs["no-std-reentry"]["steps"]]
        self.assertFalse(any(u.startswith("browser-actions/setup-chrome@") for u in no_std_uses))

        browser = jobs["wasm-browser-runtime"]
        self.assertEqual(browser["runs-on"], "ubuntu-latest")
        self.assertEqual(browser["needs"], "no-std-reentry")
        self.assertTrue(
            any(step.get("uses", "").startswith("browser-actions/setup-chrome@") for step in browser["steps"])
        )
        self.assertTrue(
            any("tools/wasm-browser-prototype/verify.sh" in step.get("run", "") for step in browser["steps"])
        )

        for event_name, base_ref, jobs_input in (
            ("pull_request", "main", "all"),
            ("schedule", "", "all"),
            ("workflow_dispatch", "", "all"),
            ("workflow_dispatch", "", "no-std-reentry"),
        ):
            with self.subTest(runs=(event_name, jobs_input)):
                self.assertTrue(ci_job_runs(jobs, "wasm-browser-runtime", event_name, base_ref, jobs_input))

        for event_name, jobs_input in (("merge_group", "all"), ("workflow_dispatch", "check")):
            with self.subTest(skipped=(event_name, jobs_input)):
                self.assertFalse(ci_job_runs(jobs, "wasm-browser-runtime", event_name, "main", jobs_input))

        self.assertNotIn("wasm-browser-runtime", started_jobs(self.ci, run_context("pull_request", draft=True)))
        self.assertEqual(
            started_jobs(self.ci, run_context("pull_request", draft=False))["wasm-browser-runtime"], ["ubuntu-latest"]
        )
        cond = browser["if"].replace("!cancelled()", "true")
        for upstream_result in ("skipped", "failure"):
            with self.subTest(upstream_result=upstream_result):
                ctx = {
                    "github": {"event_name": "pull_request", "event": {"pull_request": {"draft": False}}},
                    "inputs": {"jobs": "all"},
                    "needs": {"no-std-reentry": {"result": upstream_result}},
                }
                self.assertFalse(evaluate(cond, ctx))

    def test_pr_hosted_platform_checks_mode_toggle_scopes_only_to_four_jobs_on_pull_request(self):
        hosted_jobs = ("execution-host-link-check", "windows", "wasm-browser-runtime", "id-allocator")
        core_jobs = (
            "check",
            "check-tests",
            "check-loom",
            "check-lints",
            "check-lints-build",
            "fast-gates",
            "fast-gates-aislop",
            "kernel-no-std",
            "no-std-reentry",
        )
        jobs = self.ci["jobs"]

        def job_runs(
            job_id: str,
            event: str,
            mode: str | None,
            *,
            schedule: str = "",
            jobs_input: str = "all",
            draft: bool = False,
        ) -> bool:
            cond = jobs[job_id]["if"].replace("!cancelled()", "true")
            ctx = {
                "github": {"event_name": event, "event": {"schedule": schedule, "pull_request": {"draft": draft}}},
                "inputs": {"jobs": jobs_input, "hourly": False},
                "needs": {
                    "pr-ci-jobs": {
                        "outputs": {
                            "docs-only": "false",
                            "execution-host-link-check": "true",
                            "kernel-no-std": "true",
                            "no-std-reentry": "true",
                        }
                    },
                    "no-std-reentry": {"result": "success"},
                    "schedule-gate": {"result": "success", "outputs": {"defer": "false"}},
                    "matrix-plan": {"result": "success"},
                    "check-tests-workspace": {"result": "success"},
                    "check-loom": {"result": "success"},
                },
                "vars": {} if mode is None else {"PR_CI_HOSTED_PLATFORM_CHECKS_MODE": mode},
            }
            return bool(evaluate(cond, ctx))

        # Positive control: 'off' on pull_request skips all 4 hosted platform jobs and NONE of the core jobs.
        for job_id in hosted_jobs:
            with self.subTest(off_skips=job_id):
                self.assertFalse(job_runs(job_id, "pull_request", "off"))
        for job_id in core_jobs:
            with self.subTest(off_keeps_core=job_id):
                self.assertNotIn("PR_CI_HOSTED_PLATFORM_CHECKS_MODE", str(jobs[job_id].get("if", "")))
                self.assertTrue(job_runs(job_id, "pull_request", "off"))

        # Fail-closed: default/unset, empty, 'on', and invalid values run all 4 hosted platform jobs normally.
        for mode in (None, "", "on", "false", "0", "yes"):
            for job_id in hosted_jobs:
                with self.subTest(default_on=(job_id, mode)):
                    self.assertTrue(job_runs(job_id, "pull_request", mode))

        # Strict event scoping: daily schedule (17 3 * * *) and workflow_dispatch run all 4 even when mode='off'.
        for job_id in hosted_jobs:
            with self.subTest(daily_schedule=job_id):
                self.assertTrue(job_runs(job_id, "schedule", "off", schedule="17 3 * * *"))
            with self.subTest(dispatch_all=job_id):
                self.assertTrue(job_runs(job_id, "workflow_dispatch", "off", jobs_input="all"))
            with self.subTest(merge_group=job_id):
                self.assertFalse(job_runs(job_id, "merge_group", "off"))
                self.assertFalse(job_runs(job_id, "merge_group", None))

        # Fraktor CI Gate emits a visible ::warning:: when PR_CI_HOSTED_PLATFORM_CHECKS_MODE=off on pull_request
        # (Ready and Draft), and stays silent on unset/on/typos/merge_group while relaxing no core checks.
        gate = gate_script(load("main-pr-ci.yml"))
        for draft, check, full_check, itf_mbt_ran in (
            ("false", "success", "true", "true"),
            ("true", "skipped", "false", ""),
        ):
            env = {
                **os.environ,
                "CI_RESULT": "success",
                "CHECK_RESULT": check,
                "FAST_GATES_RESULT": "success",
                "EVENT": "pull_request",
                "DRAFT": draft,
                "ATTEMPT": "1",
                "DOCS_ONLY": "false",
                "FULL_CHECK": full_check,
                "ITF_MBT_RAN": itf_mbt_ran,
                "QUINT_PR_CHECKS_NEEDED": "false",
                "QUINT_PR_CHECKS_RAN": "",
                "PR_CI_HOSTED_PLATFORM_CHECKS_MODE": "off",
                "GITHUB_STEP_SUMMARY": "",
            }
            res = subprocess.run(["bash", "-c", gate], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, (draft, res.stderr))
            self.assertIn("::warning::PR_CI_HOSTED_PLATFORM_CHECKS_MODE=off:", res.stdout, draft)

        for mode in ("", "on", "OFF", "false", "0"):
            env = {
                **os.environ,
                "CI_RESULT": "success",
                "CHECK_RESULT": "success",
                "FAST_GATES_RESULT": "success",
                "EVENT": "pull_request",
                "DRAFT": "false",
                "ATTEMPT": "1",
                "DOCS_ONLY": "false",
                "FULL_CHECK": "true",
                "ITF_MBT_RAN": "true",
                "QUINT_PR_CHECKS_NEEDED": "false",
                "QUINT_PR_CHECKS_RAN": "",
                "PR_CI_HOSTED_PLATFORM_CHECKS_MODE": mode,
                "GITHUB_STEP_SUMMARY": "",
            }
            res = subprocess.run(["bash", "-c", gate], env=env, capture_output=True, text=True)
            self.assertEqual(res.returncode, 0, (mode, res.stderr))
            self.assertNotIn("PR_CI_HOSTED_PLATFORM_CHECKS_MODE=off", res.stdout, mode)

        # Negative control: PR_CI_HOSTED_PLATFORM_CHECKS_MODE=off never relaxes ITF_MBT_RAN or core checks.
        env_no_quint = {
            **os.environ,
            "CI_RESULT": "success",
            "CHECK_RESULT": "success",
            "FAST_GATES_RESULT": "success",
            "EVENT": "pull_request",
            "DRAFT": "false",
            "ATTEMPT": "1",
            "DOCS_ONLY": "false",
            "FULL_CHECK": "true",
            "ITF_MBT_RAN": "",
            "QUINT_PR_CHECKS_NEEDED": "false",
            "QUINT_PR_CHECKS_RAN": "",
            "PR_CI_HOSTED_PLATFORM_CHECKS_MODE": "off",
            "GITHUB_STEP_SUMMARY": "",
        }
        self.assertEqual(subprocess.run(["bash", "-c", gate], env=env_no_quint, capture_output=True).returncode, 1)


class QuintNetReport(unittest.TestCase):
    """The push net workflow triggers and permissions (#1786, #2117)."""

    def test_the_net_runs_after_the_hourly_run_of_ci(self):
        workflow = load("quint-net.yml")
        self.assertEqual(
            workflow["on"]["workflow_run"],
            {
                "workflows": [
                    "CI",
                    "Main Smoke",
                    "Quint Verify",
                    "Docs deploy",
                    "Ignored tests",
                    "Fuzz",
                    "Linux line coverage",
                    "Lean Verify",
                    "Requirements trace daily",
                    "Spec port gaps",
                    "SonarQube Cloud",
                    "Actor Compare Benchmarks",
                    "Stream Compare Benchmarks",
                    "Security",
                    "CodeQL",
                    "Scorecard",
                    "Line count",
                ],
                "types": ["completed"],
                "branches": ["main"],
            },
        )
        job = workflow["jobs"]["report"]
        cases = (
            ("schedule", "main", "failure", True),
            ("schedule", "main", "cancelled", True),
            ("schedule", "main", "timed_out", True),
            ("schedule", "main", "success", False),
            ("schedule", "main", "skipped", False),
            ("schedule", "other", "cancelled", False),
            ("push", "main", "failure", True),
            ("push", "main", "cancelled", True),
            ("push", "main", "success", False),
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
        self.assertIn("xtask -- quint-net publish", job["steps"][-1]["run"])
        self.assertNotIn("python3", (WORKFLOWS / "quint-net.yml").read_text(encoding="utf-8"))
        self.assertIn(
            "/attempts/{attempt}/jobs", (ROOT / "tools/xtask/xtask/src/quint_net/client.rs").read_text(encoding="utf-8")
        )
        self.assertNotIn(
            "issues", {k for k, v in load("ci.yml")["jobs"].get("quint", {}).get("permissions", {}).items()}
        )

    def test_the_sweep_follows_the_schedule_and_green_runs_that_no_push_started(self):
        workflow = load("quint-net.yml")
        report, sweep = workflow["jobs"]["report"], workflow["jobs"]["sweep"]
        self.assertTrue(evaluate(sweep["if"], {"github": {"event_name": "schedule", "event": {}}}))
        cases = (
            ("schedule", "main", "success", True),
            ("workflow_dispatch", "main", "success", True),
            ("push", "main", "success", False),
            ("pull_request", "main", "success", False),
            ("schedule", "topic", "success", False),
            ("schedule", "main", "failure", False),
            ("schedule", "main", "cancelled", False),
            ("schedule", "main", "skipped", False),
        )
        for event, branch, conclusion, runs in cases:
            with self.subTest(event=event, branch=branch, conclusion=conclusion):
                run = {"event": event, "head_branch": branch, "conclusion": conclusion}
                context = {"github": {"event_name": "workflow_run", "event": {"workflow_run": run}}}
                self.assertEqual(evaluate(sweep["if"], context), runs)
        for key in ("permissions", "concurrency", "runs-on"):
            self.assertEqual(sweep[key], report[key])
        self.assertTrue(sweep["steps"][-1]["run"].endswith("quint-net sweep"))
        for name, job in workflow["jobs"].items():
            self.assertEqual(job["permissions"]["actions"], "read", name)

    def test_a_person_can_only_rehearse_on_any_branch(self):
        workflow = load("quint-net.yml")
        self.assertFalse(workflow["on"]["workflow_dispatch"]["inputs"]["run_url"]["required"])
        jobs = workflow["jobs"]
        for ref in ("refs/heads/main", "refs/heads/topic"):
            for actor, started in (("someone", {"rehearse"}), ("github-actions[bot]", {"watch"})):
                if ref != "refs/heads/main" and actor != "someone":
                    started = set()
                github = {"event_name": "workflow_dispatch", "ref": ref, "actor": actor, "event": {}}
                with self.subTest(ref=ref, actor=actor):
                    runs = {name for name, job in jobs.items() if "needs" not in job}
                    self.assertEqual({name for name in runs if evaluate(jobs[name]["if"], {"github": github})}, started)
        self.assertEqual(set(jobs["rehearse"]["permissions"].values()), {"read"})

    def test_the_net_also_reports_a_manual_run_on_main(self):
        # Until the schedules on main fire again (#1349), Marshal starts the runs by workflow_dispatch.
        workflow = load("quint-net.yml")
        report, dispatched = workflow["jobs"]["report"], workflow["jobs"]["report-dispatched"]
        cases = (
            ("workflow_dispatch", "main", "failure", True),
            ("workflow_dispatch", "main", "cancelled", True),
            ("workflow_dispatch", "main", "success", False),
            ("workflow_dispatch", "topic", "failure", False),
            ("schedule", "main", "failure", False),
            ("pull_request", "main", "failure", False),
        )
        for event, branch, conclusion, runs in cases:
            with self.subTest(event=event, branch=branch, conclusion=conclusion):
                run = {"event": event, "head_branch": branch, "conclusion": conclusion}
                self.assertEqual(evaluate(dispatched["if"], {"github": {"event": {"workflow_run": run}}}), runs)
        for key in ("permissions", "concurrency", "runs-on", "steps"):
            with self.subTest(key=key):
                if key == "steps":
                    self.assertEqual(dispatched[key][-1]["run"], report[key][-1]["run"])
                    self.assertEqual(dispatched[key][-1]["env"], report[key][-1]["env"])
                else:
                    self.assertEqual(dispatched[key], report[key])


ARM64_LABELS = ["self-hosted", "linux", "ARM64", "fraktor"]
ARM64_PR_LABELS = ["self-hosted", "linux", "ARM64", "fraktor", "fraktor-pr"]
COMMON_LABELS = ["self-hosted", "linux", "fraktor"]
MQ_LABELS = ["self-hosted", "linux", "fraktor-mq"]
COMMON_PR_LABELS = ["self-hosted", "linux", "fraktor", "fraktor-pr"]
LIGHT_LABELS = ["self-hosted", "linux", "X64", "fraktor-light"]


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
            "sha": f"{run_id:040x}",
            "repository": "fraktor-io/fraktor-rs",
            "event": {"pull_request": pr, "merge_group": {"head_sha": "abc"}},
        }
    }


def ci_group(workflow: dict, context: dict) -> object:
    concurrency = workflow.get("concurrency")
    return evaluate(concurrency["group"], context) if concurrency else None


def runs_share_a_group(workflow: dict, event: str) -> bool:
    """Two runs of one event share a group, so GitHub replaces the pending one (#1217)."""
    first, second = ci_group(workflow, ci_context(event, 1)), ci_group(workflow, ci_context(event, 2))
    return first is not None and first == second


class MainRunsAreNeverReplaced(unittest.TestCase):
    """ci.yml runs hourly on main and main-smoke.yml on each push; no run of either replaces another (#1217)."""

    def setUp(self):
        self.ci = load("ci.yml")
        self.smoke = load("main-smoke.yml")

    def test_every_ci_run_has_a_group_of_its_own(self):
        for event in ("schedule", "pull_request", "merge_group", "workflow_dispatch"):
            self.assertFalse(runs_share_a_group(self.ci, event), event)
        self.assertFalse(self.ci["concurrency"]["cancel-in-progress"])

    def test_lean_verify_proves_main_hourly_and_never_on_a_push(self):
        on = load("lean-verify.yml")["on"]
        self.assertNotIn("push", on)
        self.assertEqual(on["schedule"], [{"cron": "57 */3 * * *"}])

    def test_each_push_smoke_job_runs_on_the_fraktor_pr_pool(self):
        for name, job in self.smoke["jobs"].items():
            self.assertEqual(job["runs-on"], COMMON_PR_LABELS, name)

    def test_each_push_smoke_run_has_the_group_of_its_commit(self):
        self.assertFalse(runs_share_a_group(self.smoke, "push"))
        self.assertEqual(ci_group(self.smoke, ci_context("push", 1)), "main-smoke-" + f"{1:040x}")
        self.assertFalse(self.smoke["concurrency"]["cancel-in-progress"])

    def test_before_the_hourly_runs_shared_a_group(self):
        before = {"concurrency": {"group": "${{ github.event_name == 'schedule' && 'ci-main' || github.run_id }}"}}
        self.assertTrue(runs_share_a_group(before, "schedule"))

    def test_called_and_other_runs_never_share_a_group(self):
        caller = load("main-pr-ci.yml")
        for event in ("pull_request", "merge_group", "workflow_dispatch"):
            first = ci_group(self.ci, ci_context(event, 1))
            self.assertNotEqual(first, ci_group(self.ci, ci_context("schedule", 2)), event)
            self.assertNotEqual(first, evaluate(caller["concurrency"]["group"], ci_context(event, 1)), event)
        rerun = ci_group(self.ci, ci_context("merge_group", 1, attempt=2))
        self.assertNotEqual(rerun, ci_group(self.ci, ci_context("merge_group", 1)))


class WorkflowTokenPermissions(unittest.TestCase):
    def test_main_pr_ci_grants_only_the_reads_used_by_ci_and_the_gate(self):
        workflow = load("main-pr-ci.yml")
        self.assertEqual(workflow["permissions"], {})
        jobs = workflow["jobs"]
        self.assertEqual(
            jobs["ci"]["permissions"],
            {"actions": "read", "contents": "read", "issues": "read", "pull-requests": "read"},
        )
        self.assertEqual(jobs["gate"]["permissions"], {"pull-requests": "read"})

    def test_only_spec_port_gaps_publish_can_write_the_refresh_branch(self):
        workflow = load("spec-port-gaps.yml")
        self.assertEqual(workflow["permissions"], {"contents": "read"})
        overrides = {name: job["permissions"] for name, job in workflow["jobs"].items() if "permissions" in job}
        self.assertEqual(overrides, {"publish": {"contents": "write"}})


class MergeGroupRunners(unittest.TestCase):
    def test_the_quint_gate_uses_ubuntu_latest_unconditionally(self):
        # Quint Verify has no merge group, so its gate never holds up the merge queue (#3396).
        workflow = load("quint-verify.yml")
        self.assertNotIn("merge_group", workflow["on"])
        self.assertEqual(workflow["jobs"]["gate"]["runs-on"], "ubuntu-latest")

    def test_no_job_that_ci_success_waits_for_takes_a_hosted_runner_in_a_merge_group(self):
        # A hosted job can wait behind every other workflow of the account (#3396).
        merge_group = ci_context("merge_group")
        other_events = ("github.event_name == 'pull_request' ", "github.event_name == 'schedule' ")
        seen = set()
        for name in ("main-pr-ci.yml", "lean-verify.yml", "pr-readiness-tests.yml"):
            for job, body in load(name)["jobs"].items():
                # ci.yml runs under a `uses` job, and these conditions leave merge groups out.
                if "uses" in body or body.get("if", "").startswith(other_events):
                    continue
                with self.subTest(workflow=name, job=job):
                    self.assertIn("self-hosted", evaluate(body["runs-on"], merge_group))
                seen.add((name, job))
        self.assertLessEqual(
            {
                ("main-pr-ci.yml", "gate"),
                ("lean-verify.yml", "changes"),
                ("lean-verify.yml", "verify"),
                ("lean-verify.yml", "gate"),
                ("pr-readiness-tests.yml", "readiness-tests"),
            },
            seen,
        )

    def test_the_scheduled_fuzz_run_leaves_hosted_runners_free(self):
        # Eight targets at once took 8 of the 20 hosted jobs of the Free plan (#3396).
        self.assertEqual(load("fuzz.yml")["jobs"]["fuzz"]["strategy"]["max-parallel"], 2)

    def test_the_readiness_tests_bring_node_to_the_light_pool(self):
        steps = load("pr-readiness-tests.yml")["jobs"]["readiness-tests"]["steps"]
        node = [i for i, step in enumerate(steps) if str(step.get("uses", "")).startswith("actions/setup-node@")]
        npm = [i for i, step in enumerate(steps) if step.get("run") == "npm ci"]
        self.assertEqual((len(node), len(npm)), (1, 1))
        self.assertLess(node[0], npm[0])

    def test_light_jobs_take_the_light_pool_only_for_trusted_runs(self):
        merge_group, ready = ci_context("merge_group"), ci_context("pull_request")
        draft, fork = ci_context("pull_request"), ci_context("pull_request", head_repo="fork/fraktor-rs")
        draft["github"]["event"]["pull_request"]["draft"] = True
        hosted = (
            draft,
            fork,
            ci_context("pull_request", head_repo=None),
            ci_context("push"),
            ci_context("workflow_dispatch"),
        )
        for name, job, ready_labels in (
            ("ci.yml", "pr-ci-jobs", LIGHT_LABELS),
            ("main-pr-ci.yml", "gate", LIGHT_LABELS),
            ("docs-ci.yml", "detect-doc-changes", "ubuntu-latest"),
            ("docs-ci.yml", "docs-hygiene", "ubuntu-latest"),
            ("docs-ci.yml", "gate", "ubuntu-latest"),
            ("lean-verify.yml", "changes", "ubuntu-latest"),
            ("lean-verify.yml", "gate", "ubuntu-latest"),
            ("pr-readiness-tests.yml", "readiness-tests", "ubuntu-latest"),
        ):
            with self.subTest(workflow=name, job=job):
                runs_on = load(name)["jobs"][job]["runs-on"]
                self.assertEqual(evaluate(runs_on, merge_group), LIGHT_LABELS)
                self.assertEqual(evaluate(runs_on, ready), ready_labels)
                for context in hosted:
                    self.assertEqual(evaluate(runs_on, context), "ubuntu-latest", context)

    def test_a_light_job_without_the_fork_guard_is_caught(self):
        guard = "&& github.event.pull_request.head.repo.full_name == github.repository"
        runs_on = load("ci.yml")["jobs"]["pr-ci-jobs"]["runs-on"]
        self.assertIn(guard, runs_on)
        fork = ci_context("pull_request", head_repo="fork/fraktor-rs")
        self.assertEqual(evaluate(runs_on.replace(guard, ""), fork), LIGHT_LABELS)

    def test_a_gate_on_the_merge_queue_pool_is_caught(self):
        pre_853_gate = load("quint-verify.yml")["jobs"]["quint-verify-pr"]["runs-on"]
        self.assertEqual(evaluate(pre_853_gate, ci_context("merge_group")), MQ_LABELS)

    def test_quint_parts_uses_ubuntu_latest_on_every_event(self):
        self.assertEqual(load("ci.yml")["jobs"]["quint-parts"]["runs-on"], "ubuntu-latest")

    def test_a_manual_run_takes_the_common_pool_only_when_asked(self):
        ci = load("ci.yml")
        self.assertEqual(ci["on"]["workflow_dispatch"]["inputs"]["runner"]["default"], "ubuntu-latest")
        for job, part in (("quint", "specs"), ("quint", "mbt")):
            runs_on = ci["jobs"][job]["runs-on"]
            matrix = {"matrix": {"part": part}}
            for runner, expected in (("fraktor", COMMON_LABELS), ("ubuntu-latest", "ubuntu-latest")):
                context = {**ci_context("workflow_dispatch"), "inputs": {"runner": runner}, **matrix}
                self.assertEqual(evaluate(runs_on, context), expected, (job, part, runner))
            for event, expected in (
                ("push", "ubuntu-latest"),
                ("merge_group", MQ_LABELS),
                ("pull_request", COMMON_PR_LABELS),
            ):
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
    ("ci.yml", "fast-gates", ""): (
        INDEPENDENT,
        "the python tests support ARM64 and X64 (#845)",
    ),
    ("ci.yml", "fast-gates-aislop", ""): (
        INDEPENDENT,
        "pinned cargo-deny, quint, and check:aislop support ARM64 and X64 (#845)",
    ),
    ("ci.yml", "quint", "specs"): (INDEPENDENT, QUINT),
    ("ci.yml", "quint", "fixtures"): (INDEPENDENT, QUINT),
    ("ci.yml", "quint", "mutants"): (INDEPENDENT, QUINT),
    ("ci.yml", "quint", "mbt"): (INDEPENDENT, "quint-evaluator and rust-cache isolate ARM64 and X64 (#845)"),
    ("ci.yml", "no-std-reentry", ""): (
        INDEPENDENT,
        "Rust no_std/std tests and thumbv7em check support ARM64 and X64 (#845)",
    ),
    ("ci.yml", "kernel-no-std", ""): (
        INDEPENDENT,
        "kernel-source-tests, Linux link checks, and llvm-tools coverage run on both ARM64 and X64 (#845, #2187)",
    ),
    ("quint-verify.yml", "quint-verify-pr", ""): (INDEPENDENT, APALACHE),
    ("quint-verify.yml", "quint-verify-full-changed", ""): (INDEPENDENT, APALACHE),
    ("quint-verify.yml", "quint-verify-full", ""): (INDEPENDENT, APALACHE),
    ("main-smoke.yml", "build", ""): (
        INDEPENDENT,
        "the workspace test build runs on ARM64 and X64 (#845, #1217, #1344)",
    ),
    ("main-smoke.yml", "fast-gates", ""): (
        INDEPENDENT,
        "the fast-gates steps of ci.yml, which run on both pools (#845, #1217)",
    ),
    ("main-smoke.yml", "fast-gates-aislop", ""): (
        INDEPENDENT,
        "the fast-gates-aislop steps of ci.yml, which run on both pools (#845, #1217)",
    ),
    ("lean-verify.yml", "verify", ""): (
        INDEPENDENT,
        "fraktor-lean pool supports ARM64 and X64 with runner.arch-keyed caches (#845)",
    ),
}

# The matrix rows whose value runs-on reads; quint's matrix is built by ci_quint_parts.
RUNNER_ROWS = {("ci.yml", "quint"): ("part", [part for part, _, _ in ci_quint_parts.PARTS])}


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
                    if labels == LIGHT_LABELS and not event.startswith("fork"):
                        continue  # X64 alone; `xtask check-workflows` lists these jobs (#3094).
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
                    if event == "merge_group" and "fraktor-mq" not in labels:
                        gaps.append(f"{name}: missing fraktor-mq")
                    if event != "merge_group" and "fraktor-mq" in labels:
                        gaps.append(f"{name}: unexpected fraktor-mq")
                    pool_event = event in ("pull_request", "merge_group") and "fraktor" in labels
                    if pool_event and ("fraktor-pr" in labels) != (event == "pull_request"):
                        gaps.append(f"{name}: fraktor-pr must be asked for on pull_request only")
    unseen = SELF_HOSTED_RUNNERS.keys() - seen
    gaps += [f"{' '.join(key)}: listed in SELF_HOSTED_RUNNERS but never self-hosted" for key in sorted(unseen)]
    return gaps


class SelfHostedJobsPickAnArchitecture(unittest.TestCase):
    def setUp(self):
        self.workflows = all_workflows()

    def test_shared_merge_group_runner_is_caught(self):
        job = self.workflows["ci.yml"]["jobs"]["no-std-reentry"]
        job["runs-on"] = job["runs-on"].replace('"fraktor-mq"', '"fraktor"')
        self.assertIn("ci.yml no-std-reentry on merge_group: missing fraktor-mq", runner_label_gaps(self.workflows))

    def test_queue_label_outside_merge_group_is_caught(self):
        job = self.workflows["quint-verify.yml"]["jobs"]["quint-verify-full"]
        job["runs-on"] = job["runs-on"].replace('"fraktor"', '"fraktor-mq"')
        gaps = runner_label_gaps(self.workflows)
        for event in ("pull_request", "push", "schedule", "workflow_dispatch"):
            self.assertIn(f"quint-verify.yml quint-verify-full on {event}: unexpected fraktor-mq", gaps)

    def test_independent_jobs_take_their_event_pool(self):
        for (workflow, job_id, row), (side, _) in SELF_HOSTED_RUNNERS.items():
            runs_on = self.workflows[workflow]["jobs"][job_id]["runs-on"]
            if side != INDEPENDENT or not isinstance(runs_on, str):
                continue
            key = RUNNER_ROWS[(workflow, job_id)][0] if (workflow, job_id) in RUNNER_ROWS else None
            matrix = {key: row} if key else {}
            expected_pr = LEAN_LABELS if workflow == "lean-verify.yml" else COMMON_PR_LABELS
            with self.subTest(workflow=workflow, job=job_id, row=row):
                self.assertEqual(evaluate(runs_on, {**ci_context("merge_group"), "matrix": matrix}), MQ_LABELS)
                pr = {**ci_context("pull_request"), "matrix": matrix}
                self.assertEqual(evaluate(runs_on, pr), expected_pr)

    def test_every_quint_part_picks_a_side(self):
        parts = {row for workflow, job_id, row in SELF_HOSTED_RUNNERS if job_id == "quint"}
        self.assertEqual(parts, {part for part, _, _ in ci_quint_parts.PARTS})

    def test_light_pool_jobs_pick_no_side_and_reject_forks(self):
        job = self.workflows["ci.yml"]["jobs"]["pr-ci-jobs"]
        self.assertFalse(
            [gap for gap in runner_label_gaps(self.workflows) if "pr-ci-jobs" in gap or "merge-line" in gap]
        )
        guard = "&& github.event.pull_request.head.repo.full_name == github.repository"
        job["runs-on"] = job["runs-on"].replace(guard, "")
        self.assertTrue(any(gap.startswith("ci.yml pr-ci-jobs on fork") for gap in runner_label_gaps(self.workflows)))

    def test_a_new_self_hosted_job_without_a_side_is_caught(self):
        self.workflows["ci.yml"]["jobs"]["new-job"] = {"runs-on": ["self-hosted", "linux", "fraktor"]}
        self.assertIn(
            "ci.yml new-job on every event: self-hosted job without a side in SELF_HOSTED_RUNNERS",
            runner_label_gaps(self.workflows),
        )

    def test_re_adding_arm64_to_lean_verify_is_caught(self):
        job = self.workflows["lean-verify.yml"]["jobs"]["verify"]
        job["runs-on"] = job["runs-on"].replace('"linux", "fraktor-lean"', '"linux", "ARM64", "fraktor-lean"')
        self.assertIn(
            "lean-verify.yml verify on pull_request: architecture-independent job asks for ARM64",
            runner_label_gaps(self.workflows),
        )

    def test_re_adding_arm64_to_a_heavy_job_is_caught(self):
        job = self.workflows["ci.yml"]["jobs"]["no-std-reentry"]
        job["runs-on"] = job["runs-on"].replace('"linux", "fraktor-mq"', '"linux", "ARM64", "fraktor-mq"')
        self.assertIn(
            "ci.yml no-std-reentry on merge_group: architecture-independent job asks for ARM64",
            runner_label_gaps(self.workflows),
        )

    def test_a_fork_pr_on_a_self_hosted_runner_is_caught(self):
        job = self.workflows["ci.yml"]["jobs"]["quint"]
        job["runs-on"] = job["runs-on"].replace(
            "&& github.event.pull_request.head.repo.full_name == github.repository", ""
        )
        self.assertIn(
            "ci.yml quint (specs) on fork pull_request: a fork PR reaches a self-hosted runner",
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
        sparse = {line.strip() for line in job["steps"][0]["with"]["sparse-checkout"].splitlines() if line.strip()}
        self.assertEqual(sparse, {"scripts/merge_group_sweep.py", "scripts/retry_backoff.py"})
        self.assertIn("scripts/merge_group_sweep.py", job["steps"][-1]["run"])

        merge_line = load("merge-line.yml")
        merge_line_checkout = merge_line["jobs"]["line"]["steps"][0]
        self.assertEqual(merge_line_checkout["with"]["ref"], "refs/heads/main")
        self.assertFalse(merge_line_checkout["with"]["persist-credentials"])
        merge_line_sparse = {
            line.strip() for line in merge_line_checkout["with"]["sparse-checkout"].splitlines() if line.strip()
        }
        self.assertEqual(merge_line_sparse, {"tools/xtask", "tools/quint-shards-domain"})
        self.assertIn(
            "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- merge-line",
            merge_line["jobs"]["line"]["steps"][-1]["run"],
        )


class ExecutionHostLinkCheckRunners(unittest.TestCase):
    """The macOS execution-host-link-check job takes the Intel pool of macOS 15 (#1971, #2187)."""

    def test_the_macos_job_is_macos_15_intel(self):
        job = load("ci.yml")["jobs"]["execution-host-link-check"]
        self.assertEqual(job["runs-on"], "macos-15-intel")
        self.assertNotIn("strategy", job)

    def test_the_macos_job_timeout_minutes_is_25(self):
        limit = load("ci.yml")["jobs"]["execution-host-link-check"]["timeout-minutes"]
        self.assertEqual(limit, 25)

    def test_before_the_row_took_the_arm64_pool(self):
        self.assertNotEqual(load("ci.yml")["jobs"]["execution-host-link-check"]["runs-on"], "macos-15")


class DocsCiPushExclusionsAndHygiene(unittest.TestCase):
    """ci.yml push paths-ignore keeps *.qnt included and docs-ci.yml runs docs-hygiene fail-closed (#249)."""

    def test_ci_runs_hourly_not_on_push_and_pr_has_no_path_filter(self):
        on = load("ci.yml")["on"]
        self.assertNotIn("paths", on["pull_request"] or {})
        self.assertNotIn("paths-ignore", on["pull_request"] or {})
        self.assertNotIn("push", on)
        self.assertEqual(on["schedule"], [{"cron": "17 0,6,9,12,15,18,21 * * *"}, {"cron": "17 3 * * *"}])

    def test_platform_jobs_run_only_in_the_daily_run_on_main(self):
        # No self-hosted Windows or macOS runner exists, so the jobs on GitHub's runners and the armv5te test run
        # once a day, in the 03:17 UTC run, and in every PR, merge group and manual run (#1217).
        jobs = load("ci.yml")["jobs"]
        # The hourly dispatch on main stands in for the hourly schedule and skips them too (#1349).
        gate = "(github.event_name != 'schedule' && !inputs.hourly || github.event.schedule == '17 3 * * *')"
        for name in ("windows", "id-allocator", "execution-host-link-check"):
            self.assertIn(gate, jobs[name]["if"], name)

    def test_the_std_io_tests_on_windows_run_only_in_the_daily_run(self):
        # A PR runs the windows job too, so the step holds the guard (#3861).
        daily, hourly = "17 3 * * *", "17 0,6,9,12,15,18,21 * * *"
        job = load("ci.yml")["jobs"]["windows"]
        (step,) = [step for step in job["steps"] if "std_io" in str(step)]
        events = [
            ("pull_request", "", "", False),
            ("merge_group", "", "", False),
            ("push", "", "", False),
            ("schedule", hourly, "", False),
            ("schedule", daily, "", False),
            *(("workflow_dispatch", "", jobs, hourly) for jobs in ("all", "windows") for hourly in (False, True)),
        ]

        def runs(condition: str, event_name: str, schedule: str, jobs: str, is_hourly: bool) -> bool:
            github = {"event_name": event_name, "event": {"schedule": schedule}, "ref": "refs/heads/main"}
            needs = {"pr-ci-jobs": {"outputs": {"docs-only": "false"}}}
            inputs = {"jobs": jobs, "hourly": is_hourly}
            condition = condition.replace("cancelled()", "false")
            return bool(evaluate(condition, {"github": github, "inputs": inputs, "needs": needs, "vars": {}}))

        def events_of(step_if: str) -> list[tuple]:
            return [event for event in events if runs(job["if"], *event) and runs(step_if, *event)]

        guard = step.get("if", "true")
        self.assertEqual(events_of(guard), [("schedule", daily, "", False)])
        # Negative controls: what each half of the guard keeps out.
        without_guard = events_of("true")
        self.assertIn(("pull_request", "", "", False), without_guard)
        self.assertIn(("workflow_dispatch", "", "windows", False), without_guard)
        for wrong in (
            guard.replace(" }}", " || github.event_name == 'pull_request' }}"),
            guard.replace(" }}", " || inputs.jobs == 'windows' }}"),
            guard.replace(daily, hourly),
        ):
            with self.subTest(wrong=wrong):
                self.assertNotEqual(events_of(wrong), [("schedule", daily, "", False)])

    def test_the_std_io_tests_on_windows_fail_when_a_named_test_is_missing(self):
        job = load("ci.yml")["jobs"]["windows"]
        (step,) = [step for step in job["steps"] if "std_io" in str(step)]
        self.assertEqual(step["shell"], "bash")
        named = len(re.findall(r"^\s*std_io::", step["run"], re.M))
        self.assertGreater(named, 0)
        for passed, cargo_exit, expected in ((named, 0, 0), (named - 1, 0, 1), (0, 0, 1), (named, 101, 101)):
            with self.subTest(passed=passed, cargo_exit=cargo_exit), tempfile.TemporaryDirectory() as temp:
                cargo = Path(temp, "cargo")
                result = f"test result: ok. {passed} passed; 0 failed; 0 ignored"
                cargo.write_text(f"#!/bin/sh\necho '{result}'\nexit {cargo_exit}\n", encoding="utf-8")
                cargo.chmod(0o755)
                env = {**os.environ, "PATH": f"{temp}{os.pathsep}{os.environ['PATH']}", "RUNNER_TEMP": temp}
                # GitHub starts `shell: bash` with these flags.
                bash = ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", step["run"]]
                self.assertEqual(subprocess.run(bash, env=env, capture_output=True).returncode, expected)

    def test_docs_ci_runs_docs_hygiene_and_enforces_it_in_gate(self):
        workflow = load("docs-ci.yml")
        jobs = workflow["jobs"]
        self.assertIn("run_docs_hygiene", jobs["detect-doc-changes"]["outputs"])
        hygiene = jobs["docs-hygiene"]
        self.assertEqual(evaluate(hygiene["runs-on"], ci_context("pull_request")), "ubuntu-latest")
        self.assertEqual(evaluate(hygiene["runs-on"], ci_context("merge_group")), LIGHT_LABELS)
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
            if step["uses"].startswith("./"):
                self.assertEqual(step["uses"], "./.github/actions/cargo-make")
            else:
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
        self.assertEqual(step["run"], "makers ci-line-count")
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
            res = subprocess.run(
                [
                    "cargo",
                    "run",
                    "--locked",
                    "--manifest-path",
                    "tools/xtask/Cargo.toml",
                    "--bin",
                    "line-count",
                    "--",
                    str(root / "loc.json"),
                ],
                cwd=ROOT,
                env=env,
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                check=False,
            )
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            self.assertTrue((root / "loc.json").is_file())
            text = summary.read_text(encoding="utf-8")
            self.assertIn("| Rust | 1 | 23 | 12 | 8 | 3 |", text)
            self.assertIn("| **Total** | **1** | **23** | **12** | **8** | **3** |", text)

    def test_runs_are_queued_not_cancelled_so_a_badge_push_is_never_interrupted(self):
        self.assertIs(self.workflow["concurrency"]["cancel-in-progress"], False)
        self.assertIn("format('line-count-push-{0}', github.sha)", self.workflow["concurrency"]["group"])
        self.assertIn("format('line-count-{0}', github.ref)", self.workflow["concurrency"]["group"])

    def test_publish_badges_is_the_only_writer_and_runs_only_on_main(self):
        self.assertEqual(self.publish["needs"], ["line-count"])
        self.assertEqual(self.publish["permissions"], {"contents": "write"})
        self.assertEqual(self.publish["runs-on"], "ubuntu-latest")
        self.assertEqual(self.publish["timeout-minutes"], 10)
        writers = [name for name, job in self.workflow["jobs"].items() if "permissions" in job]
        self.assertEqual(writers, ["publish-badges"])
        guard = self.publish["if"]
        self.assertTrue(evaluate(guard, {"github": {"ref": "refs/heads/main"}}))
        for ref in (
            "refs/heads/feature",
            "refs/pull/1/merge",
            "refs/heads/gh-readonly-queue/main/pr-1",
            "refs/tags/v1",
        ):
            with self.subTest(ref=ref):
                self.assertFalse(evaluate(guard, {"github": {"ref": ref}}))

    def publish_step(self) -> dict:
        return next(s for s in self.publish["steps"] if s.get("name") == "Publish badges branch")

    def render_step(self) -> dict:
        return next(s for s in self.publish["steps"] if s.get("name") == "Render badges")

    def test_badges_are_rendered_in_a_step_without_the_token(self):
        self.assertEqual(self.render_step()["env"], {"CARGO_MAKE_DISABLE_UPDATE_CHECK": "true"})
        self.assertEqual(self.render_step()["run"], "makers ci-line-count-badges")
        self.assertNotIn("loc-badges", self.publish_step()["run"])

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
                    res = subprocess.run(
                        ["sh", str(helper), prompt], env=env, capture_output=True, text=True, check=True
                    )
                    self.assertEqual(res.stdout, expected)

    def test_token_reaches_git_only_through_askpass(self):
        step = self.publish_step()
        self.assertEqual(step["env"], {"BADGES_TOKEN": "${{ github.token }}"})
        self.assertEqual(
            [s["name"] for s in self.publish["steps"] if "BADGES_TOKEN" in (s.get("env") or {})],
            ["Publish badges branch"],
        )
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
            json.dumps(
                {
                    "Rust": {
                        "code": 4321,
                        "reports": [{"name": "./crates/actor/bundle/src/lib.rs", "stats": {"code": 4321}}],
                    },
                    "Total": {"code": 1_234_567},
                }
            ),
            encoding="utf-8",
        )
        summary = root / "summary.md"
        summary.touch()
        shim_dir = root / "shim"
        shim_dir.mkdir(exist_ok=True)
        real_git = subprocess.run(
            ["sh", "-c", "command -v git"], capture_output=True, text=True, check=True
        ).stdout.strip()
        shim = shim_dir / "git"
        shim.write_text(f'#!/bin/sh\nprintf \'%s\\n\' "$*" >> "{root / "git-argv.log"}"\nexec "{real_git}" "$@"\n')
        shim.chmod(0o755)
        env = {
            "PATH": f"{shim_dir}:{os.environ.get('PATH', '')}",
            "HOME": str(root),
            "RUSTUP_HOME": os.environ.get("RUSTUP_HOME", str(Path.home() / ".rustup")),
            "CARGO_HOME": os.environ.get("CARGO_HOME", str(Path.home() / ".cargo")),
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
        self.assertEqual(self.render_step()["run"], "makers ci-line-count-badges")
        res = subprocess.run(
            [
                "cargo",
                "run",
                "--locked",
                "--manifest-path",
                "tools/xtask/Cargo.toml",
                "--bin",
                "loc-badges",
                "--",
                str(root / "tokei" / "loc.json"),
                str(root / "badges"),
            ],
            cwd=ROOT,
            env={**env, "CARGO_MAKE_DISABLE_UPDATE_CHECK": "true"},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
        if res.returncode != 0:
            return res
        res = subprocess.run(
            ["bash", "-c", self.publish_step()["run"]],
            cwd=ROOT,
            env={**env, "BADGES_TOKEN": TOKEN},
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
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
            self.assertIn("| Rust product code (badge) | 1 | 4321 |", (root / "summary.md").read_text(encoding="utf-8"))
            self.assertEqual(git("rev-parse", "main"), sha)

    def test_publish_skips_a_rerun_whose_commit_is_no_longer_main(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            bare, _ = self.bare_remote(root)
            res = self.run_publish(root, bare, "0" * 40)
            self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
            refs = subprocess.run(
                ["git", "-C", str(bare), "for-each-ref", "--format=%(refname)"],
                capture_output=True,
                text=True,
                check=True,
            ).stdout.split()
            self.assertEqual(refs, ["refs/heads/main"])
            self.assertIn("Skipped badge publish", (root / "summary.md").read_text(encoding="utf-8"))


def _git(*args: str) -> str:
    return subprocess.run(["git", *args], capture_output=True, text=True, check=True).stdout.strip()


def _badges_remote(root: Path, files: dict[str, str] | None) -> tuple[Path, str]:
    """A bare remote with one `main` commit and, when `files` is given, a `badges` orphan holding them."""
    bare = root / "remote.git"
    who = ["-c", "user.name=Test", "-c", "user.email=test@example.invalid"]
    _git("init", "-q", "--bare", "-b", "main", str(bare))
    seed = root / "seed"
    _git("init", "-q", "-b", "main", str(seed))
    _git("-C", str(seed), *who, "commit", "-q", "--allow-empty", "-m", "seed")
    _git("-C", str(seed), "push", "-q", str(bare), "main")
    if files is not None:
        _badges_commit(root, bare, "refs/heads/badges", files)
    return bare, _git("-C", str(bare), "rev-parse", "main")


def _badges_commit(root: Path, bare: Path, ref: str, files: dict[str, str]) -> None:
    """Push an orphan commit holding `files` to `ref` in `bare`."""
    repo = Path(tempfile.mkdtemp(dir=root))
    _git("init", "-q", "-b", "badges", str(repo))
    for name, text in files.items():
        (repo / name).write_text(text, encoding="utf-8")
    _git("-C", str(repo), "add", "-A")
    _git("-C", str(repo), "-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-q", "-m", ref)
    _git("-C", str(repo), "push", "-q", "--force", str(bare), f"HEAD:{ref}")


def _badges_tree(bare: Path) -> dict[str, str]:
    names = _git("-C", str(bare), "ls-tree", "--name-only", "badges").split()
    return {name: _git("-C", str(bare), "show", f"badges:{name}") for name in names}


def _run_publish(
    step: dict, root: Path, bare: Path, sha: str, racers: int = 0, newer_main: bool = False
) -> subprocess.CompletedProcess:
    """Run a badges publish step against `bare`; before each of the first `racers` pushes, another
    publisher moves `badges` to a commit prepared under `refs/racer/<n>`. With `newer_main`, that
    publisher ran for a newer `main`, so `main` also moves past `sha` first."""
    shim_dir = root / "shim"
    shim_dir.mkdir(exist_ok=True)
    real_git = shutil.which("git")
    count = root / "pushes"
    (shim_dir / "git").write_text(
        "#!/bin/sh\n"
        f'printf \'%s\\n\' "$*" >> "{root / "git-argv.log"}"\n'
        'case " $* " in *" push "*)\n'
        f'  n=$(($(cat "{count}" 2>/dev/null || echo 0) + 1)); echo "$n" > "{count}"\n'
        f'  if [ "$n" -le {racers} ]; then\n'
        + (
            # The step's env has no git identity, and Linux runners cannot guess one (#1217).
            f'    newer=$("{real_git}" -C "{bare}" -c user.name=Racer -c user.email=racer@example.invalid'
            f" commit-tree -p refs/heads/main -m newer"
            f' "$("{real_git}" -C "{bare}" rev-parse refs/heads/main^{{tree}})")\n'
            f'    "{real_git}" -C "{bare}" update-ref refs/heads/main "$newer"\n'
            if newer_main
            else ""
        )
        + f'    "{real_git}" -C "{bare}" update-ref refs/heads/badges "refs/racer/$n"\n'
        "  fi ;;\n"
        "esac\n"
        f'exec "{real_git}" "$@"\n',
        encoding="utf-8",
    )
    (shim_dir / "sleep").write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
    for tool in ("git", "sleep"):
        (shim_dir / tool).chmod(0o755)
    summary = root / "summary.md"
    summary.touch()
    env = {
        "PATH": f"{shim_dir}:{os.environ.get('PATH', '')}",
        "HOME": str(root),
        "GIT_CONFIG_GLOBAL": os.devnull,
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_COUNT": "2",
        "GIT_CONFIG_KEY_0": f"url.{bare}.insteadOf",
        "GIT_CONFIG_VALUE_0": f"https://github.com/{REPOSITORY}.git",
        # Git guesses a committer from the host's user and domain where it can, and the CI runner
        # has no domain to guess from; no guessing here, so every host behaves like that runner.
        "GIT_CONFIG_KEY_1": "user.useConfigOnly",
        "GIT_CONFIG_VALUE_1": "true",
        "RUNNER_TEMP": str(root),
        "GITHUB_STEP_SUMMARY": str(summary),
        "GITHUB_REPOSITORY": REPOSITORY,
        "GITHUB_SHA": sha,
        "BADGES_TOKEN": TOKEN,
    }
    # A socket on stdin makes bash treat itself as a remote shell and read the system bashrc, which can
    # rebuild PATH without the shim; the step reads no stdin.
    res = subprocess.run(
        ["bash", "-c", step["run"]],
        cwd=ROOT,
        env=env,
        stdin=subprocess.DEVNULL,
        capture_output=True,
        text=True,
        check=False,
    )
    log = root / "git-argv.log"
    if not log.exists():
        found = subprocess.run(
            ["bash", "-c", "type -a git"],
            env=env,
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            check=False,
        )
        raise AssertionError(f"git shim never ran:\n{found.stdout}{found.stderr}\n{res.stdout}{res.stderr}")
    assert TOKEN not in log.read_text(encoding="utf-8") + res.stdout + res.stderr
    return res


LOC = {"loc.json": '{"message":"1.2M"}', "loc-rust.json": '{"message":"4k"}'}
COVERAGE = '{"color":"yellowgreen","label":"coverage","message":"78.4%","schemaVersion":1}'


class LinuxCoverageWorkflowTests(unittest.TestCase):
    """linux-coverage.yml renders coverage.json with the Rust `coverage-badge` binary and publishes
    it to `badges` from a main-only job, keeping the LOC badges there (#1134)."""

    def setUp(self):
        self.workflow = load("linux-coverage.yml")
        self.coverage = self.workflow["jobs"]["coverage"]
        self.publish = self.workflow["jobs"]["publish-badge"]

    def publish_step(self) -> dict:
        return next(s for s in self.publish["steps"] if s.get("name") == "Publish badges branch")

    def test_runs_daily_and_on_dispatch_without_cancelling(self):
        on = self.workflow["on"]
        self.assertEqual(set(on), {"schedule", "workflow_dispatch"})
        self.assertEqual(on["schedule"], [{"cron": "30 3 * * *"}])
        self.assertNotEqual(on["schedule"], load("line-count.yml")["on"]["schedule"])
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertIs(self.workflow["concurrency"]["cancel-in-progress"], False)

    def test_badge_is_rendered_from_the_verified_lcov_into_the_step_summary(self):
        steps = self.coverage["steps"]
        render = [s.get("name") for s in steps].index("Render coverage badge")
        # Runs on the llvm.info the coverage step verified, after its LCOV artifact is kept.
        self.assertEqual(steps[render - 1].get("id"), "lcov")
        run = steps[render]["run"]
        self.assertIn("cargo run --locked --manifest-path tools/xtask/Cargo.toml --bin coverage-badge --", run)
        self.assertIn('--lcov llvm.info --out "$RUNNER_TEMP/badge/coverage.json" >> "$GITHUB_STEP_SUMMARY"', run)
        self.assertEqual(steps[render + 1]["with"]["name"], "linux-coverage-badge")
        download = self.publish["steps"][0]
        self.assertEqual(download["with"], {"name": "linux-coverage-badge", "path": "${{ runner.temp }}/badge"})

    def test_artifact_links_are_appended_to_step_summary_via_env(self):
        steps = self.coverage["steps"]
        link = next(s for s in steps if s.get("name") == "Link coverage artifacts in summary")
        self.assertEqual(link.get("if"), "always()")
        self.assertEqual(
            link.get("env"),
            {
                "ARTIFACT_HTML_URL": "${{ steps.html.outputs.artifact-url }}",
                "ARTIFACT_LCOV_URL": "${{ steps.lcov.outputs.artifact-url }}",
                "ARTIFACT_EVIDENCE_URL": "${{ steps.evidence.outputs.artifact-url }}",
            },
        )
        run = link["run"]
        self.assertNotIn("${{", run)
        self.assertIn("linux-coverage-html", run)
        self.assertIn("linux-coverage-lcov", run)
        self.assertIn("linux-coverage-evidence", run)
        self.assertIn('>> "$GITHUB_STEP_SUMMARY"', run)

    def test_only_the_publish_job_writes_and_only_for_main_schedule_or_dispatch(self):
        writers = [name for name, job in self.workflow["jobs"].items() if "permissions" in job]
        self.assertEqual(writers, ["publish-badge"])
        self.assertEqual(self.publish["permissions"], {"contents": "write"})
        self.assertEqual(self.publish["needs"], ["coverage"])
        self.assertEqual(self.publish_step()["env"], {"BADGES_TOKEN": "${{ github.token }}"})
        guard = self.publish["if"]
        for ref, event, allowed in [
            ("refs/heads/main", "schedule", True),
            ("refs/heads/main", "workflow_dispatch", True),
            ("refs/heads/main", "pull_request", False),
            ("refs/heads/main", "push", False),
            ("refs/heads/feature", "workflow_dispatch", False),
            ("refs/pull/1/merge", "pull_request", False),
        ]:
            with self.subTest(ref=ref, event=event):
                self.assertIs(bool(evaluate(guard, {"github": {"ref": ref, "event_name": event}})), allowed)

    def run_publish(
        self, files: dict[str, str] | None, racers: list[dict[str, str]]
    ) -> tuple[subprocess.CompletedProcess, Path]:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        bare, sha = _badges_remote(root, files)
        for n, racer in enumerate(racers, 1):
            _badges_commit(root, bare, f"refs/racer/{n}", racer)
        (root / "badge").mkdir()
        (root / "badge" / "coverage.json").write_text(COVERAGE, encoding="utf-8")
        return _run_publish(self.publish_step(), root, bare, sha, len(racers)), bare

    def test_publish_adds_coverage_and_keeps_loc_badges(self):
        res, bare = self.run_publish(LOC, [])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(_badges_tree(bare), {**LOC, "coverage.json": COVERAGE})
        self.assertEqual(_git("-C", str(bare), "rev-list", "--count", "badges"), "1")

    def test_publish_creates_badges_when_it_does_not_exist(self):
        res, bare = self.run_publish(None, [])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(_badges_tree(bare), {"coverage.json": COVERAGE})

    def test_lease_mismatch_rebuilds_from_the_concurrent_badges_tree(self):
        newer = {"loc.json": '{"message":"1.3M"}', "loc-rust.json": '{"message":"5k"}'}
        res, bare = self.run_publish(LOC, [newer])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(_badges_tree(bare), {**newer, "coverage.json": COVERAGE})

    def test_publish_fails_closed_when_badges_keeps_moving(self):
        racers = [{**LOC, "loc.json": f'{{"message":"{n}"}}'} for n in range(5)]
        res, bare = self.run_publish(LOC, racers)
        self.assertEqual(res.returncode, 1)
        self.assertIn("coverage.json was not published", res.stderr)
        self.assertEqual(_badges_tree(bare), racers[-1])


class LineCountKeepsCoverageBadgeTests(unittest.TestCase):
    """line-count.yml republishes the LOC badges without dropping coverage.json (#1134)."""

    def run_publish(
        self, racers: list[dict[str, str]], newer_main: bool = False
    ) -> tuple[subprocess.CompletedProcess, Path]:
        workflow = load("line-count.yml")["jobs"]["publish-badges"]
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        bare, sha = _badges_remote(root, {"loc.json": "old", "coverage.json": COVERAGE})
        for n, racer in enumerate(racers, 1):
            _badges_commit(root, bare, f"refs/racer/{n}", racer)
        (root / "badges").mkdir()
        for name, text in LOC.items():
            (root / "badges" / name).write_text(text, encoding="utf-8")
        step = next(s for s in workflow["steps"] if s.get("name") == "Publish badges branch")
        self.summary = root / "summary.md"
        self.counted = sha
        return _run_publish(step, root, bare, sha, len(racers), newer_main), bare

    def test_an_older_run_never_overwrites_badges_a_newer_main_published(self):
        """Push runs of different commits no longer share a group (#1217), so a run for an older
        commit can lose the lease to a run for a newer main; it must then stop, not republish."""
        newer = {"loc.json": '{"message":"newer"}', "loc-rust.json": '{"message":"newer"}', "coverage.json": COVERAGE}
        res, bare = self.run_publish([newer], newer_main=True)
        self.assertNotEqual(_git("-C", str(bare), "rev-parse", "main"), self.counted, "the racer moved main")
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(_badges_tree(bare), newer)
        self.assertIn("Skipped badge publish: main is at", self.summary.read_text(encoding="utf-8"))

    def test_publish_keeps_coverage_json(self):
        res, bare = self.run_publish([])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(_badges_tree(bare), {**LOC, "coverage.json": COVERAGE})

    def test_lease_mismatch_keeps_a_concurrently_published_coverage_json(self):
        newer = '{"color":"green","label":"coverage","message":"81.0%","schemaVersion":1}'
        res, bare = self.run_publish([{"loc.json": "old", "coverage.json": newer}])
        self.assertEqual(res.returncode, 0, res.stdout + res.stderr)
        self.assertEqual(_badges_tree(bare), {**LOC, "coverage.json": newer})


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
        # main is analysed weekly and daily, not on each push (#1217).
        self.assertNotIn("push", on)
        pr = on["pull_request"]
        self.assertEqual(pr["branches"], ["main"])
        self.assertEqual(pr["types"], ["opened", "synchronize", "reopened", "ready_for_review"])
        self.assertEqual(on["schedule"], [{"cron": "29 5 * * 1"}, {"cron": "11 6 * * *"}])
        self.assertIn("workflow_dispatch", on)
        self.assertNotIn("merge_group", on)
        self.assertEqual(self.workflow["permissions"], {"contents": "read"})
        self.assertEqual(self.job["permissions"], {"contents": "read", "actions": "read", "security-events": "write"})
        self.assertEqual(self.job["runs-on"], "ubuntu-latest")
        self.assertEqual(self.job["timeout-minutes"], 60)
        self.assertIs(self.job["strategy"]["fail-fast"], False)
        self.assertNotIn("paths-ignore", pr)
        self.assertEqual(self.job["needs"], "select")
        self.assertIn("!cancelled()", self.job["if"])
        self.assertNotIn("permissions", self.workflow["jobs"]["select"])
        self.assertEqual(
            self.job["steps"][1]["with"],
            {
                "languages": "${{ matrix.language }}",
                "build-mode": "none",
                "config-file": "./.github/codeql/codeql-config.yml",
            },
        )
        self.assertEqual(self.job["steps"][2]["with"]["category"], "/language:${{ matrix.language }}")

    def test_config_ignores_only_rust_test_and_fuzz_sources_issue_1076(self):
        config = yaml.safe_load((ROOT / ".github" / "codeql" / "codeql-config.yml").read_text(encoding="utf-8"))
        self.assertEqual(config["paths-ignore"], ["**/*_test.rs", "**/tests/**/*.rs", "fuzz/**/*.rs"])
        self.assertEqual(set(config), {"name", "paths-ignore"})

    def test_actions_are_40_char_sha_pinned_and_checkout_disables_credentials(self):
        sha_pin = re.compile(r"^[^@]+@[0-9a-f]{40}$")
        uses_steps = [step for job in self.workflow["jobs"].values() for step in job["steps"] if "uses" in step]
        self.assertEqual(len(uses_steps), 5)
        for step in uses_steps:
            if step["uses"].startswith("./"):
                self.assertEqual(step["uses"], "./.github/actions/cargo-make")
            else:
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
        self.assertFalse(
            _paths_triggered(
                ["**", "website/docs/assets/**/*.js", "!website/docs/**"], ["website/docs/assets/lang-switch.js"]
            )
        )

    def test_pr_paths_equal_the_union_of_all_codeql_filters(self):
        match = self.workflow["jobs"]["select"]["steps"][1]
        filters = yaml.safe_load(match["with"]["filters"])
        self.assertEqual(set(filters), {"all", "rust", "python", "actions", "javascript-typescript"})
        expected = {glob for globs in filters.values() for glob in globs}
        self.assertCountEqual(self.workflow["on"]["pull_request"]["paths"], expected)

    def test_unmatched_pr_paths_do_not_start_the_codeql_workflow(self):
        paths = self.workflow["on"]["pull_request"]["paths"]
        for changes in (
            ["README.md", "docs/guide.md", "website/docs/en/index.md"],
            ["model.qnt"],
            ["tools/lean/Proof.lean"],
            ["specs/requirements/a.feature", "specs/a.yaml"],
        ):
            with self.subTest(changes=changes):
                self.assertFalse(_paths_triggered(paths, changes))
        self.assertTrue(_paths_triggered(paths, ["README.md", "website/docs/assets/lang-switch.js"]))

    def test_merge_line_uses_rust_xtask_single_writer_and_read_only_default(self):
        merge_line = load("merge-line.yml")
        self.assertEqual(
            merge_line["on"]["workflow_run"],
            {
                "workflows": ["Main PR CI", "Docs CI", "Quint Verify", "Lean Verify", "Bug PR MBT", "CI Success"],
                "types": ["completed"],
            },
        )
        self.assertEqual(merge_line["concurrency"], {"group": "merge-line", "cancel-in-progress": False})
        self.assertEqual(merge_line["permissions"], {})
        job = merge_line["jobs"]["line"]
        self.assertEqual(
            job["permissions"], {"contents": "read", "pull-requests": "read", "checks": "read", "statuses": "read"}
        )
        run_step = job["steps"][-1]
        self.assertEqual(
            run_step["run"],
            'cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- merge-line --mode "$MODE" --stage "$STAGE"',
        )
        self.assertEqual(run_step["env"]["MODE"], "${{ vars.MERGE_LINE_MODE == 'act' && 'act' || 'shadow' }}")
        self.assertEqual(run_step["env"]["STAGE"], "${{ vars.MERGE_LINE_STAGE == '1' && '1' || '2' }}")

    def languages(self, ctx, *paths):
        select = self.workflow["jobs"]["select"]
        outputs = {}
        github = ctx["github"]
        selected = evaluate(select["if"], ctx)
        self.assertEqual(
            selected, github["event_name"] == "pull_request" and not github["event"]["pull_request"]["draft"]
        )
        if selected:
            checkout, match = select["steps"]
            self.assertEqual(checkout["with"]["fetch-depth"], 2)
            self.assertTrue(match["uses"].startswith("dorny/paths-filter@"))
            self.assertEqual(match["with"]["token"], "")
            filters = yaml.safe_load(match["with"]["filters"])
            changes = [key for key, globs in filters.items() if _paths_triggered(globs, paths)]
            values = {"changes": json.dumps(changes), "all": str("all" in changes).lower()}
            ctx["steps"] = {match["id"]: {"outputs": values}}
            outputs = {key: evaluate(expr, ctx) for key, expr in select["outputs"].items()}
        return self.matrix(ctx, outputs)

    def matrix(self, ctx, outputs):
        ctx["needs"] = {"select": {"outputs": outputs}}
        if not evaluate(self.job["if"].replace("cancelled()", "false"), ctx):
            return []
        return evaluate(self.job["strategy"]["matrix"]["language"], ctx)

    def test_ready_pr_selects_only_changed_languages(self):
        cases = {
            "rust": ["src/lib.rs", "Cargo.toml", "tools/x/Cargo.lock", ".cargo/config.toml", "rust-toolchain.toml"],
            "python": ["scripts/check.py", "pyproject.toml", "uv.lock", "website/requirements.txt"],
            "actions": [".github/workflows/ci.yml", ".github/actions/x/action.yml"],
            "javascript-typescript": [
                "website/docs/assets/lang-switch.js",
                "scripts/check.mjs",
                "a.cjs",
                "a.ts",
                "a.tsx",
                "package.json",
                "package-lock.json",
                "pnpm-lock.yaml",
                "tsconfig.json",
                "patches/quint.patch",
            ],
        }
        for language, paths in cases.items():
            for path in paths:
                with self.subTest(path=path):
                    self.assertEqual(
                        self.languages(run_context("pull_request", "ready_for_review", False), path), [language]
                    )
        ready = run_context("pull_request", "synchronize", False)
        self.assertCountEqual(self.languages(ready, "x.rs", "x.py", "y.rs"), ["rust", "python"])
        self.assertEqual(self.languages(ready, "docs/a.md", "a.qnt", "a.lean", "specs/a.feature", "specs/a.yaml"), [])

    def test_draft_skips_and_full_scans_cover_all_languages(self):
        languages = ["rust", "python", "actions", "javascript-typescript"]
        self.assertEqual(self.matrix(run_context("pull_request", "synchronize", False), {}), languages)
        for event in ("push", "schedule", "workflow_dispatch"):
            self.assertEqual(self.languages(codeql_main_run(event)), languages)
        for path in (".github/workflows/codeql.yml", ".github/codeql/config.yml", "codeql-config.yaml"):
            self.assertEqual(self.languages(run_context("pull_request", "opened", True), path), [])
            self.assertEqual(self.languages(run_context("pull_request", "reopened", False), path), languages)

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
        self.assertTrue(
            evaluate(condition, {"github": {"ref_name": "main", "event": {"repository": {"default_branch": "main"}}}})
        )
        self.assertFalse(
            evaluate(condition, {"github": {"ref_name": "topic", "event": {"repository": {"default_branch": "main"}}}})
        )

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


# A Draft PR into main starts no job of these workflows, so it takes no runner of
# any kind. The guard below stands in the first job of each.
DRAFT_IDLE_WORKFLOWS = ("main-pr-ci.yml", "lean-verify.yml", "docs-ci.yml")
READY_GUARD = "github.event_name != 'pull_request' || github.event.pull_request.draft == false"
FIRST_JOBS = {"main-pr-ci.yml": "ci", "lean-verify.yml": "changes", "docs-ci.yml": "detect-doc-changes"}
# ci.yml runs on its own only for a PR into another branch. A Draft then runs only
# the jobs on GitHub's runners; marking it ready runs the heavy jobs on the
# self-hosted runners (#640).
PR_WORKFLOWS = ("main-pr-ci.yml", "ci.yml", "lean-verify.yml")
HEAVY_WORKFLOWS = ("ci.yml", "lean-verify.yml")
# Needs outputs of a change that touches every input: every heavy job is chosen.
EVERY_INPUT_CHANGED = {
    "pr-ci-jobs": {"docs-only": "false", **{job: "true" for job in HEAVY_SELECTED_CI_JOBS}},
    "quint-parts": {"specs": "true", "matrix": "[]"},
    "changes": {"should_run": "true", "full_count": "1", "full_minutes": "30"},
    "detect-doc-changes": {"run_docs_hygiene": "true", "run-website": "true", "run-semantic-verify": "true"},
    "quint-full-specs": {},
}
LEAN_LABELS = ["self-hosted", "linux", "fraktor-lean"]
DRAFT_RUNNERS = {
    "ci.yml": {
        "fast-gates": ["ubuntu-latest"],
        "fast-gates-aislop": ["ubuntu-latest"],
        "pr-ci-jobs": ["ubuntu-latest"],
        "id-allocator": ["ubuntu-latest"],
        "windows": ["windows-latest"],
    },
    "lean-verify.yml": {},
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
    was skipped, as GitHub skips it. A skipped need has no outputs. A job that calls
    a workflow has the path of that workflow in place of a runner.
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
                need: {"result": "success", "outputs": EVERY_INPUT_CHANGED.get(need, {})}
                if runs(need)
                else {"result": "skipped", "outputs": {}}
                for need in direct
            }
            for call, value in STATUS_FUNCTIONS:
                condition = condition.replace(call, value)
            ran[name] = bool(evaluate(condition, {**ctx, "needs": results}))
        return ran[name]

    started = {}
    for name, job in jobs.items():
        if not runs(name):
            continue
        if "uses" in job:
            started[name] = [job["uses"]]
            continue
        rows = (job.get("strategy") or {}).get("matrix", {}).get("os") or [None]
        runs_on = job["runs-on"]
        started[name] = [
            evaluate(runs_on, {**ctx, "matrix": {"os": row}}) if "${{" in str(runs_on) else runs_on for row in rows
        ]
    return started


def self_hosted(started: dict[str, list]) -> list[str]:
    return sorted(
        name for name, runners in started.items() if any(isinstance(r, list) and "self-hosted" in r for r in runners)
    )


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


def codspeed_run(
    action: str, attempt: str = "1", number: int = PR, run_id: int = 7000, head_repo: str = REPOSITORY
) -> dict:
    payload = {
        "action": action,
        "pull_request": {"number": number, "draft": False, "head": {"repo": {"full_name": head_repo}}},
    }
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
        "sha": f"{run_id:040x}",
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
        # The daily run on main records the baseline, not each push (#1217), and saves the cache PRs restore.
        self.assertNotIn("push", on)
        self.assertEqual(on["schedule"], [{"cron": "43 4 * * *"}])
        cache = next(step for step in self.job["steps"] if step.get("uses", "").startswith("Swatinem/rust-cache@"))
        self.assertEqual(
            cache["with"]["save-if"], "${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' }}"
        )
        pr = on["pull_request"]
        self.assertEqual(pr["branches"], ["main"])
        self.assertEqual(pr["types"], ["opened", "synchronize", "reopened", "ready_for_review"])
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
            if step["uses"].startswith("./"):
                self.assertEqual(step["uses"], "./.github/actions/cargo-make")
            else:
                self.assertRegex(step["uses"], sha_pin)
            if step["uses"].startswith("actions/checkout@"):
                self.assertIs(step.get("with", {}).get("persist-credentials"), False)

    def test_only_benchmark_inputs_start_a_pr_run(self):
        paths = self.workflow["on"]["pull_request"]["paths"]
        for active in (
            "crates/fraktor-actor-kernel/src/kernel/executor/executor_value.rs",
            "crates/fraktor-actor-kernel/build.rs",
            "crates/fraktor-actor/Cargo.toml",
            "crates/actor/kernel/src/kernel/executor/executor_value.rs",
            "crates/actor/kernel/build.rs",
            "crates/actor/bundle/Cargo.toml",
            "benchmarks/codspeed/benches/typed_actor.rs",
            "benchmarks/codspeed/build.rs",
            "benchmarks/codspeed/.cargo/config.toml",
            "benchmarks/codspeed/rust-toolchain",
            "benchmarks/codspeed/rust-toolchain.toml",
            "benchmarks/build.rs",
            "benchmarks/.cargo/config",
            "benchmarks/rust-toolchain",
            "benchmarks/rust-toolchain.toml",
            "benchmarks/codspeed/src/lib.rs",
            "benchmarks/codspeed/Cargo.toml",
            "benchmarks/codspeed/Cargo.lock",
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain",
            ".cargo/config.toml",
            "rust-toolchain.toml",
            ".github/workflows/codspeed.yml",
        ):
            with self.subTest(path=active):
                self.assertTrue(_paths_triggered(paths, [active]))
        for skipped in (
            ["crates/fraktor-actor/README.md"],
            ["crates/fraktor-actor/specs/actor.qnt"],
            ["crates/fraktor-actor/tests/integration.rs"],
            ["crates/fraktor-actor-kernel/src/kernel/tests/deadline.rs"],
            ["crates/fraktor-actor/examples/demo.rs"],
            ["crates/actor/bundle/README.md"],
            ["crates/actor/bundle/specs/actor.qnt"],
            ["crates/actor/bundle/tests/integration.rs"],
            ["crates/actor/kernel/src/kernel/tests/deadline.rs"],
            ["crates/actor/bundle/examples/demo.rs"],
            ["benchmarks/codspeed/README.md"],
            ["benchmarks/codspeed/benches/README.md"],
            ["docs/guides/coding-rules.md"],
            ["README.md", "website/docs/en/index.md"],
            ["benchmarks/actor-compare/Cargo.toml"],
            ["scripts/check_workflows.py"],
            [".github/workflows/security.yml"],
        ):
            with self.subTest(skipped=skipped):
                self.assertFalse(_paths_triggered(paths, skipped))

    def test_draft_waits_until_ready_for_review(self):
        condition = str(self.job["if"])
        draft = codspeed_run("synchronize")
        draft["github"]["event"]["pull_request"]["draft"] = True
        self.assertFalse(evaluate(condition, draft))
        self.assertTrue(evaluate(condition, codspeed_run("ready_for_review")))

    def test_late_draft_sync_cannot_cancel_or_replace_a_ready_run(self):
        draft = codspeed_run("synchronize", run_id=7000)
        draft["github"]["event"]["pull_request"]["draft"] = True
        ready = codspeed_run("ready_for_review", run_id=7001)
        self.assertFalse(cancels(self.group, self.cancel, ready, draft))
        self.assertNotEqual(evaluate(self.group, ready), evaluate(self.group, draft))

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
    """A Draft PR starts no heavy workflow; ready_for_review and later pushes run the heavy jobs (#640)."""

    def setUp(self):
        self.workflows = {name: load(name) for name in {*PR_WORKFLOWS, *DRAFT_IDLE_WORKFLOWS}}

    def test_a_draft_pr_starts_no_job_of_the_heavy_workflows(self):
        # A re-run repeats the event of its first attempt, so it stays a Draft run.
        for name in DRAFT_IDLE_WORKFLOWS:
            for action in ("opened", "synchronize", "reopened"):
                for attempt in ("1", "2"):
                    with self.subTest(workflow=name, action=action, attempt=attempt):
                        ctx = run_context("pull_request", action, draft=True, attempt=attempt)
                        self.assertEqual(started_jobs(self.workflows[name], ctx), {})

    def test_every_other_event_starts_the_heavy_workflows(self):
        for name in DRAFT_IDLE_WORKFLOWS:
            on = self.workflows[name]["on"]
            contexts = [run_context(event) for event in on if event != "pull_request"]
            for action in ("opened", "synchronize", "reopened", "ready_for_review"):
                contexts.append(run_context("pull_request", action, draft=False))
            self.assertIn("merge_group", on)
            for ctx in contexts:
                event = ctx["github"]["event_name"]
                with self.subTest(workflow=name, event=event, action=ctx["github"]["event"]["action"]):
                    started = started_jobs(self.workflows[name], ctx)
                    self.assertIn(FIRST_JOBS[name], started)
                    # Lean Verify has no gate on the schedule and on a manual run.
                    gated = name != "lean-verify.yml" or event in ("pull_request", "merge_group")
                    self.assertEqual("gate" in started, gated)
                    if name == "docs-ci.yml":
                        self.assertEqual(set(started), set(self.workflows[name]["jobs"]))

    def test_a_fork_pr_starts_the_heavy_workflows_once_it_is_ready(self):
        for name in DRAFT_IDLE_WORKFLOWS:
            for draft in (True, False):
                with self.subTest(workflow=name, draft=draft):
                    ctx = run_context("pull_request", "opened", draft=draft)
                    ctx["github"]["event"]["pull_request"]["head"]["repo"]["full_name"] = "fork/fraktor-rs"
                    started = started_jobs(self.workflows[name], ctx)
                    self.assertEqual(bool(started), not draft)
                    self.assertEqual(self_hosted(started), [])

    def test_a_job_without_its_guard_starts_on_a_draft(self):
        # Negative control: the test above sees a runner that comes back.
        for name in DRAFT_IDLE_WORKFLOWS:
            for job in (FIRST_JOBS[name], "gate"):
                with self.subTest(workflow=name, job=job):
                    workflow = load(name)
                    workflow["jobs"][job]["if"] = "always()"
                    started = started_jobs(workflow, run_context("pull_request", "opened", draft=True))
                    self.assertIn(job, started)

    def test_the_light_workflows_still_run_on_a_draft(self):
        for name in ("pr-review-signal.yml", "bug-pr-mbt.yml", "quint-verify-pr.yml"):
            with self.subTest(workflow=name):
                workflow = load(name)
                self.assertIn("synchronize", (workflow["on"]["pull_request"] or {}).get("types", DEFAULT_PR_TYPES))
                started = started_jobs(workflow, run_context("pull_request", "synchronize", draft=True))
                self.assertNotEqual(started, {})

    def test_a_draft_pr_takes_no_self_hosted_runner(self):
        for action in ("opened", "synchronize", "reopened"):
            for name in HEAVY_WORKFLOWS:
                with self.subTest(action=action, workflow=name):
                    started = started_jobs(self.workflows[name], run_context("pull_request", action, draft=True))
                    self.assertEqual(self_hosted(started), [])
                    self.assertEqual(
                        {job: started[job] for job in started if job != "gate"},
                        {job: runners for job, runners in DRAFT_RUNNERS[name].items() if job != "gate"},
                    )

    def test_marking_a_pr_ready_starts_a_run_of_every_pr_workflow(self):
        for name in PR_WORKFLOWS:
            with self.subTest(workflow=name):
                types = (self.workflows[name]["on"]["pull_request"] or {}).get("types", DEFAULT_PR_TYPES)
                self.assertEqual(sorted(types), sorted([*DEFAULT_PR_TYPES, "ready_for_review"]))

    def test_the_ready_run_waits_for_the_draft_run_instead_of_cancelling_it(self):
        # Both runs share the PR's group, so the ready run's suite is the
        # newest on the head and holds the required check; the Draft run, whose
        # jobs are all skipped, is not cancelled midway.
        for name in PR_WORKFLOWS:
            if name == "ci.yml":
                continue
            with self.subTest(workflow=name):
                concurrency = self.workflows[name]["concurrency"]
                draft = run_context("pull_request", "synchronize", draft=True)
                ready = run_context("pull_request", "ready_for_review", draft=False)
                self.assertEqual(evaluate(concurrency["group"], ready), evaluate(concurrency["group"], draft))
                self.assertFalse(evaluate(str(concurrency["cancel-in-progress"]), ready))

    # No Draft starts a gate any more. The next tests hold what the gate script says if
    # one did: it passes a Draft only with a passed run of the light jobs.
    def test_each_gate_passes_a_draft_and_says_why_the_heavy_checks_were_skipped(self):
        for name in ("main-pr-ci.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                result = run_gate(
                    self.workflows[name], run_context("pull_request", "opened", draft=True), draft_needs(name)
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertIn(DRAFT_REASON, result.stdout)
                self.assertIn(DRAFT_REASON, result.summary)

    def test_draft_replay_after_ready_cannot_pass_without_heavy_checks(self):
        ctx = run_context("pull_request", "opened", draft=True, attempt="2")
        for response in ("false", "", "true"):
            with patch.dict(os.environ, {"BASH_FUNC_gh%%": "() { echo '" + response + "'; }"}):
                for name in ("main-pr-ci.yml", "lean-verify.yml"):
                    with self.subTest(name=name, response=response):
                        result = run_gate(self.workflows[name], ctx, draft_needs(name))
                        self.assertEqual(result.returncode == 0, response == "true", result.stderr)

    def test_a_draft_gate_still_fails_a_failed_light_job(self):
        for name in ("main-pr-ci.yml", "lean-verify.yml"):
            with self.subTest(workflow=name):
                ctx = run_context("pull_request", "opened", draft=True)
                self.assertNotEqual(
                    run_gate(self.workflows[name], ctx, draft_needs(name, light="failure")).returncode, 0
                )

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
        for name in ("lean-verify.yml",):
            for heavy in ("success", "failure", "cancelled"):
                with self.subTest(workflow=name, heavy=heavy):
                    result = run_gate(self.workflows[name], ctx, draft_needs(name, heavy=heavy))
                    self.assertNotEqual(result.returncode, 0)

    def test_a_draft_with_no_heavy_job_due_passes_without_the_draft_notice(self):
        ctx = run_context("pull_request", "opened", draft=True)
        for name in ("lean-verify.yml",):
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
                self.assertEqual(
                    bool(evaluate(fmt["if"], run_context("pull_request", "opened", draft=draft))), expected
                )
        for event in ("merge_group", "push"):
            with self.subTest(event=event):
                self.assertFalse(evaluate(fmt["if"], run_context(event)))

    def test_a_ready_pr_does_not_pass_with_the_heavy_jobs_skipped(self):
        for name in ("main-pr-ci.yml", "lean-verify.yml"):
            for action in ("ready_for_review", "synchronize"):
                with self.subTest(workflow=name, action=action):
                    ctx = run_context("pull_request", action, draft=False)
                    result = run_gate(self.workflows[name], ctx, draft_needs(name))
                    self.assertNotEqual(result.returncode, 0)
                    self.assertNotIn(DRAFT_REASON, result.stdout + result.summary)

    def test_dropping_the_draft_guard_puts_a_draft_back_on_the_self_hosted_runners(self):
        # Negative control: the guards each heavy job carries, its `if`, the Ready
        # clause of its runs-on route (#1319) and the guard of the first job, keep
        # a Draft off the self-hosted runners.
        guard = "&& !(github.event_name == 'pull_request' && github.event.pull_request.draft)"
        route_guard = "\n        && !github.event.pull_request.draft"
        for name in HEAVY_WORKFLOWS:
            with self.subTest(workflow=name):
                text = (WORKFLOWS / name).read_text(encoding="utf-8")
                self.assertIn(guard, text)
                self.assertIn(route_guard, text)
                unguarded = parse(text.replace(guard, "").replace(route_guard, "").replace(READY_GUARD, "always()"))
                started = started_jobs(unguarded, run_context("pull_request", "opened", draft=True))
                self.assertNotEqual(self_hosted(started), [])


LABELER_CONFIG = ROOT / ".github" / "labeler.yml"
LABELER_PIN = "actions/github-script@3a2844b7e9c422d3c10d287c895573f7108da1b3"
LABELER_GLOBS = {
    "area:actor-classic": [
        "crates/actor/bundle/**",
        "crates/actor/kernel/**",
        "crates/actor/domain/**",
        "crates/actor/port/**",
        "crates/actor/adaptor-*/**",
        "crates/actor/testkit/**",
    ],
    "area:actor-typed": [
        "crates/actor-typed/kernel/**",
        "crates/actor-typed/domain/**",
        "crates/actor-typed/testkit/**",
    ],
    "area:stream": ["crates/stream/**", "crates/stream-typed/**"],
    "area:remote": ["crates/remote/**"],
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
        ".github/workflows/nightly-release.yml",
        "tools/xtask/specs/boundary/release_path_boundary.qnt",
        "scripts/check_crate_packaging.py",
    ],
    "ci": [".github/**", "tools/xtask/**", "scripts/**", "renovate.json", "deny.toml"],
    "documentation": ["docs/**", "website/**", "**/*.md"],
}
# The pre-v5 schema: a bare glob list per label. v5 and later read it as no match at all.
LABELER_V4_CONFIG = """
area:stream:
  - 'crates/stream/**'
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


def run_labeler(
    paths,
    *,
    existing=(),
    concurrent=(),
    runs=1,
    override=None,
    current=None,
    numbers=(42,),
    scheduled=False,
    sibling=False,
    base="main",
):
    workflow = parse((WORKFLOWS / "labeler.yml").read_text(encoding="utf-8"))
    script = workflow["jobs"]["label"]["steps"][0]["with"]["script"]
    inputs = dict(
        config=LABELER_CONFIG.read_text(),
        paths=paths,
        existing=existing,
        concurrent=concurrent,
        runs=runs,
        override=override,
        current=current,
        numbers=numbers,
        scheduled=scheduled,
        sibling=sibling,
        base=base,
    )
    program = (
        LABELER_API
        + script
        + """
}
(async () => {
  for (let i = 0; i < runs; i++) await label();
  process.stdout.write(JSON.stringify({labels: [...labels].sort(), writes}));
})();
"""
    )
    result = subprocess.run(
        ["node", "-e", program], input=json.dumps(inputs), text=True, stdout=subprocess.PIPE, check=True
    )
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
        if (
            job.get("if")
            != "${{ github.event_name == 'schedule' || (github.event.workflow_run.event == 'pull_request' && endsWith(github.event.workflow_run.display_title, ' Ready')) }}"
        ):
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
            "crates/actor/kernel/src/lib.rs": {"area:actor-classic"},
            "crates/actor/adaptor-tokio/src/lib.rs": {"area:actor-classic"},
            "crates/actor-typed/kernel/src/lib.rs": {"area:actor-typed"},
            "crates/stream-typed/kernel/src/lib.rs": {"area:stream"},
            "crates/remote/kernel/src/lib.rs": {"area:remote"},
            "crates/actor/kernel/specs/lifecycle.qnt": {"area:actor-classic", "area:formal-verification"},
            "specs/actor/mailbox.qnt": {"area:formal-verification"},
            ".github/release-gate.py": {"area:release", "ci"},
            ".github/workflows/labeler.yml": {"ci"},
            "README.md": {"documentation"},
            "crates/remote/bundle/README.md": {"area:remote", "documentation"},
            ".hidden/.notes.md": {"documentation"},
            "tools/xtask/specs/boundary/release_path_boundary.qnt": {"area:formal-verification", "area:release", "ci"},
            "crates/actor/adaptor-a/b/src/lib.rs": {"area:actor-classic"},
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
        self.assertEqual(source["on"]["pull_request"], {"types": [*DEFAULT_PR_TYPES, "ready_for_review"]})


class ReleaseWorkflowTriggers(unittest.TestCase):
    def test_lib_bump_version_pushes_tags_and_preserves_main_pushes(self):
        workflow = load("lib-bump-version.yml")
        self.assertEqual(workflow["env"]["PUSH_RELEASE_TAG"], "true")
        self.assertEqual(workflow["permissions"], {})
        self.assertEqual(sorted(workflow["on"]), ["push", "workflow_dispatch"])
        self.assertEqual(workflow["on"]["push"]["branches"], ["main"])
        self.assertTrue(workflow["on"]["workflow_dispatch"]["inputs"]["draft"]["default"])
        self.assertIs(workflow["concurrency"]["cancel-in-progress"], False)

        group = workflow["concurrency"]["group"]
        push_ctx = {"github": {"event_name": "push", "sha": PR_HEAD, "run_id": "100"}, "inputs": {}}
        dispatch_ctx = {
            "github": {"event_name": "workflow_dispatch", "sha": PR_HEAD, "run_id": "200"},
            "inputs": {"version": "0.1.0", "draft": True},
        }
        self.assertEqual(evaluate(group, push_ctx), f"lib-bump-version-push-{PR_HEAD}")
        self.assertEqual(evaluate(group, dispatch_ctx), "lib-bump-version-dispatch-200")
        self.assertEqual(workflow["jobs"]["tag-release"]["permissions"], {"contents": "read", "pull-requests": "read"})

    def test_lib_release_isolates_oidc_in_the_release_environment(self):
        workflow = load("lib-release.yml")
        self.assertEqual(workflow["env"]["PUSH_RELEASE_TAG"], "true")
        self.assertEqual(workflow["env"]["PUBLISH_CRATES_IO"], "true")
        self.assertEqual(workflow["permissions"], {})
        self.assertEqual(sorted(workflow["on"]), ["push", "workflow_dispatch"])
        self.assertEqual(workflow["on"]["push"], {"tags": ["v*.*.*", "!v*-*"]})
        self.assertIs(workflow["concurrency"]["cancel-in-progress"], False)

        group = workflow["concurrency"]["group"]
        tag_ctx = {"github": {"event_name": "push", "ref_name": "v0.1.0", "run_id": "300"}, "inputs": {"tag": ""}}
        resume_ctx = {
            "github": {"event_name": "workflow_dispatch", "ref_name": "main", "run_id": "301"},
            "inputs": {"tag": "v0.1.0"},
        }
        rehearsal_ctx = {
            "github": {"event_name": "workflow_dispatch", "ref_name": "main", "run_id": "302"},
            "inputs": {"tag": ""},
        }
        self.assertEqual(evaluate(group, tag_ctx), "lib-release-tag-v0.1.0")
        self.assertEqual(evaluate(group, resume_ctx), "lib-release-tag-v0.1.0")
        self.assertEqual(evaluate(group, rehearsal_ctx), "lib-release-rehearsal-302")

        jobs = workflow["jobs"]
        self.assertEqual(jobs["package"]["permissions"], {"contents": "read", "pull-requests": "read"})
        self.assertEqual(jobs["semver-checks"]["permissions"], {"contents": "read"})
        self.assertIs(jobs["semver-checks"]["continue-on-error"], True)
        self.assertEqual(jobs["publish"]["permissions"], {"contents": "read", "id-token": "write"})
        environments = {name: job["environment"] for name, job in jobs.items() if "environment" in job}
        self.assertEqual(environments, {"publish": "release"})
        # publish-loop ends by itself after 60 minutes, and 30 stay for the other steps and the revocation.
        publish = jobs["publish"]
        # The only job with id-token: write runs the scripts and the local action of the sealed commit, not of main.
        checkouts = [step["with"]["ref"] for step in publish["steps"] if "checkout@" in step.get("uses", "")]
        self.assertEqual(checkouts, ["${{ needs.package.outputs.sha }}"])
        *_, publish_loop, revocation = publish["steps"]
        self.assertIn("--deadline 3600", publish_loop["run"])
        self.assertIn("revoke-tokens", revocation["run"])
        self.assertEqual(revocation["if"], "${{ always() }}")
        self.assertEqual(publish["timeout-minutes"], 90)
        self.assertEqual([step["timeout-minutes"] for step in publish["steps"]], [5, 10, 3, 3, 62, 3])
        self.assertEqual(jobs["confirm"]["permissions"], {"contents": "read"})
        self.assertEqual(jobs["github-release"]["permissions"], {"contents": "write"})
        self.assertEqual(jobs["docs-deploy"]["permissions"], {"contents": "read"})


class MqConcurrencyTriggers(unittest.TestCase):
    def test_mq_concurrency_is_scoped_and_privilege_separated(self):
        import tomllib

        workflow = load("mq-concurrency.yml")
        events = workflow["on"]
        self.assertEqual(set(events), {"workflow_run", "schedule", "workflow_dispatch"})
        self.assertNotIn("merge_group", events)
        self.assertNotIn("pull_request_target", events)
        self.assertEqual(
            events["workflow_run"],
            {"workflows": ["Merge Line", "Main Smoke"], "types": ["completed"], "branches": ["main"]},
        )
        self.assertEqual(load("merge-line.yml")["name"], "Merge Line")
        self.assertEqual(load("main-smoke.yml")["name"], "Main Smoke")
        self.assertEqual(events["schedule"], [{"cron": "*/5 * * * *"}])
        # Concurrency must live on the gated `tune` job (not workflow-level) so cancelled or
        # skipped `workflow_run` events never enter `mq-concurrency` and displace a pending tuner.
        self.assertNotIn("concurrency", workflow)
        self.assertEqual(workflow["permissions"], {})

        job = workflow["jobs"]["tune"]
        self.assertEqual(job["concurrency"], {"group": "mq-concurrency", "cancel-in-progress": False})
        self.assertEqual(job["runs-on"], LIGHT_LABELS)
        self.assertEqual(job["permissions"], {"contents": "read"})
        self.assertIn("github.ref == 'refs/heads/main'", job["if"])
        self.assertIn("github.repository == 'fraktor-io/fraktor-rs'", job["if"])
        self.assertIn("github.event.workflow_run.head_repository.full_name == github.repository", job["if"])
        self.assertIn("github.event.workflow_run.conclusion != 'cancelled'", job["if"])

        def eval_tune_if(
            event_name: str,
            ref: str = "refs/heads/main",
            repo: str = REPOSITORY,
            head_repo: str = REPOSITORY,
            conclusion: str = "success",
        ) -> bool:
            ctx = {
                "github": {
                    "event_name": event_name,
                    "ref": ref,
                    "repository": repo,
                    "event": {"workflow_run": {"head_repository": {"full_name": head_repo}, "conclusion": conclusion}},
                }
            }
            return bool(evaluate(job["if"], ctx))

        self.assertTrue(eval_tune_if("schedule"))
        self.assertTrue(eval_tune_if("workflow_dispatch"))
        self.assertTrue(eval_tune_if("workflow_run"))
        self.assertFalse(eval_tune_if("workflow_run", conclusion="cancelled"))
        self.assertFalse(eval_tune_if("workflow_run", head_repo="fork/fraktor-rs"))
        self.assertFalse(eval_tune_if("workflow_dispatch", ref="refs/heads/feat"))
        self.assertFalse(eval_tune_if("schedule", repo="fork/fraktor-rs"))

        uses_steps = [step for step in job["steps"] if "uses" in step]
        self.assertEqual(len(uses_steps), 3)
        checkout, shadow_token, act_token = uses_steps
        for step in uses_steps:
            self.assertRegex(step["uses"], r"@[a-f0-9]{40}$")
        self.assertEqual(checkout["with"]["ref"], "refs/heads/main")
        self.assertFalse(checkout["with"]["persist-credentials"])

        # Every local path dependency outside tools/xtask must be included in sparse-checkout
        # (cone mode automatically includes root files like rust-toolchain.toml).
        sparse = {line.strip() for line in checkout["with"]["sparse-checkout"].splitlines() if line.strip()}
        self.assertIn("tools/xtask", sparse)
        self.assertNotIn("rust-toolchain.toml", sparse)
        visited: set[Path] = set()
        external_deps: set[str] = set()

        def scan_manifest(manifest: Path) -> None:
            resolved = manifest.resolve()
            if resolved in visited:
                return
            visited.add(resolved)
            data = tomllib.loads(resolved.read_text(encoding="utf-8"))
            base = resolved.parent
            for member in data.get("workspace", {}).get("members", []):
                scan_manifest(base / member / "Cargo.toml")
            sections = [data] + list(data.get("target", {}).values())
            for container in sections:
                for key in ("dependencies", "dev-dependencies", "build-dependencies"):
                    for spec in container.get(key, {}).values():
                        if isinstance(spec, dict) and "path" in spec:
                            dep_dir = (base / spec["path"]).resolve()
                            rel = dep_dir.relative_to(ROOT).as_posix()
                            if not rel.startswith("tools/xtask"):
                                external_deps.add(rel)
                            scan_manifest(dep_dir / "Cargo.toml")

        scan_manifest(ROOT / "tools/xtask/Cargo.toml")
        for dep in sorted(external_deps):
            self.assertIn(
                dep, sparse, f"external path dependency {dep} missing from mq-concurrency.yml sparse-checkout"
            )

        mode_step = next(step for step in job["steps"] if step.get("id") == "mode")
        self.assertEqual(mode_step["env"]["RAW_MODE"], "${{ vars.MQ_CONCURRENCY_MODE }}")
        with tempfile.TemporaryDirectory() as tmp:
            out_file = Path(tmp) / "output"
            for raw_mode, expected in (
                ("", "shadow"),
                ("   ", "shadow"),
                ("shadow", "shadow"),
                (" shadow ", "shadow"),
                ("act", "act"),
                ("  act\t", "act"),
            ):
                out_file.write_text("", encoding="utf-8")
                res = subprocess.run(
                    ["bash", "-e", "-c", mode_step["run"]],
                    env={**os.environ, "RAW_MODE": raw_mode, "GITHUB_OUTPUT": str(out_file)},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(res.returncode, 0, f"{raw_mode!r}: {res.stderr}")
                self.assertEqual(out_file.read_text(encoding="utf-8").strip(), f"value={expected}")
            for bad_mode in ("typo", "ACT", "Shadow"):
                out_file.write_text("", encoding="utf-8")
                res = subprocess.run(
                    ["bash", "-e", "-c", mode_step["run"]],
                    env={**os.environ, "RAW_MODE": bad_mode, "GITHUB_OUTPUT": str(out_file)},
                    capture_output=True,
                    text=True,
                )
                self.assertNotEqual(res.returncode, 0, f"expected fail-closed on {bad_mode!r}")

        self.assertEqual(shadow_token["if"], "${{ steps.mode.outputs.value == 'shadow' }}")
        self.assertTrue(shadow_token.get("continue-on-error"))
        self.assertEqual(shadow_token["with"]["app-id"], "${{ vars.MERGE_LINE_APP_ID }}")
        self.assertEqual(shadow_token["with"]["private-key"], "${{ secrets.MERGE_LINE_APP_PRIVATE_KEY }}")
        shadow_perms = {k: v for k, v in shadow_token["with"].items() if k.startswith("permission-")}
        self.assertEqual(shadow_perms, {"permission-administration": "read", "permission-actions": "read"})
        shadow_env_perms = {
            k: v for k, v in (shadow_token.get("env") or {}).items() if k.startswith("INPUT_PERMISSION-")
        }
        self.assertEqual(shadow_env_perms, {})

        self.assertEqual(act_token["if"], "${{ steps.mode.outputs.value == 'act' }}")
        self.assertNotIn("continue-on-error", act_token)
        self.assertEqual(act_token["with"]["app-id"], "${{ vars.MERGE_LINE_APP_ID }}")
        self.assertEqual(act_token["with"]["private-key"], "${{ secrets.MERGE_LINE_APP_PRIVATE_KEY }}")
        act_perms = {k: v for k, v in act_token["with"].items() if k.startswith("permission-")}
        self.assertEqual(act_perms, {"permission-administration": "write", "permission-actions": "read"})
        act_env_perms = {k: v for k, v in (act_token.get("env") or {}).items() if k.startswith("INPUT_PERMISSION-")}
        self.assertEqual(act_env_perms, {"INPUT_PERMISSION-ACTIONS-VARIABLES": "write"})

        run_step = job["steps"][-1]
        self.assertEqual(
            run_step["run"], "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- mq-concurrency"
        )
        self.assertEqual(
            run_step["env"]["GH_TOKEN"],
            "${{ steps.mode.outputs.value == 'act' && steps.app_act.outputs.token || steps.app_shadow.outputs.token }}",
        )
        self.assertEqual(run_step["env"]["GITHUB_EVENT_NAME"], "${{ github.event_name }}")
        self.assertEqual(run_step["env"]["MQ_CONCURRENCY_MODE"], "${{ steps.mode.outputs.value }}")
        self.assertEqual(
            run_step["env"]["MQ_CONCURRENCY_SCALE_UP_COOLDOWN_SECS"],
            "${{ vars.MQ_CONCURRENCY_SCALE_UP_COOLDOWN_SECS }}",
        )
        self.assertEqual(run_step["env"]["MQ_CONCURRENCY_UP_STREAK"], "${{ vars.MQ_CONCURRENCY_UP_STREAK }}")

        # Sibling workflows sharing the same GitHub App must never request administration write or variables write
        # scope. merge-line.yml forbids administration completely; draft-ready.yml permits only read-only
        # permission-administration: read for fraktor-pr runner headroom inspection (#2106).
        merge_line_text = (WORKFLOWS / "merge-line.yml").read_text(encoding="utf-8")
        self.assertNotIn("permission-administration", merge_line_text, "merge-line.yml")
        self.assertNotIn("INPUT_PERMISSION-ACTIONS-VARIABLES", merge_line_text, "merge-line.yml")

        draft_ready_text = (WORKFLOWS / "draft-ready.yml").read_text(encoding="utf-8")
        self.assertNotIn("permission-administration: write", draft_ready_text, "draft-ready.yml")
        self.assertNotIn("INPUT_PERMISSION-ADMINISTRATION", draft_ready_text, "draft-ready.yml")
        self.assertNotIn("INPUT_PERMISSION-ACTIONS-VARIABLES", draft_ready_text, "draft-ready.yml")
        draft_ready = load("draft-ready.yml")
        for job_cfg in draft_ready["jobs"].values():
            for step in job_cfg.get("steps", []):
                step_with = step.get("with") or {}
                if "permission-administration" in step_with:
                    self.assertEqual(
                        step_with["permission-administration"],
                        "read",
                        f"draft-ready.yml step {step.get('id') or step.get('name')} must only request read administration",
                    )

    def test_mq_concurrency_requests_actions_read_only(self):
        workflow = load("mq-concurrency.yml")
        steps = workflow["jobs"]["tune"]["steps"]
        token_steps = {step["id"]: step for step in steps if step.get("id") in {"app_shadow", "app_act"}}
        self.assertEqual(set(token_steps), {"app_shadow", "app_act"})
        for step_id, step in token_steps.items():
            with_map = step.get("with") or {}
            env_map = step.get("env") or {}
            self.assertEqual(with_map.get("permission-actions"), "read", step_id)
            self.assertNotEqual(with_map.get("permission-actions"), "write", step_id)
            self.assertNotIn("INPUT_PERMISSION-ACTIONS", env_map, step_id)
        raw_text = (WORKFLOWS / "mq-concurrency.yml").read_text(encoding="utf-8")
        self.assertNotIn("permission-actions: write", raw_text)


class PerCrateCheckConcurrency(unittest.TestCase):
    def test_each_run_gets_distinct_concurrency_group(self):
        workflow = load("per-crate-check.yml")
        concurrency = workflow["concurrency"]
        self.assertIs(concurrency["cancel-in-progress"], False)
        group = concurrency["group"]

        dispatch_one = context("workflow_dispatch", {}, 5001)
        dispatch_two = context("workflow_dispatch", {}, 5002)
        scheduled = context("schedule", {}, 5003)
        rerun = context("workflow_dispatch", {}, 5001)
        rerun["github"]["run_attempt"] = "2"

        groups = {
            evaluate(group, dispatch_one),
            evaluate(group, dispatch_two),
            evaluate(group, scheduled),
            evaluate(group, rerun),
        }
        self.assertEqual(len(groups), 4, groups)


def issue_labeler_workflow_errors(workflow: dict) -> list[str]:
    """issue-labeler.yml uses minimal issue permissions, builds from main, and never interpolates issue text (#748)."""
    errors = []
    on = workflow["on"] or {}
    if on != {"issues": {"types": ["opened", "edited", "reopened"]}, "schedule": [{"cron": "53 * * * *"}]}:
        errors.append(f"unexpected triggers {on}")
    if workflow.get("permissions") != {}:
        errors.append("workflow permissions are not empty")
    concurrency = workflow.get("concurrency") or {}
    if concurrency.get("group") != "issue-labeler-${{ github.event.issue.number || 'schedule' }}":
        errors.append(f"unexpected concurrency group {concurrency.get('group')!r}")
    if concurrency.get("cancel-in-progress") is not False:
        errors.append("concurrency cancel-in-progress is not false")
    jobs = workflow.get("jobs") or {}
    if len(jobs) != 1:
        errors.append(f"{len(jobs)} jobs, not one")
    for name, job in jobs.items():
        if job.get("permissions") != {"contents": "read", "issues": "write"}:
            errors.append(f"{name}: permissions are not contents: read and issues: write")
        if job.get("runs-on") != "ubuntu-latest":
            errors.append(f"{name}: runs on {job.get('runs-on')!r}, not ubuntu-latest")
        if not isinstance(job.get("timeout-minutes"), int) or job["timeout-minutes"] > 15:
            errors.append(f"{name}: timeout-minutes is not at most 15")
        steps = job.get("steps") or []
        saw_checkout = False
        for step in steps:
            uses = str(step.get("uses", ""))
            if uses and not re.fullmatch(r"[^@]+@[0-9a-f]{40}", uses):
                errors.append(f"{name}: {uses} is not pinned to a 40-character SHA")
            if uses.lower().startswith("actions/checkout@"):
                saw_checkout = True
                with_cfg = step.get("with") or {}
                if with_cfg.get("ref") != "refs/heads/main":
                    errors.append(f"{name}: checkout ref is not refs/heads/main")
                if with_cfg.get("persist-credentials") is not False:
                    errors.append(f"{name}: checkout persist-credentials is not false")
            if "${{" in str(step.get("run", "")):
                errors.append(f"{name}: interpolates expressions into shell step")
            for env_val in (step.get("env") or {}).values():
                if "issue.title" in str(env_val) or "issue.body" in str(env_val):
                    errors.append(f"{name}: passes untrusted issue text via env")
        if not saw_checkout:
            errors.append(f"{name}: missing main checkout")
    return errors


class IssueLabelerWorkflowSafety(unittest.TestCase):
    """issue-labeler.yml keeps separate minimal issue permissions and never executes issue text (#748)."""

    def setUp(self):
        self.text = (WORKFLOWS / "issue-labeler.yml").read_text(encoding="utf-8")
        self.workflow = parse(self.text)

    def mutated(self, edit) -> list[str]:
        workflow = parse(self.text)
        edit(workflow, next(iter(workflow["jobs"].values())))
        return issue_labeler_workflow_errors(workflow)

    def test_the_workflow_keeps_every_safety_invariant(self):
        self.assertEqual(issue_labeler_workflow_errors(self.workflow), [])

    def test_wider_permissions_do_not_pass(self):
        self.assertEqual(
            self.mutated(lambda workflow, _: workflow.update({"permissions": {"issues": "write"}})),
            ["workflow permissions are not empty"],
        )
        self.assertEqual(
            self.mutated(lambda _, job: job["permissions"].update({"pull-requests": "write"})),
            ["label: permissions are not contents: read and issues: write"],
        )

    def test_issue_text_interpolation_does_not_pass(self):
        errors = self.mutated(lambda _, job: job["steps"][-1].update({"run": "echo ${{ github.event.issue.title }}"}))
        self.assertIn("label: interpolates expressions into shell step", errors)

    def test_non_main_checkout_does_not_pass(self):
        errors = self.mutated(lambda _, job: job["steps"][0]["with"].update({"ref": "HEAD"}))
        self.assertIn("label: checkout ref is not refs/heads/main", errors)


# `gh` with one release in `state.json`. Like the real one, it shows one page of 100 assets without
# `--paginate`, applies `--jq` to each page, and refuses a second asset of the same name.
FAKE_GH = r"""#!/usr/bin/env python3
import json, os, subprocess, sys
from pathlib import Path
path, args = Path(os.environ["GH_STATE"]), sys.argv[1:]
state = json.loads(path.read_text())
state["calls"].append(" ".join(args))
option = lambda name: args[args.index(name) + 1]
code = 0
if args[:2] == ["release", "view"]:
    code = 0 if state["release"] else 1
elif args[:2] == ["release", "create"]:
    state["release"] = {"id": 5, "prerelease": "--prerelease" in args}
elif args[:2] == ["release", "upload"]:
    name = Path(args[3]).name
    if any(asset["name"] == name for asset in state["assets"]):
        code = 1
    else:
        new = {"id": 9999, "name": name, "state": "uploaded", "created_at": "2027-06-01T00:00:00Z"}
        state["assets"].insert(0, new)
elif args[0] == "api" and "--method" in args:
    number = int(args[-1].rsplit("/", 1)[1])
    state["assets"] = [asset for asset in state["assets"] if asset["id"] != number]
elif args[0] == "api":
    target = next(arg for arg in args if arg.startswith("repos/"))
    pages = [state["release"]]
    if "/assets" in target:
        pages = [state["assets"][at : at + 100] for at in range(0, max(len(state["assets"]), 1), 100)]
        pages = pages if "--paginate" in args else pages[:1]
    for page in pages:
        subprocess.run(["jq", "-r", option("--jq")], input=json.dumps(page), text=True, check=True)
path.write_text(json.dumps(state))
sys.exit(code)
"""
PUBLISHED = "itf-cache-quint-0.35.0-" + "a" * 64 + ".tar.zst"


def cached_asset(number: int, name: str | None = None, state: str = "uploaded") -> dict:
    """The asset of generation `number`. A higher number is newer."""
    created = f"2027-01-{1 + number // 1440:02}T{number // 60 % 24:02}:{number % 60:02}:00Z"
    name = name or f"itf-cache-quint-0.35.0-{number:064x}.tar.zst"
    return {"id": number, "name": name, "state": state, "created_at": created}


class ItfCachePublish(unittest.TestCase):
    """The jobs of itf-cache-publish.yml (#4112). `xtask check-workflows` pins who holds which secret."""

    def setUp(self):
        self.jobs = load("itf-cache-publish.yml")["jobs"]

    def publish(self, assets: list[dict], release: bool = True, files: tuple[str, ...] = (PUBLISHED,)) -> dict:
        """Runs the scripts of publish-mirror and returns the release afterwards."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "snapshot").mkdir()
            for name in files:
                (root / "snapshot" / name).write_bytes(b"zstd")
            (root / "gh").write_text(FAKE_GH, encoding="utf-8")
            (root / "gh").chmod(0o755)
            found = {"id": 5, "prerelease": True} if release else None
            (root / "state.json").write_text(json.dumps({"release": found, "assets": assets, "calls": []}))
            env = {
                **os.environ,
                "PATH": f"{root}{os.pathsep}{os.environ['PATH']}",
                "GH_STATE": str(root / "state.json"),
                "GITHUB_REPOSITORY": REPOSITORY,
                "GITHUB_SHA": PR_HEAD,
                "GITHUB_OUTPUT": str(root / "output"),
                "SNAPSHOT": str(root / "snapshot"),
                "RELEASE_TAG": self.jobs["publish-mirror"]["env"]["RELEASE_TAG"],
            }
            (root / "output").touch()
            ok = True
            for step in self.jobs["publish-mirror"]["steps"][1:]:
                output = (root / "output").read_text()
                if "if" in step:
                    self.assertEqual(step["if"], "steps.upload.outputs.release != ''")
                    if not output:
                        continue
                    env |= {"RELEASE": output.strip().removeprefix("release="), "KEEP": step["env"]["KEEP"]}
                run = subprocess.run(["bash", "-e", "-c", step["run"]], env=env, capture_output=True, text=True)
                if run.returncode != 0:
                    ok = False
                    break
            return {**json.loads((root / "state.json").read_text()), "ok": ok}

    def test_the_first_run_creates_the_prerelease(self):
        after = self.publish([], release=False)
        self.assertTrue(after["ok"] and after["release"]["prerelease"])
        self.assertEqual([asset["name"] for asset in after["assets"]], [PUBLISHED])

    def test_an_asset_that_exists_is_not_sent_again(self):
        # Behind the first page, and with more than 300 others, which stay as well.
        assets = [cached_asset(number) for number in range(1, 320)] + [cached_asset(0, PUBLISHED)]
        after = self.publish(assets)
        self.assertTrue(after["ok"])
        self.assertEqual(after["assets"], assets)
        self.assertFalse([call for call in after["calls"] if "upload" in call or "DELETE" in call])

    def test_an_upload_that_broke_off_is_repeated(self):
        after = self.publish([cached_asset(1, PUBLISHED, state="starter")])
        self.assertTrue(after["ok"])
        self.assertEqual([(a["id"], a["state"]) for a in after["assets"]], [(9999, "uploaded")])

    def test_only_the_newest_300_snapshots_stay(self):
        for before, deleted in ((298, []), (299, []), (300, [1]), (305, [6, 5, 4, 3, 2, 1])):
            with self.subTest(before=before):
                # The order of the list is not the order of their age.
                assets = sorted((cached_asset(n) for n in range(1, before + 1)), key=lambda a: a["id"] * 7 % 311)
                other = cached_asset(0, "itf-cache-latest.tar.zst")
                after = self.publish([*assets, other])
                self.assertTrue(after["ok"])
                gone = [int(call.rsplit("/", 1)[1]) for call in after["calls"] if "DELETE" in call]
                self.assertEqual(gone, deleted)
                self.assertIn(PUBLISHED, [asset["name"] for asset in after["assets"]])
                self.assertIn(other, after["assets"])

    def test_an_unexpected_artifact_is_not_published(self):
        for files in ((), (PUBLISHED, "x.tar.zst"), ("x.tar.zst",), (PUBLISHED.replace("a" * 64, "a" * 63),)):
            with self.subTest(files=files):
                after = self.publish([], files=files)
                self.assertFalse(after["ok"])
                self.assertEqual(after["assets"], [])

    def test_the_address_and_its_bare_host_are_masked(self):
        scripts = []
        for job in ("publish-s3", "round-trip-s3"):
            scripts += [step["run"] for step in self.jobs[job]["steps"] if "::add-mask::" in step.get("run", "")]
        self.assertEqual(len(scripts), 2)
        self.assertEqual(scripts[0], scripts[1])
        for endpoint, masked in {
            "http://Minio.Example:9000": {
                *("http://Minio.Example:9000", "Minio.Example:9000", "Minio.Example"),
                *("http://minio.example:9000", "minio.example:9000", "minio.example"),
            },
            "https://s3.example/": {"https://s3.example/", "s3.example"},
            "http://[2001:db8::7]:9000": {"http://[2001:db8::7]:9000", "[2001:db8::7]:9000", "[2001:db8::7]"},
        }.items():
            with self.subTest(endpoint=endpoint):
                env = {**os.environ, "ENDPOINT": endpoint}
                lines = subprocess.check_output(["bash", "-e", "-c", scripts[0]], env=env, text=True).splitlines()
                self.assertEqual({line.removeprefix("::add-mask::") for line in lines}, masked)
                self.assertTrue(all(line.startswith("::add-mask::") for line in lines))
        run = subprocess.run(["bash", "-e", "-c", scripts[0]], env={**os.environ, "ENDPOINT": ""}, capture_output=True)
        self.assertEqual(run.returncode, 1)
        self.assertIn(b"ITF_CACHE_S3_ENDPOINT is not set", run.stderr)

    def test_only_main_of_this_repository_runs_a_job(self):
        for name, job in self.jobs.items():
            for event in ("push", "workflow_dispatch"):
                with self.subTest(job=name, event=event):
                    context = ci_context(event)
                    self.assertTrue(evaluate(job["if"], context))
                    self.assertFalse(evaluate(job["if"], ci_context(event, ref="refs/heads/topic")))
                    context["github"]["repository"] = "fork/fraktor-rs"
                    self.assertFalse(evaluate(job["if"], context))

    def test_no_job_has_the_write_keys_and_the_release(self):
        for name, job in self.jobs.items():
            text = json.dumps(job)
            with self.subTest(job=name):
                self.assertEqual("secrets.ITF_CACHE_S3_RW_" in text, name == "publish-s3")
                self.assertEqual(job["permissions"]["contents"] == "write", name == "publish-mirror")
        self.assertNotIn("actions/checkout", json.dumps(self.jobs["publish-mirror"]))


class ItfCacheFetch(unittest.TestCase):
    """.github/actions/itf-cache-fetch (#4112). `xtask check-workflows` pins its steps and its callers."""

    SECRETS = ("ITF_CACHE_S3_ENDPOINT", "ITF_CACHE_S3_ACCESS_KEY_ID", "ITF_CACHE_S3_SECRET_ACCESS_KEY")

    def setUp(self):
        text = (ROOT / ".github/actions/itf-cache-fetch/action.yml").read_text(encoding="utf-8")
        self.steps = yaml.safe_load(text)["runs"]["steps"]

    def run_step(self, at: int, **env: str) -> subprocess.CompletedProcess[str]:
        script = self.steps[at]["run"]
        inherited = {name: value for name, value in os.environ.items() if not name.startswith("ITF_CACHE_")}
        return subprocess.run(["bash", "-e", "-c", script], env={**inherited, **env}, capture_output=True, text=True)

    def test_a_run_with_secrets_masks_every_form_of_the_address(self):
        run = self.run_step(1, ENDPOINT="http://Minio.Example:9000")
        self.assertEqual(run.returncode, 0, run.stderr)
        masked = [line.removeprefix("::add-mask::") for line in run.stdout.splitlines()]
        self.assertEqual(
            masked,
            [
                *("http://Minio.Example:9000", "Minio.Example:9000", "Minio.Example"),
                *("http://minio.example:9000", "minio.example:9000", "minio.example"),
            ],
        )

    def test_a_fork_has_nothing_to_mask_and_does_not_fail(self):
        run = self.run_step(1, ENDPOINT="")
        self.assertEqual((run.returncode, run.stdout, run.stderr), (0, "", ""))

    def test_the_address_is_masked_as_in_the_publishing_workflow(self):
        loop = lambda script: script[script.index("for url in") :]
        for step in load("itf-cache-publish.yml")["jobs"]["round-trip-s3"]["steps"]:
            if "::add-mask::" in step.get("run", ""):
                self.assertEqual(loop(self.steps[1]["run"]), loop(step["run"]))
                break
        else:
            self.fail("round-trip-s3 masks nothing")

    def test_only_the_trace_jobs_fetch_and_only_with_the_read_only_secrets(self):
        secrets = [f"${{{{ runner.environment == 'self-hosted' && secrets.{name} || '' }}}}" for name in self.SECRETS]
        keys = dict(zip(("endpoint", "access-key-id", "secret-access-key"), secrets, strict=True))
        routed = ("check-tests-workspace", "merge-group-tests", "itf-mbt", "kernel-no-std", "check-lints", "check-tools", "quint")
        # A runner of GitHub gets no secret and asks the public mirror alone (#4205).
        hosted = {
            ("ci.yml", "itf-cache-verify"),
            ("linux-coverage.yml", "coverage"),
            ("cargo-mutants.yml", "baseline"),
            ("cargo-mutants.yml", "shards"),
            ("ignored-tests.yml", "run"),
        }
        found = {}
        for path in sorted((ROOT / ".github/workflows").glob("*.yml")):
            # Its own tests are in the class above.
            if path.name == "itf-cache-publish.yml":
                continue
            for name, job in load(path.name)["jobs"].items():
                calls = [step for step in job.get("steps", []) if "itf-cache-fetch" in step.get("uses", "")]
                if calls:
                    found[path.name, name] = [step.get("with", {}) for step in calls]
                    self.assertEqual({step["uses"] for step in calls}, {"./.github/actions/itf-cache-fetch"})
                    self.assertEqual("self-hosted" in json.dumps(job["runs-on"]), (path.name, name) not in hosted)
        self.assertEqual(found, {**{("ci.yml", name): [keys] for name in routed}, **{job: [{}] for job in hosted}})

    def test_the_fetch_of_quint_runs_with_its_replays_and_before_code_of_packages(self):
        steps = load("ci.yml")["jobs"]["quint"]["steps"]
        at = next(at for at, step in enumerate(steps) if "itf-cache-fetch" in step.get("uses", ""))
        replay = next(step for step in steps if step.get("name") == "quint-connect MBT")
        self.assertEqual(steps[at]["if"], replay["if"])
        self.assertNotIn("npm", json.dumps(steps[:at]))

    def test_the_fetch_of_check_tools_runs_on_every_shard_and_before_code_of_packages(self):
        steps = load("ci.yml")["jobs"]["check-tools"]["steps"]
        at = next(at for at, step in enumerate(steps) if "itf-cache-fetch" in step.get("uses", ""))
        self.assertNotIn("if", steps[at])
        self.assertNotIn("npm", json.dumps(steps[:at]))

    def test_quint_is_installed_only_for_a_missing_trace_and_without_a_secret(self):
        fetch = next(at for at, step in enumerate(self.steps) if step.get("id") == "fetch")
        self.assertNotIn("npm", json.dumps(self.steps[: fetch + 1]))
        self.assertEqual(len(self.steps[fetch + 1 :]), 4)
        for step in self.steps[fetch + 1 :]:
            with self.subTest(step=step.get("name", step.get("uses"))):
                self.assertEqual(step["if"], "steps.fetch.outputs.missing != '0'")
                self.assertNotIn("inputs.", json.dumps(step))
                self.assertNotIn("env", step)

    def test_the_caller_passes_what_the_called_workflow_declares(self):
        declared = load("ci.yml")["on"]["workflow_call"]["secrets"]
        passed = load("main-pr-ci.yml")["jobs"]["ci"]["secrets"]
        self.assertEqual(set(declared), set(passed))
        for name in self.SECRETS:
            self.assertEqual(declared[name], {"required": False})
            self.assertEqual(passed[name], f"${{{{ secrets.{name} }}}}")


class SyncFirstPartyCrates(unittest.TestCase):
    """sync-first-party-crates.yml. `xtask check-workflows` pins its steps, and its tests weaken each of them."""

    # The payload that fraktor-io/config-rs#29 sends.
    RELEASE = {
        "source_repo": "fraktor-io/config-rs",
        "version": "0.5.0",
        "crates": [
            "fraktor-config-domain",
            "fraktor-config-port",
            "fraktor-config-kernel",
            "fraktor-config-adaptor-std",
            "fraktor-config",
        ],
    }

    def setUp(self):
        self.workflow = load("sync-first-party-crates.yml")
        self.steps = self.workflow["jobs"]["sync"]["steps"]

    def runs(self) -> dict[str, dict]:
        """The contexts of a run for the event and of a run by hand, for the same release."""
        action = self.workflow["on"]["repository_dispatch"]["types"][0]
        # `evaluate` has no toJSON, so the payload carries its result.
        payload = {**self.RELEASE, "crates_json": json.dumps(self.RELEASE["crates"])}
        event = context("repository_dispatch", {"action": action, "client_payload": payload}, 1)
        by_hand = context("workflow_dispatch", {}, 2)
        by_hand["inputs"] = {**self.RELEASE, "crates": json.dumps(self.RELEASE["crates"])}
        return {"event": event, "by hand": by_hand}

    def test_the_event_and_a_run_by_hand_give_the_same_request(self):
        readers = [step for step in self.steps if "SOURCE_REPO" in step.get("env", {})]
        self.assertEqual([step["run"].split()[-1] for step in readers], ["prepare", "propose"])
        for name, ctx in self.runs().items():
            for step in readers:
                with self.subTest(name, step=step["run"].split()[-1]):
                    payload_crates = "github.event.client_payload.crates"
                    crates = step["env"]["CRATES"].replace(f"toJSON({payload_crates})", f"{payload_crates}_json")
                    expressions = {**step["env"], "CRATES": crates}
                    env = {key: evaluate(expressions[key], ctx) for key in ("SOURCE_REPO", "VERSION", "CRATES")}
                    self.assertEqual({**env, "CRATES": json.loads(env["CRATES"])}, {
                        "SOURCE_REPO": self.RELEASE["source_repo"],
                        "VERSION": self.RELEASE["version"],
                        "CRATES": self.RELEASE["crates"],
                    })

    def test_the_form_offers_the_crates_of_a_release(self):
        inputs = self.workflow["on"]["workflow_dispatch"]["inputs"]
        self.assertEqual(json.loads(inputs["crates"]["default"]), self.RELEASE["crates"])
        self.assertEqual(inputs["source_repo"]["default"], self.RELEASE["source_repo"])

    def test_runs_for_one_source_wait_for_each_other(self):
        concurrency = self.workflow["concurrency"]
        self.assertIs(concurrency["cancel-in-progress"], False)
        prefix, source = re.fullmatch(r"([a-z-]+)(\$\{\{.*\}\})", concurrency["group"]).groups()
        self.assertEqual(prefix, "sync-first-party-crates-")
        self.assertEqual({evaluate(source, ctx) for ctx in self.runs().values()}, {self.RELEASE["source_repo"]})
        self.assertEqual(evaluate(source, context("workflow_dispatch", {}, 3)), "manual")

    def test_without_its_app_it_warns_and_does_nothing(self):
        for app, configured in (("", False), ("12345", True)):
            with self.subTest(app=app), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp) / "output"
                output.touch()
                env = {**os.environ, "APP_ID": app, "GITHUB_OUTPUT": str(output)}
                run = subprocess.run(["bash", "-e", "-c", self.steps[0]["run"]], env=env, capture_output=True, text=True)
                self.assertEqual(run.returncode, 0, run.stderr)
                self.assertEqual(output.read_text(), "configured=true\n" if configured else "")
                self.assertEqual(run.stdout.startswith("::warning::"), not configured)
        # A step that is skipped has no outputs, so the last two are skipped as well.
        skipped = {"steps": {"config": {"outputs": {}}, "prepare": {"outputs": {}}}}
        for step in self.steps[1:]:
            self.assertFalse(evaluate(step["if"], {**context("workflow_dispatch", {}, 4), **skipped}))


if __name__ == "__main__":
    unittest.main()
