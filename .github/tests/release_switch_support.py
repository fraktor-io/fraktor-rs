# SPDX-License-Identifier: Apache-2.0
"""Run the switches of lib-release.yml: its job conditions and the real scripts of its steps, offline."""

from __future__ import annotations

import os
import re
import subprocess
import sys
import tempfile
import textwrap
from collections.abc import Callable
from functools import cache
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts"))
from gha_expr import evaluate, truthy

CRATES_IO_JOBS = ("publish", "confirm", "docs-deploy")
PACKAGE_STEP = "Package .crate archives and seal pre-build SHA-256 manifest"
RELEASE_STEP = "Create GitHub Release and attach release-manifest.json"
UPLOAD_STEP = "Exchange OIDC token and run idempotent --no-verify publish loop"
REVOKE_STEP = "Revoke the crates.io tokens that are left"
GUARDED_STEPS = {
    "Verify sealed SHA-256 manifest and .crate archives before publishing": "Refusing to publish",
    UPLOAD_STEP: "Refusing to mint OIDC token",
    "Record post-confirm documentation deploy hook state": "Refusing to run post-confirm docs hook",
}
# The commit that the package job resolved from the tag and sealed.
RELEASE_REF = "${{ needs.package.outputs.sha }}"
STATUS_FUNCTION = re.compile(r"\b(?:always|cancelled|success|failure)\s*\(\s*\)")
BLOCK_SCALAR = re.compile(r"[|>][-+]?")
NIGHTLY_TAG = "v0.1.0-nightly.20261227-12"
NIGHTLY_PLAN_STEP = "Find the commits since the newest tag"
NIGHTLY_RELEASE_STEP = "Create the tag and its GitHub pre-release"
# What a nightly must never reach: archives, crates.io, OIDC, other secrets, and commits.
NIGHTLY_FORBIDDEN = ("cargo package", "cargo publish", "crates-io.py", "id-token", "secrets.", "set-version", "git ")
TAG_TOKEN_STEP = "Create GitHub App token for release tag"
TAG_PUSH_STEP = "Push verified release tag"
APP_TOKEN_ACTION = "actions/create-github-app-token@f418cff399f7aef4c2f0ad47e25ca7a6abbdd6fc"
# The whole `with` of the token step: any other permission is one too many for a tag push.
TAG_TOKEN_INPUTS = {
    "app-id: ${{ vars.MERGE_LINE_APP_ID }}",
    "private-key: ${{ secrets.MERGE_LINE_APP_PRIVATE_KEY }}",
    "permission-contents: write",
}
# On a push, git asks the askpass helper for the user name and the password.
GIT_PUSH_STUB = """case " $* " in *" push "*)
  printf 'login=%s:%s\\n' "$("$GIT_ASKPASS" 'Username for x')" "$("$GIT_ASKPASS" 'Password for x')" >> "$CALLS" ;;
esac"""
STUB = '#!/bin/sh\nprintf "%s\\n" "$(basename "$0")" "$@" >> "$CALLS"\n'


def field(text: str, key: str, indent: int) -> str | None:
    """The scalar at `key:` on `indent`, with a block scalar dedented."""
    lines = text.splitlines()
    for idx, line in enumerate(lines):
        if not line.startswith(" " * indent + key + ":"):
            continue
        value = line.split(":", 1)[1].strip()
        if not BLOCK_SCALAR.fullmatch(value):
            return value
        body = []
        for sub in lines[idx + 1 :]:
            if sub.strip() and len(sub) - len(sub.lstrip()) <= indent:
                break
            body.append(sub)
        return textwrap.dedent("\n".join(body)).strip() + "\n"
    return None


def step_text(workflow: str, name: str) -> str:
    """The text of the step called `name`."""
    start = workflow.index(f"      - name: {name}\n")
    end = workflow.find("\n      - ", start + 1)
    return workflow[start : end if end != -1 else None]


def step_script(workflow: str, name: str) -> str:
    """The run script of the step called `name`."""
    script = field(step_text(workflow, name), "run", 8)
    if script is None:
        raise ValueError(f"step {name!r} has no run script")
    return script


def run_script(script: str, env: dict[str, str], stubs: dict[str, str]) -> tuple[int, str, list[str]]:
    """Run a step script with stub commands; return its exit code, output, and the calls of the stubs."""
    code, output, calls = _run_script(script, tuple(env.items()), tuple(stubs.items()))
    return code, output, list(calls)


@cache
def _run_script(
    script: str, env: tuple[tuple[str, str], ...], stubs: tuple[tuple[str, str], ...]
) -> tuple[int, str, tuple[str, ...]]:
    # The result depends on the arguments only, so a broken workflow reruns only the scripts it changes.
    with tempfile.TemporaryDirectory() as tmp:
        work = Path(tmp)
        bin_dir = work / "bin"
        bin_dir.mkdir()
        for name, body in stubs:
            stub = bin_dir / name
            stub.write_text(STUB + body + "\n", encoding="utf-8")
            stub.chmod(0o755)
        calls = work / "calls"
        calls.touch()
        proc = subprocess.run(
            ["bash", "--noprofile", "--norc", "-eo", "pipefail", "-c", script],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=False,
            env={
                "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
                "HOME": tmp,
                "CALLS": str(calls),
                "RUNNER_TEMP": tmp,
                "GITHUB_OUTPUT": str(work / "output"),
                "GITHUB_STEP_SUMMARY": str(work / "summary"),
                "GITHUB_REPOSITORY": "fraktor-io/fraktor-rs",
                "GITHUB_SHA": "a" * 40,
                **dict(env),
            },
        )
        output = work / "output"
        written = output.read_text(encoding="utf-8") if output.exists() else ""
        return proc.returncode, proc.stderr + written, tuple(calls.read_text(encoding="utf-8").splitlines())


def package_outputs(workflow: str, switches: dict[str, str], tag: str = "v0.1.0") -> dict[str, str]:
    """The outputs of the package job after its real resolve step ran for a pushed `tag`."""
    event = {"EVENT_NAME": "push", "REF_NAME": tag, "INPUT_TAG": "", "RUN_ID": "1", "RUN_ATTEMPT": "1"}
    script = step_script(workflow, "Resolve release mode and candidate commit")
    code, written, _calls = run_script(script, {**switches, **event}, {"git": "echo " + "b" * 40})
    if code:
        raise ValueError(f"resolve step failed: {written}")
    values = dict(line.split("=", 1) for line in written.splitlines() if "=" in line)
    declared = re.findall(r"^      ([a-z-]+): \$\{\{ steps\.resolve\.outputs\.([a-z-]+) \}\}$", workflow, re.MULTILINE)
    return {name: values.get(source, "") for name, source in declared}


def started(event: str, ref: str, **inputs: bool) -> dict[str, dict]:
    """The `github` and `inputs` contexts of a run."""
    return {
        "github": {"event_name": event, "ref": ref, "ref_name": ref.split("/", 2)[2], "run_id": 7},
        "inputs": inputs,
    }


def condition_holds(condition: str, context: dict[str, dict], success: bool, failure: bool, cancelled: bool) -> bool:
    """Whether an `if` holds. As on GitHub, one without a status function also asks for success()."""
    if not success and not STATUS_FUNCTION.search(condition):
        return False
    run = {"cancelled": cancelled, "always": True, "success": success, "failure": failure}
    condition = STATUS_FUNCTION.sub(lambda m: "run." + m.group(0).split("(")[0].strip(), condition)
    return truthy(evaluate(" ".join(condition.split()), {**context, "run": run}))


def step_runs_after(workflow: str, name: str, result: str) -> bool:
    """Whether the step called `name` still runs when the steps before it ended with `result`."""
    condition = field(step_text(workflow, name), "if", 8) or "true"
    return condition_holds(condition, {}, result == "success", result == "failure", result == "cancelled")


MILESTONE_PUSH = started("push", "refs/tags/v0.1.0")


def job_runs(
    text: str,
    needs: set[str],
    ancestors: set[str],
    results: dict[str, str],
    outputs: dict[str, str],
    cancelled: bool,
    run: dict[str, dict] = MILESTONE_PUSH,
) -> bool:
    """Whether the `if` of a job holds."""
    success = not cancelled and all(results[job] == "success" for job in ancestors)
    failure = any(results[job] == "failure" for job in ancestors)
    outputs_of = {n: {"result": results[n], "outputs": outputs if n in ("package", "plan") else {}} for n in needs}
    return condition_holds(field(text, "if", 4) or "true", {**run, "needs": outputs_of}, success, failure, cancelled)


def run_jobs(
    jobs: dict[str, str],
    needs_of: Callable[[str], set[str]],
    outputs: dict[str, str],
    failing: tuple[str, ...] = (),
    cancel_before: str | None = None,
    run: dict[str, dict] = MILESTONE_PUSH,
) -> dict[str, str]:
    """Give each job its result, for a run that is cancelled when `cancel_before` is due."""
    results: dict[str, str] = {}
    ancestors: dict[str, set[str]] = {}
    for name, text in jobs.items():
        needs = needs_of(text)
        ancestors[name] = needs.union(*(ancestors[need] for need in needs))
        cancelled = cancel_before in (name, *results)
        if not job_runs(text, needs, ancestors[name], results, outputs, cancelled, run):
            results[name] = "skipped"
        else:
            results[name] = "failure" if name in failing else "success"
    return results


def release_calls(workflow: str, switches: dict[str, str], tag: str) -> list[str]:
    """Every argument that the GitHub Release step gives `gh`, with no release of `tag` there yet."""
    env = {**switches, "GH_TOKEN": "token", "TAG": tag, "RELEASE_SHA": "b" * 40}
    code, errors, calls = run_script(step_script(workflow, RELEASE_STEP), env, {"gh": '[ "$2" != view ]'})
    if code:
        raise ValueError(f"release step failed: {errors}")
    return calls


def cargo_package_args(workflow: str, switches: dict[str, str]) -> list[str]:
    """The arguments of `cargo package`, whose stub fails so that the step ends there."""
    env = {**switches, "RELEASE_SHA": "b" * 40, "RELEASE_VERSION": "0.1.0"}
    stubs = {"git": "", "sha256sum": "echo digest", "python3": "echo fraktor-actor", "cargo": "exit 9"}
    code, errors, calls = run_script(step_script(workflow, PACKAGE_STEP), env, stubs)
    if code != 9:
        raise ValueError(f"package step did not reach cargo package: {errors}")
    return calls[calls.index("cargo") + 1 :]


def tag_starts(workflow: str, tag: str) -> bool:
    """Whether a push of `tag` starts the workflow: the last of its tag filters that matches decides."""
    filters = re.search(r"^    tags:\n((?:      .*\n)+)", workflow, re.MULTILINE)
    starts = False
    for pattern in re.findall(r"^      - '([^']+)'$", filters.group(1) if filters else "", re.MULTILINE):
        regex = re.escape(pattern.removeprefix("!")).replace(r"\*", "[^/]*")
        if re.fullmatch(regex, tag):
            starts = not pattern.startswith("!")
    return starts


TAG_ONLY = {"PUSH_RELEASE_TAG": "true", "PUBLISH_CRATES_IO": "false"}
FULL = {"PUSH_RELEASE_TAG": "true", "PUBLISH_CRATES_IO": "true"}


def job_violations(workflow: str, needs_of: Callable[[str], set[str]], jobs: dict[str, str]) -> set[str]:
    """Name every job that runs, or is skipped, against the two switches."""
    found: set[str] = set()
    off, on = package_outputs(workflow, TAG_ONLY), package_outputs(workflow, FULL)
    unreleased = package_outputs(workflow, {**FULL, "PUSH_RELEASE_TAG": "false"})
    done = dict.fromkeys(jobs, "success")
    for job in CRATES_IO_JOBS:
        needs = needs_of(jobs[job])
        # Each job is gated by itself, not only by the skip of a job it needs.
        if job_runs(jobs[job], needs, needs, done, off, False):
            found.add(f"{job} runs without PUBLISH_CRATES_IO")
        if job_runs(jobs[job], needs, needs, done, unreleased, False):
            found.add(f"{job} runs without PUSH_RELEASE_TAG")

    def result(job: str, outputs: dict[str, str], *failing: str, cancel_before: str | None = None) -> str:
        return run_jobs(jobs, needs_of, outputs, failing, cancel_before)[job]

    for outputs, mode in ((off, "without"), (on, "with")):
        if result("github-release", outputs) != "success":
            found.add(f"github-release is skipped {mode} PUBLISH_CRATES_IO")
        if result("github-release", outputs, "package") != "skipped":
            found.add("github-release runs after package failed")
        if result("github-release", outputs, cancel_before="github-release") != "skipped":
            found.add("github-release runs after a cancel")
    for job in CRATES_IO_JOBS:
        if result(job, on) != "success":
            found.add(f"{job} is skipped with PUBLISH_CRATES_IO")
    for job in ("publish", "confirm"):
        if result("github-release", on, job) != "skipped":
            found.add(f"github-release runs after {job} failed")
    if result("github-release", unreleased) != "skipped":
        found.add("github-release runs without PUSH_RELEASE_TAG")
    return found


def step_violations(workflow: str) -> set[str]:
    """Name every step script that breaks the contract of the two switches."""
    found: set[str] = set()
    for tag in ("v0.1.0", "v0.2.3", "v0.10.0", "v1.0.0", "v10.0.1"):
        prerelease = tag.startswith("v0.")
        calls = release_calls(workflow, TAG_ONLY, tag)
        if ("--prerelease" in calls) != prerelease:
            found.add(f"--prerelease is wrong for major {tag[1:].split('.')[0]}")
        if not re.search(r"\n--notes-file\n/.*/release-bundle/release-notes\.md\n", "\n".join(calls)):
            found.add("the categorized release notes are not passed")
        if not any(re.search(r"/release-manifest\.json#b{40}$", call) for call in calls):
            found.add("release-manifest.json is not attached")

    for step, message in GUARDED_STEPS.items():
        stubs = {"curl": "exit 9", "git": "exit 9"}
        code, errors, _calls = run_script(step_script(workflow, step), TAG_ONLY, stubs)
        if code != 1 or message not in errors:
            found.add(f"step has no PUBLISH_CRATES_IO guard: {step}")
    for result, ending in (("success", "success"), ("failure", "failure"), ("cancelled", "cancel")):
        if not step_runs_after(workflow, REVOKE_STEP, result):
            found.add(f"the crates.io tokens are not revoked after a {ending}")
    token_files = [
        re.findall(r'--token-file "([^"]+)"', step_script(workflow, step)) for step in (UPLOAD_STEP, REVOKE_STEP)
    ]
    if len(token_files[0]) != 1 or token_files[0] != token_files[1]:
        found.add("the revocation reads another token file than the publish loop writes")
    if "--exclude-lockfile" not in cargo_package_args(workflow, TAG_ONLY):
        found.add("cargo package resolves unpublished crates on crates.io")
    if "--exclude-lockfile" in cargo_package_args(workflow, FULL):
        found.add("sealed archives lack the lock file that cargo publish uploads")
    return found


def publish_violations(workflow: str, job: str) -> set[str]:
    """Name every way in which the publish job runs other code, or can end before its last step revoked the token."""
    found: set[str] = set()
    steps = job.split("\n      - ")[1:]
    if [field(step, "ref", 10) for step in steps if "actions/checkout@" in step] != [RELEASE_REF]:
        found.add("the job with id-token: write runs the code of another commit than the release")
    limits = [int(field(step, "timeout-minutes", 8) or 0) for step in steps]
    if 0 in limits:
        found.add("a step of the publish job has no time limit")
    if sum(limits) >= int(field(job, "timeout-minutes", 4) or 0):
        found.add("the steps of the publish job can outlast it, and the revocation is then skipped")
    for step in (UPLOAD_STEP, REVOKE_STEP):
        deadline = re.search(r"--deadline (\d+)\b", step_script(workflow, step))
        limit = int(field(step_text(workflow, step), "timeout-minutes", 8) or 0)
        if not deadline or int(deadline.group(1)) + 60 > 60 * limit:
            found.add(f"step does not end by itself within its time limit: {step}")
    return found


def tag_token_violations(workflow: str, tag_job: str) -> set[str]:
    """Name every way in which lib-bump-version.yml pushes a release tag without the narrow GitHub App token."""
    if f"- name: {TAG_TOKEN_STEP}\n" not in tag_job:
        return {"the tag job creates no GitHub App token"}
    found: set[str] = set()
    token, push = step_text(tag_job, TAG_TOKEN_STEP), step_text(tag_job, TAG_PUSH_STEP)
    if tag_job.index(token) > tag_job.index(push):
        found.add("the token is created after the push")
    if (field(token, "uses", 8) or "").split(" #")[0] != APP_TOKEN_ACTION:
        found.add("the token action is not the pinned one")
    inputs = {line.strip() for line in token.split("        with:\n", 1)[-1].splitlines() if line.strip()}
    if inputs != TAG_TOKEN_INPUTS:
        found.add("the token is not limited to contents: write of the merge line app")
    condition = field(push, "if", 8) or ""
    if "steps.verify.outputs.tag != ''" not in condition or field(token, "if", 8) != condition:
        found.add("a token is created without a verified tag")
    if field(push, "GH_TOKEN", 10) != f"${{{{ steps.{field(token, 'id', 8)}.outputs.token }}}}":
        found.add("the push does not get the app token")
    if "RELEASE_TAG_TOKEN" in workflow:
        found.add("lib-bump-version.yml uses the personal RELEASE_TAG_TOKEN")

    env = {"PUSH_RELEASE_TAG": "true", "GH_TOKEN": "app-token", "TAG": "v0.1.0", "CANDIDATE_SHA": "b" * 40}
    script, stubs = field(push, "run", 8) or "", {"git": GIT_PUSH_STUB}
    code, _errors, calls = run_script(script, env, stubs)
    if code or "refs/tags/v0.1.0" not in calls or "login=x-access-token:app-token" not in calls:
        found.add("the tag is not pushed with the app token")
    code, _errors, calls = run_script(script, {**env, "PUSH_RELEASE_TAG": "false"}, stubs)
    if code != 1 or calls:
        found.add("the push step has no PUSH_RELEASE_TAG guard")
    return found


def nightly_trigger_violations(workflow: str, needs_of: Callable[[str], set[str]], jobs: dict[str, str]) -> set[str]:
    """Name every way in which a nightly tag reaches lib-release.yml."""
    found = {f"{tag} does not start lib-release.yml" for tag in ("v0.1.0", "v1.0.0") if not tag_starts(workflow, tag)}
    if tag_starts(workflow, NIGHTLY_TAG):
        found.add("a nightly tag starts lib-release.yml")
    outputs = {"live": "true", "publish-crates-io": "true"}
    results = run_jobs(jobs, needs_of, outputs, run=started("push", f"refs/tags/{NIGHTLY_TAG}"))
    return found | {f"{job} runs for a nightly tag" for job, result in results.items() if result != "skipped"}


SCHEDULED = started("schedule", "refs/heads/main")
# Every way to start nightly-release.yml, and whether it may create a release.
NIGHTLY_RUNS = {
    "a scheduled run": (SCHEDULED, True),
    "a manual release": (started("workflow_dispatch", "refs/heads/main", dry_run=False), True),
    "a dry run": (started("workflow_dispatch", "refs/heads/main", dry_run=True), False),
    "a dry run of a branch": (started("workflow_dispatch", "refs/heads/ci/topic", dry_run=True), False),
    "a manual release of a branch": (started("workflow_dispatch", "refs/heads/ci/topic", dry_run=False), False),
}


def nightly_violations(workflow: str, needs_of: Callable[[str], set[str]], jobs: dict[str, str]) -> set[str]:
    """Name every way in which nightly-release.yml does more, or less, than one GitHub pre-release per new commit."""
    code = "\n".join(line for line in workflow.splitlines() if not line.lstrip().startswith("#"))
    found = {f"nightly-release.yml uses {word}" for word in NIGHTLY_FORBIDDEN if word in code}
    for tag, expected in (("", "skipped"), (NIGHTLY_TAG, "success")):
        env = {"EVENT_NAME": "schedule"}
        status, written, calls = run_script(step_script(workflow, NIGHTLY_PLAN_STEP), env, {"cargo": f"echo '{tag}'"})
        if status or "--scheduled" not in calls or f"tag={tag}\n" not in written:
            found.add("the plan step does not hand over the tag of xtask")
        if run_jobs(jobs, needs_of, {"tag": tag}, run=SCHEDULED)["release"] != expected:
            found.add(f"release is not {expected} for the tag {tag!r}")
    for name, (run, releases) in NIGHTLY_RUNS.items():
        results = run_jobs(jobs, needs_of, {"tag": NIGHTLY_TAG}, run=run)
        if results["plan"] != "success":
            found.add(f"plan is skipped for {name}")
        if results["release"] != ("success" if releases else "skipped"):
            found.add(f"release {'is skipped' if releases else 'runs'} for {name}")
    dry_run = re.search(r"^      dry_run:\n((?:        .*\n)+)", workflow, re.MULTILINE)
    if not dry_run or not {"        type: boolean", "        default: true"} <= set(dry_run.group(1).splitlines()):
        found.add("a manual run is no dry run by default")
    group = " ".join((field(workflow, "group", 2) or "").split())
    if evaluate(group, SCHEDULED) == evaluate(group, NIGHTLY_RUNS["a dry run"][0]):
        found.add("a dry run displaces a waiting release")
    # `gh release view` fails as long as the release is not there.
    script, stubs = step_script(workflow, NIGHTLY_RELEASE_STEP), {"gh": '[ "$2" != view ]'}
    status, _errors, calls = run_script(script, {"TAG": NIGHTLY_TAG}, stubs)
    if status or "--prerelease" not in calls or "--notes-file" not in calls or "a" * 40 not in calls:
        found.add("the nightly is not a pre-release with notes on the commit of the run")
    # GitHub refuses a second release of the same tag.
    status, _errors, calls = run_script(script, {"TAG": NIGHTLY_TAG}, {"gh": '[ "$2" = view ]'})
    if status or "create" in calls:
        found.add("a rerun fails when the nightly release exists")
    if NIGHTLY_TAG not in calls or "fraktor-io/fraktor-rs" not in calls:
        found.add("a rerun looks for another release")
    if run_script(script, {"TAG": "v0.1.0"}, stubs)[0] == 0:
        found.add("the nightly workflow releases a milestone tag")
    return found
