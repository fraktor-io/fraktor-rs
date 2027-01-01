#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Lint GitHub Actions workflows and local action manifests.

- action-pin: external actions and reusable workflows require full commit SHAs.
- token-permissions: every workflow declares an empty or read-only default.
  Only individual jobs can request writes (#840).
- edited: a workflow that subscribes `pull_request` `edited` runs on every
  body or title edit, which review bots make many times. Every job gates on
  `github.event.changes.base`, so an edit starts no job (#697, #728, #1154).
- bot-events: a workflow started by `issue_comment`, `pull_request_review` or
  `pull_request_review_comment` gets one run per bot comment. Its
  workflow-level concurrency group names the PR by the number that event
  carries (`issue.number` for comments), so the runs of one PR fold
  into one (#1249, #1189).
- windows-shell: a multi-line `run` on a Windows runner, or on a runner the
  matrix leaves unknown until the run, sets `shell: bash`
  (on the step, the job's defaults or the workflow's defaults). pwsh, the
  default there, does not stop at a failing line, so only the last line
  decides the step (#1034).
- skipped-needs: a job whose direct need survives a skipped ancestor (its
  `if` holds `always()` or `cancelled()`) holds one of them too. GitHub skips a
  job without them when any ancestor was skipped, however its direct needs
  ended, so the survivor runs and the job after it is skipped. #2434 made
  quint-parts need pr-ci-jobs, which runs only on pull_request, and the quint
  job was skipped in every merge group and push to main (#2477). A job whose
  direct needs all lack these functions is skipped with them in plain sight,
  and is left alone.
- rust-cache-save-policy: every `Swatinem/rust-cache` step restricts saving to
  `push` or `schedule` on `refs/heads/main` (or `save-if: false`; ci.yml saves on
  its hourly schedule and the hourly run that GitHub Actions dispatches, #1217,
  #1349) so pull_request and
  merge_group runs restore warm base caches without uploading redundant per-PR
  archives or hitting the 10 GiB Actions cache eviction cap (#230).
- pull-request-target-checkout: a workflow started by `pull_request_target`
  runs with a write token and the base's secrets, so no step uses
  `actions/checkout`; checking out the PR head would run untrusted code with
  them (#501).
- quint-hourly-budget: `quint-verify-hourly` must keep its matrix shard count,
  job name, and `mbt_registry.py quint-manifest --shards` flag aligned, and
  give its heaviest shard enough `timeout-minutes` for the registered specs
  under runner contention (#2098).

These are the CI design bugs (type 3) of the shift-left classification of item 2226.
"""

from __future__ import annotations

import argparse
import itertools
import re
import sys
from dataclasses import dataclass
from pathlib import Path

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import mbt_registry  # noqa: E402

ROOT = Path(__file__).resolve().parent.parent
WORKFLOWS = ROOT / ".github" / "workflows"
# The PR number each bot event carries; a group keyed by another event's number is empty for it.
BOT_EVENT_KEYS = {
    "issue_comment": "github.event.issue.number",
    "pull_request_review": "github.event.pull_request.number",
    "pull_request_review_comment": "github.event.pull_request.number",
}
PR_EVENTS = ("pull_request", "pull_request_target")


@dataclass(frozen=True)
class Violation:
    path: str
    rule: str
    message: str

    def __str__(self) -> str:
        return f"{self.path}: [{self.rule}] {self.message}"


def triggers(workflow: dict) -> dict:
    on = workflow.get(True, workflow.get("on")) or {}
    if isinstance(on, str):
        return {on: None}
    if isinstance(on, list):
        return {name: None for name in on}
    return on


def types_of(trigger) -> list:
    return list((trigger or {}).get("types") or []) if isinstance(trigger, dict) else []


def token_permissions_violations(path: str, workflow: dict) -> list[Violation]:
    permissions = workflow.get("permissions")
    if permissions == "read-all" or (
        isinstance(permissions, dict) and all(level in ("read", "none") for level in permissions.values())
    ):
        return []
    return [
        Violation(path, "token-permissions", "Declare empty or read-only top-level permissions. Grant writes per job.")
    ]


def edited_violations(path: str, workflow: dict) -> list[Violation]:
    on = triggers(workflow)
    if not any("edited" in types_of(on.get(event)) for event in PR_EVENTS if event in on):
        return []
    return [
        Violation(
            path,
            "edited",
            f"job `{name}` は `pull_request` の `edited` で起動するのに、`if:` が `github.event.changes.base` を見ない。本文の編集のたびに走る",
        )
        for name, job in (workflow.get("jobs") or {}).items()
        if "github.event.changes.base" not in str((job or {}).get("if", ""))
    ]


def bot_event_violations(path: str, workflow: dict) -> list[Violation]:
    concurrency = workflow.get("concurrency")
    group = concurrency.get("group", "") if isinstance(concurrency, dict) else str(concurrency or "")
    return [
        Violation(
            path,
            "bot-events",
            f"{event} で起動するのに、workflow の concurrency の group が `{key}` を含まない。ボットのコメントのたびに run が溜まる",
        )
        for event, key in BOT_EVENT_KEYS.items()
        if event in triggers(workflow) and key not in group
    ]


def pull_request_target_checkout_violations(path: str, workflow: dict) -> list[Violation]:
    if "pull_request_target" not in triggers(workflow):
        return []
    return [
        Violation(
            path,
            "pull-request-target-checkout",
            f"job `{name}` uses `actions/checkout` on `pull_request_target`, handing its write token to PR code",
        )
        for name, job in (workflow.get("jobs") or {}).items()
        for step in (job or {}).get("steps") or []
        if str((step or {}).get("uses", "")).lower().startswith("actions/checkout@")
    ]


def default_shell(scope: dict) -> str | None:
    return ((scope.get("defaults") or {}).get("run") or {}).get("shell")


MATRIX_REF = re.compile(r"\$\{\{\s*matrix\.([\w-]+)\s*\}\}")


def runners(job: dict) -> list[str] | None:
    """The runner labels of a job, each `${{ matrix.<key> }}` replaced by the values the matrix gives it.

    None when the matrix cannot be read statically (an expression, or an axis that is not a list).
    """
    runs_on = str(job.get("runs-on", ""))
    keys = sorted(set(MATRIX_REF.findall(runs_on)))
    if not keys:
        return [runs_on]
    matrix = (job.get("strategy") or {}).get("matrix")
    if not isinstance(matrix, dict):
        return None
    axes = {key: matrix.get(key) for key in keys}
    if any(values is not None and not isinstance(values, list) for values in axes.values()):
        return None
    combinations = []
    if any(axes.values()):
        combinations = [dict(zip(keys, values)) for values in itertools.product(*(axes[key] or [None] for key in keys))]
    combinations += [entry for entry in matrix.get("include") or [] if isinstance(entry, dict)]
    # An entry missing a key may be completed by an `include`; it is not resolved here, so the runner is unknown.
    if not combinations or any(combination.get(key) is None for combination in combinations for key in keys):
        return None
    return [MATRIX_REF.sub(lambda match: str(combination[match[1]]), runs_on) for combination in combinations]


def windows_shell_violations(path: str, workflow: dict) -> list[Violation]:
    found = []
    for name, job in (workflow.get("jobs") or {}).items():
        job = job or {}
        labels = runners(job)
        if labels is not None and not any("windows" in label.lower() for label in labels):
            continue
        for index, step in enumerate(job.get("steps") or []):
            script = step.get("run")
            if not isinstance(script, str) or len(script.strip().splitlines()) < 2:
                continue
            shell = step.get("shell") or default_shell(job) or default_shell(workflow)
            if shell != "bash":
                label = step.get("name") or f"steps[{index}]"
                found.append(
                    Violation(
                        path,
                        "windows-shell",
                        f"job `{name}` の step `{label}` は Windows で複数行の run を {shell or 'pwsh（既定）'} で動かす。途中の行の失敗を見落とすので `shell: bash` にする",
                    )
                )
    return found


SURVIVES_SKIP = re.compile(r"\b(?:always|cancelled)\s*\(")


def needs_of(job: dict) -> list[str]:
    needs = job.get("needs") or []
    return [needs] if isinstance(needs, str) else list(needs)


def skipped_needs_violations(path: str, workflow: dict) -> list[Violation]:
    jobs = {name: job or {} for name, job in (workflow.get("jobs") or {}).items()}

    def survives_skip(name: str) -> bool:
        return bool(SURVIVES_SKIP.search(str(jobs[name].get("if", ""))))

    def conditional_ancestors(name: str) -> list[str]:
        seen, stack = set(), needs_of(jobs[name])
        while stack:
            need = stack.pop()
            if need in jobs and need not in seen:
                seen.add(need)
                stack.extend(needs_of(jobs[need]))
        return sorted(ancestor for ancestor in seen if "if" in jobs[ancestor])

    found = []
    for name, job in jobs.items():
        if survives_skip(name):
            continue
        for need in needs_of(job):
            if need in jobs and survives_skip(need) and (skippable := conditional_ancestors(need)):
                found.append(
                    Violation(
                        path,
                        "skipped-needs",
                        f"job `{name}` の `if:` に `!cancelled()` か `always()` が無い。`{need}` は {', '.join(f'`{a}`' for a in skippable)} が skipped でも走るが、`{name}` は祖先の skipped を受けて丸ごと skipped になる（#2477）",
                    )
                )
                break
    return found


RUST_CACHE_SAVE_IF = "${{ github.event_name == 'push' && github.ref == 'refs/heads/main' }}"
RUST_CACHE_SAVE_IF_SCHEDULE = "${{ github.event_name == 'schedule' && github.ref == 'refs/heads/main' }}"
# The hourly run that GitHub Actions dispatches on main in place of a late cron run (#1349).
RUST_CACHE_SAVE_IF_HOURLY = "${{ (github.event_name == 'schedule' || github.event_name == 'workflow_dispatch' && inputs.hourly && github.triggering_actor == 'github-actions[bot]') && github.ref == 'refs/heads/main' }}"


def _normalize_expr(value: object) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return re.sub(r"\s+", " ", str(value).strip())


def rust_cache_save_policy_violations(path: str, workflow: dict) -> list[Violation]:
    allowed = (RUST_CACHE_SAVE_IF, RUST_CACHE_SAVE_IF_SCHEDULE, RUST_CACHE_SAVE_IF_HOURLY, "false")
    expected = {_normalize_expr(value) for value in allowed}
    found = []
    for name, job in (workflow.get("jobs") or {}).items():
        job = job or {}
        for index, step in enumerate(job.get("steps") or []):
            uses = str((step or {}).get("uses") or "").strip()
            if not uses.lower().startswith("swatinem/rust-cache@"):
                continue
            step_with = step.get("with") if isinstance(step.get("with"), dict) else {}
            save_if = step_with.get("save-if")
            normalized = _normalize_expr(save_if) if save_if is not None else ""
            if normalized not in expected:
                label = step.get("name") or f"steps[{index}]"
                found.append(
                    Violation(
                        path,
                        "rust-cache-save-policy",
                        f"job `{name}` step `{label}` uses `{uses}` without `with.save-if: {RUST_CACHE_SAVE_IF}`, {RUST_CACHE_SAVE_IF_SCHEDULE} or {RUST_CACHE_SAVE_IF_HOURLY} "
                        f"(or `false`); got {save_if!r}. Per-PR/merge_group cache uploads exceed the 8 GiB budget (#230).",
                    )
                )
    return found


def action_pin_violations(path: str, workflow: dict) -> list[Violation]:
    violations = []

    def check(location: str, scope: dict) -> None:
        uses = str(scope.get("uses") or "").strip()
        if not uses or uses.startswith(("./", "docker://")):
            return
        if not re.fullmatch(r"[^@\s]+@[0-9a-f]{40}", uses):
            message = f"{location} uses `{uses}` without a full 40-character lowercase commit SHA"
            violations.append(Violation(path, "action-pin", message))

    for name, job in (workflow.get("jobs") or {}).items():
        check(f"job `{name}`", job)
        for index, step in enumerate(job.get("steps") or [], 1):
            check(f"job `{name}` step {index}", step or {})
    for index, step in enumerate((workflow.get("runs") or {}).get("steps") or [], 1):
        check(f"composite step {index}", step or {})
    return violations


HOURLY_SPEC_BASE_SEC = 25
HOURLY_SETUP_BUFFER_SEC = 120
SHARDS_FLAG = re.compile(r"--shards\s+(\d+)\b")


def _hourly_shard_budget_sec(bucket: list[dict]) -> int:
    default = mbt_registry.DEFAULT_TIMEOUT_SEC
    return HOURLY_SETUP_BUFFER_SEC + sum(
        HOURLY_SPEC_BASE_SEC + max(0, int(entry.get("timeout_sec") or default) - default) for entry in bucket
    )


def quint_hourly_budget_violations(path: str, workflow: dict, *, specs: list[dict] | None = None) -> list[Violation]:
    job = (workflow.get("jobs") or {}).get("quint-verify-hourly")
    if not isinstance(job, dict):
        return []
    matrix = (job.get("strategy") or {}).get("matrix") or {}
    shards = matrix.get("shard")
    if not isinstance(shards, list) or not shards or shards != list(range(1, len(shards) + 1)):
        return [Violation(path, "quint-hourly-budget", "job `quint-verify-hourly` must set matrix.shard to [1..N]")]
    total = len(shards)
    found: list[Violation] = []
    if not str(job.get("name", "")).endswith(f"/{total})"):
        found.append(
            Violation(path, "quint-hourly-budget", f"job `quint-verify-hourly` name must end with `/{total})`")
        )
    manifest_shards = [
        int(match[1])
        for step in job.get("steps") or []
        if "mbt_registry.py" in str((step or {}).get("run", ""))
        for match in SHARDS_FLAG.finditer(str(step.get("run", "")))
    ]
    if manifest_shards != [total]:
        found.append(
            Violation(
                path,
                "quint-hourly-budget",
                f"job `quint-verify-hourly` must pass `--shards {total}` to mbt_registry.py (found {manifest_shards})",
            )
        )
    timeout_min = job.get("timeout-minutes")
    if type(timeout_min) is not int or timeout_min <= 0:
        found.append(Violation(path, "quint-hourly-budget", "job `quint-verify-hourly` needs positive timeout-minutes"))
        return found
    registered = mbt_registry.load_quint(mbt_registry.WorkTree(ROOT))["specs"] if specs is None else specs
    if not registered:
        return found
    buckets = [mbt_registry.shard_quint_specs(registered, idx, total) for idx in range(total)]
    heaviest_idx, heaviest_sec = max(
        ((idx, _hourly_shard_budget_sec(bucket)) for idx, bucket in enumerate(buckets)), key=lambda item: item[1]
    )
    if heaviest_sec > timeout_min * 60:
        count = len(buckets[heaviest_idx])
        found.append(
            Violation(
                path,
                "quint-hourly-budget",
                f"job `quint-verify-hourly` shard {heaviest_idx + 1}/{total} holds {count} specs "
                f"(contended budget {heaviest_sec / 60:.1f}m > timeout-minutes {timeout_min}m; "
                "add shards or raise timeout-minutes, #2098)",
            )
        )
    return found


RULES = (
    action_pin_violations,
    token_permissions_violations,
    edited_violations,
    bot_event_violations,
    windows_shell_violations,
    skipped_needs_violations,
    rust_cache_save_policy_violations,
    pull_request_target_checkout_violations,
    quint_hourly_budget_violations,
)


def lint(path: str, text: str) -> list[Violation]:
    workflow = yaml.safe_load(text) or {}
    if "runs" in workflow and "jobs" not in workflow:
        return action_pin_violations(path, workflow)
    return [violation for rule in RULES for violation in rule(path, workflow)]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("paths", nargs="*", type=Path, help="workflow or action YAML files")
    args = parser.parse_args(argv)
    actions = WORKFLOWS.parent / "actions"
    paths = args.paths or sorted(
        [
            *WORKFLOWS.glob("*.yml"),
            *WORKFLOWS.glob("*.yaml"),
            *actions.rglob("action.yml"),
            *actions.rglob("action.yaml"),
        ]
    )
    violations = [v for path in paths for v in lint(path.as_posix(), path.read_text(encoding="utf-8"))]
    for violation in violations:
        print(violation, file=sys.stderr)
    print(f"workflow lint: {len(paths)} files, {len(violations)} violations")
    return 1 if violations else 0


if __name__ == "__main__":
    sys.exit(main())
