# SPDX-License-Identifier: Apache-2.0
"""Controls for check_workflows.py.

The negative controls are the definitions that broke CI, cut down from the
commit before each fix: main-pr-ci.yml before #694 (#697), bug-pr-mbt.yml
before #1157 (#1154), review-thread-resolution.yml before #1252 (#1249) and
ci.yml before #1040 (#1034).
"""

from __future__ import annotations

import io
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import mock

import yaml

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_workflows
import check_workflows_check_pr

MAIN_PR_CI_BEFORE_694 = """
permissions: {}
on:
  pull_request:
    branches: [main]
    types: [opened, synchronize, reopened, edited]
jobs:
  ci:
    uses: ./.github/workflows/ci.yml
  gate:
    if: ${{ always() }}
    runs-on: ubuntu-latest
    steps:
      - run: echo gate
"""

BUG_PR_MBT_BEFORE_1157 = """
permissions: {}
on:
  pull_request:
    branches: [main]
    types: [opened, reopened, synchronize, edited]
  merge_group:
    types: [checks_requested]
concurrency:
  group: bug-pr-mbt-${{ github.event.pull_request.number || github.event.merge_group.head_sha }}
  cancel-in-progress: ${{ github.event_name == 'pull_request' }}
jobs:
  evidence:
    runs-on: ubuntu-latest
    steps:
      - run: python3 scripts/bug_pr_mbt.py
"""

REVIEW_THREADS_BEFORE_1252 = """
permissions: {}
on:
  pull_request:
    types: [opened, synchronize, reopened]
  pull_request_review:
    types: [submitted, edited, dismissed]
  pull_request_review_comment:
    types: [created, edited, deleted]
  issue_comment:
    types: [created, edited, deleted]
jobs:
  refresh:
    concurrency:
      group: review-thread-writer-pr-${{ github.event.pull_request.number || github.event.issue.number }}
    runs-on: ubuntu-latest
    steps:
      - run: echo refresh
"""

CI_BEFORE_1040 = """
permissions: {}
on:
  pull_request:
jobs:
  windows:
    runs-on: windows-latest
    steps:
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803 # v6
      - name: cargo test (host DNS configuration)
        run: |
          cargo test -p fraktor-actor-adaptor-std --lib system_host_dns_configuration
          cargo test -p fraktor-actor-adaptor-std --lib windows_adapter
          cargo test -p fraktor-actor-adaptor-std --lib windows_ip_helper
      - name: cargo clippy
        run: cargo clippy -p fraktor-actor -p fraktor-actor-adaptor-std --all-targets -- -D warnings
"""


def rules(text: str) -> list[str]:
    return [violation.rule for violation in check_workflows.lint("w.yml", text)]


CI_BEFORE_2477 = """
permissions: {}
on:
  pull_request:
  push:
    branches: [main]
jobs:
  pr-ci-jobs:
    if: ${{ github.event_name == 'pull_request' }}
    runs-on: ubuntu-latest
    steps:
      - run: python3 scripts/select_pr_ci_jobs.py
  quint-parts:
    needs: pr-ci-jobs
    if: ${{ !cancelled() && needs.pr-ci-jobs.outputs.docs-only != 'true' }}
    runs-on: ubuntu-latest
    steps:
      - run: python3 scripts/ci_quint_parts.py
  quint:
    needs: quint-parts
    if: ${{ github.event_name != 'workflow_dispatch' || inputs.jobs == 'all' || inputs.jobs == 'quint' }}
    runs-on: ubuntu-latest
    steps:
      - run: bash scripts/quint-check-specs.sh
"""


class PrAgentWorkflowTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        path = Path(__file__).resolve().parents[1] / ".github/workflows/pr-agent.yml"
        cls.source = path.read_text()
        cls.workflow = yaml.safe_load(cls.source)
        cls.guard = cls.workflow["jobs"]["authorize"]
        cls.agent = cls.workflow["jobs"]["agent"]

    def test_pr_agent_signal_is_hosted_and_read_only(self):
        path = check_workflows.WORKFLOWS / "pr-agent-signal.yml"
        signal = yaml.safe_load(path.read_text())
        self.assertEqual(signal["name"], "PR-Agent Signal")
        self.assertEqual(
            check_workflows.triggers(signal),
            {"pull_request": {"branches": ["main"], "types": ["opened", "reopened", "ready_for_review"]}},
        )
        self.assertEqual(signal["permissions"], {})
        self.assertEqual(
            signal["concurrency"],
            {"group": "pr-agent-signal-${{ github.event.pull_request.number }}", "cancel-in-progress": True},
        )
        self.assertEqual(
            signal["jobs"],
            {
                "signal": {
                    "runs-on": "ubuntu-latest",
                    "timeout-minutes": 1,
                    "steps": [{"run": 'echo "PR-Agent requested"'}],
                }
            },
        )
        self.assertNotIn("secrets", path.read_text())

    def test_only_ready_local_prs_and_trusted_commands(self):
        self.assertEqual(
            check_workflows.triggers(self.workflow),
            {
                "workflow_run": {"workflows": ["PR-Agent Signal"], "types": ["completed"]},
                "issue_comment": {"types": ["created"]},
            },
        )
        self.assertEqual(
            " ".join(self.guard["if"].split()),
            (
                "github.ref == 'refs/heads/main' && vars.PR_AGENT_ENABLED == 'true' && vars.PR_AGENT_MODEL != '' && ( "
                "(github.event_name == 'workflow_run' && github.event.workflow_run.event == 'pull_request' && "
                "github.event.workflow_run.conclusion == 'success' && "
                "github.event.workflow_run.head_repository.full_name == github.repository) || "
                "(github.event_name == 'issue_comment' && github.event.issue.pull_request != null && "
                'contains(fromJSON(\'["OWNER","MEMBER","COLLABORATOR"]\'), github.event.comment.author_association) && '
                "(github.event.comment.body == '/review' || github.event.comment.body == '/improve' || "
                "github.event.comment.body == '/describe')) )"
            ),
        )
        self.assertEqual(self.guard["runs-on"], "ubuntu-latest")
        self.assertEqual(self.agent["needs"], "authorize")
        self.assertEqual(self.agent["if"], "needs.authorize.outputs.allowed == 'true'")
        for key in ("allowed", "pr_number", "command"):
            self.assertEqual(self.guard["outputs"][key], "${{ steps.check.outputs." + key + " }}")
        self.assertIn("github.run_id", self.workflow["concurrency"]["group"])

    def test_forks_cannot_queue_agent(self):
        (step,) = self.guard["steps"]
        self.assertIn(
            'select(.state == "open" and .draft == false and .base.ref == "main") | .head.repo.full_name', step["run"]
        )
        self.assertIn('gh api "repos/$GITHUB_REPOSITORY/pulls/$PR_NUMBER"', step["run"])
        self.assertEqual(
            step["env"]["PR_NUMBER"],
            "${{ github.event.workflow_run.pull_requests[0].number || github.event.issue.number }}",
        )
        self.assertEqual(step["env"]["COMMENT"], "${{ github.event.comment.body }}")
        for event, body, number, head, command in [
            ("workflow_run", "", "42", "org/project", "auto"),
            ("workflow_run", "", "42", "fork/project", ""),
            ("workflow_run", "", "", "org/project", ""),
            ("workflow_run", "", "42", "", ""),
            ("issue_comment", "/review", "42", "fork/project", ""),
            ("issue_comment", "/review", "42", "org/project", "review"),
            ("issue_comment", "/improve", "42", "org/project", "improve"),
            ("issue_comment", "/describe", "42", "org/project", "describe"),
            ("issue_comment", "/review --extra", "42", "org/project", ""),
            ("issue_comment", "/review", "42/other", "org/project", ""),
        ]:
            with (
                self.subTest(event=event, body=body, head=head, number=number),
                tempfile.TemporaryDirectory() as directory,
            ):
                output = Path(directory) / "output"
                output.touch()
                subprocess.run(
                    ["bash", "-eo", "pipefail", "-c", 'gh() { echo "$HEAD_REPO"; }\n' + step["run"]],
                    env={
                        "HEAD_REPO": head,
                        "GITHUB_REPOSITORY": "org/project",
                        "PR_NUMBER": number,
                        "GITHUB_OUTPUT": str(output),
                        "GITHUB_EVENT_NAME": event,
                        "COMMENT": body,
                    },
                    check=True,
                )
                expected = ["allowed=true", "pr_number=42", f"command={command}"] if command else []
                self.assertCountEqual(output.read_text().splitlines(), expected)

    def test_isolated_runner_and_no_actions_or_checkout(self):
        self.assertEqual(set(self.workflow["jobs"]), {"authorize", "agent"})
        self.assertEqual(self.agent["runs-on"], ["self-hosted", "linux", "fraktor-pr-agent"])
        self.assertEqual(self.workflow["permissions"], {})
        self.assertEqual(self.guard["permissions"], {"pull-requests": "read"})
        self.assertEqual(self.agent["permissions"], {"contents": "read", "pull-requests": "write"})
        self.assertEqual(
            self.agent["concurrency"],
            {
                "group": "pr-agent-review-${{ needs.authorize.outputs.pr_number }}-${{ needs.authorize.outputs.command }}",
                "cancel-in-progress": False,
            },
        )
        self.assertNotIn("uses:", self.source)
        self.assertNotIn("checkout", self.source)
        self.assertNotRegex(self.source, r"(?:https?://|\b(?:\d{1,3}\.){3}\d{1,3}\b|\.local\b|\.lan\b)")

    def test_summary_only(self):
        (step,) = self.agent["steps"]
        self.assertIn('version("pr-agent") != "0.50.0"', step["run"])
        env = step["env"]
        self.assertEqual(env["PR_NUMBER"], "${{ needs.authorize.outputs.pr_number }}")
        self.assertEqual(env["COMMAND"], "${{ needs.authorize.outputs.command }}")
        self.assertNotIn("PR_AGENT_OPENAI_API_BASE", self.source)
        self.assertEqual(self.source.count("OPENAI__API_BASE"), 1)
        self.assertEqual(env["CONFIG__MODEL"], "${{ vars.PR_AGENT_MODEL }}")
        for key in (
            "CONFIG__USE_REPO_SETTINGS_FILE",
            "PR_REVIEWER__INLINE_KEY_ISSUES",
            "PR_CODE_SUGGESTIONS__COMMITTABLE_CODE_SUGGESTIONS",
        ):
            self.assertEqual(env[key], "false")
        self.assertEqual(env["PR_CODE_SUGGESTIONS__DUAL_PUBLISHING_SCORE_THRESHOLD"], "-1")
        self.assertEqual(env["PR_DESCRIPTION__PUBLISH_DESCRIPTION_AS_COMMENT"], "true")
        self.assertEqual(env["CONFIG__FALLBACK_MODELS"], "[]")

    def test_command_routing(self):
        (step,) = self.agent["steps"]
        self.assertEqual(step["run"].splitlines()[0], 'test -n "${OPENAI__API_BASE:-}"')
        probe = """
        python3() {
          echo "$OPENAI__API_BASE"
          echo "$OPENAI__API_BASE" >&2
          if [[ "$1" == -m ]]; then echo "$4" >> "$RECORD"; fi
        }
        """
        for number, command, commands in [
            ("42", "auto", ["review", "improve"]),
            ("42", "review", ["review"]),
            ("42", "improve", ["improve"]),
            ("42", "describe", ["describe"]),
            ("42", "review --config.foo=true", []),
            ("42", "", []),
            ("42/other", "review", []),
        ]:
            with self.subTest(number=number, command=command), tempfile.TemporaryDirectory() as directory:
                record = Path(directory) / "commands"
                record.touch()
                result = subprocess.run(
                    ["bash", "-eo", "pipefail", "-c", probe + step["run"]],
                    env={
                        "PR_NUMBER": number,
                        "COMMAND": command,
                        "GITHUB_SERVER_URL": "example",
                        "GITHUB_REPOSITORY": "org/project",
                        "OPENAI__API_BASE": "endpoint-sentinel",
                        "RECORD": str(record),
                    },
                    text=True,
                    capture_output=True,
                    check=True,
                )
                self.assertEqual(record.read_text().splitlines(), commands)
                self.assertNotIn("endpoint-sentinel", result.stdout + result.stderr)
        for env in ({}, {"OPENAI__API_BASE": ""}):
            result = subprocess.run(
                ["bash", "-eo", "pipefail", "-c", "python3() { echo invoked; }\n" + step["run"]],
                env={"PR_NUMBER": "42", "COMMAND": "auto", **env},
                capture_output=True,
                check=False,
            )
            self.assertNotEqual(result.returncode, 0)
            self.assertEqual(result.stdout + result.stderr, b"")


class PrReadinessTriggers(unittest.TestCase):
    def setUp(self):
        directory = check_workflows.WORKFLOWS
        self.signal_text = (directory / "pr-review-signal.yml").read_text(encoding="utf-8")
        self.signal = yaml.safe_load(self.signal_text)
        self.readiness = yaml.safe_load((directory / "pr-readiness.yml").read_text(encoding="utf-8"))

    def test_no_workflow_uses_pull_request_target(self):
        directory = check_workflows.WORKFLOWS
        for path in sorted([*directory.glob("*.yml"), *directory.glob("*.yaml")]):
            with self.subTest(workflow=path.name):
                self.assertNotIn(
                    "pull_request_target", check_workflows.triggers(yaml.safe_load(path.read_text(encoding="utf-8")))
                )

    def test_pr_and_review_events_only_signal(self):
        signal = self.signal
        self.assertEqual(
            check_workflows.triggers(signal),
            {
                "pull_request": {
                    "branches": ["main"],
                    "types": ["opened", "reopened", "synchronize", "ready_for_review", "closed"],
                },
                "pull_request_review": {"types": ["submitted", "dismissed"]},
                "pull_request_review_comment": {"types": ["created", "deleted"]},
            },
        )
        self.assertEqual(signal["permissions"], {})
        self.assertEqual(list(signal["jobs"]), ["signal"])
        job = signal["jobs"]["signal"]
        self.assertNotIn("permissions", job)
        self.assertEqual(job["steps"], [{"run": 'echo "PR or review changed"'}])
        self.assertNotIn("secrets", self.signal_text.lower())
        self.assertIn("github.event.pull_request.number", signal["concurrency"]["group"])
        self.assertTrue(signal["concurrency"]["cancel-in-progress"])

    def test_readiness_runs_after_signal_on_main_push_and_every_five_minutes(self):
        self.assertEqual(
            check_workflows.triggers(self.readiness),
            {
                "workflow_run": {"workflows": [self.signal["name"]], "types": ["completed"]},
                "push": {"branches": ["main"]},
                "schedule": [{"cron": "*/5 * * * *"}],
            },
        )


class WorkflowLintTests(unittest.TestCase):
    def test_job_permissions_cannot_replace_a_read_only_workflow_default(self):
        jobs = "jobs: {publish: {permissions: {contents: write}}}"
        for default in ("", "permissions:", "permissions: write-all", "permissions: {actions: write}"):
            with self.subTest(default=default):
                self.assertEqual(rules(default + "\n" + jobs), ["token-permissions"])
        for default in ("{}", "{contents: read}", "read-all"):
            with self.subTest(default=default):
                self.assertEqual(rules(f"permissions: {default}\n{jobs}"), [])

    def test_the_workflows_on_this_branch_pass(self):
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            code = check_workflows.main([])
        self.assertEqual(code, 0, output.getvalue())

    def test_ci_before_2477_skips_quint_after_a_skipped_selector(self):
        self.assertEqual(rules(CI_BEFORE_2477), ["skipped-needs"])

    def test_not_cancelled_after_the_surviving_need_passes(self):
        fixed = CI_BEFORE_2477.replace(
            "    if: ${{ github.event_name != 'workflow_dispatch'",
            "    if: ${{ !cancelled() && needs.quint-parts.result == 'success' && github.event_name != 'workflow_dispatch'",
        )
        self.assertEqual(rules(fixed), [])

    def test_a_job_without_an_if_after_the_surviving_need_does_not_pass(self):
        added = (
            CI_BEFORE_2477
            + """  quint-mutants:
    needs: quint-parts
    runs-on: ubuntu-latest
    steps:
      - run: python3 scripts/quint_mutants.py
"""
        )
        self.assertEqual(
            [v.message.split("`")[1] for v in check_workflows.lint("ci.yml", added) if v.rule == "skipped-needs"],
            ["quint", "quint-mutants"],
        )

    def test_a_job_skipped_with_its_skipped_need_passes(self):
        # Skipped in plain sight: the need itself is skipped, as quint-verify-full is outside schedule.
        plain = CI_BEFORE_2477.replace("    if: ${{ !cancelled() && needs.pr-ci-jobs", "    if: ${{ needs.pr-ci-jobs")
        self.assertEqual(rules(plain), [])

    def test_main_pr_ci_before_694_runs_on_every_body_edit(self):
        self.assertEqual(rules(MAIN_PR_CI_BEFORE_694), ["edited", "edited"])

    def test_bug_pr_mbt_before_1157_runs_on_every_body_edit(self):
        self.assertEqual(rules(BUG_PR_MBT_BEFORE_1157), ["edited"])

    def test_a_base_change_gate_passes(self):
        fixed = MAIN_PR_CI_BEFORE_694.replace("if: ${{ always() }}", "if: ${{ github.event.changes.base }}")
        fixed = fixed.replace("    uses:", "    if: ${{ github.event.changes.base }}\n    uses:")
        self.assertEqual(rules(fixed), [])

    def test_review_threads_before_1252_take_a_run_per_bot_comment(self):
        self.assertEqual(rules(REVIEW_THREADS_BEFORE_1252), ["bot-events"] * 3)

    def test_a_pr_keyed_workflow_group_passes(self):
        fixed = REVIEW_THREADS_BEFORE_1252.replace(
            "jobs:",
            "concurrency:\n  group: rt-${{ github.event.pull_request.number || github.event.issue.number }}\njobs:",
            1,
        )
        self.assertEqual(rules(fixed), [])

    def test_comments_need_the_issue_number_in_the_group(self):
        pr_only = REVIEW_THREADS_BEFORE_1252.replace(
            "jobs:", "concurrency:\n  group: rt-${{ github.event.pull_request.number }}\njobs:", 1
        )
        violations = check_workflows.lint("w.yml", pr_only)
        self.assertEqual([v.rule for v in violations], ["bot-events"])
        self.assertIn("issue_comment", violations[0].message)

    def test_a_group_per_run_does_not_pass(self):
        unkeyed = REVIEW_THREADS_BEFORE_1252.replace(
            "jobs:", "concurrency:\n  group: rt-${{ github.run_id }}\njobs:", 1
        )
        self.assertEqual(rules(unkeyed), ["bot-events"] * 3)

    def test_ci_before_1040_lets_pwsh_miss_a_failing_line(self):
        self.assertEqual(rules(CI_BEFORE_1040), ["windows-shell"])

    def test_bash_on_the_step_or_in_defaults_passes(self):
        on_step = CI_BEFORE_1040.replace("        run: |", "        shell: bash\n        run: |")
        in_job = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest", "    runs-on: windows-latest\n    defaults:\n      run:\n        shell: bash"
        )
        in_workflow = "defaults:\n  run:\n    shell: bash\n" + CI_BEFORE_1040
        for text in (on_step, in_job, in_workflow):
            self.assertEqual(rules(text), [])

    def test_a_windows_runner_from_the_matrix_is_seen(self):
        matrix = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix:\n        os: [ubuntu-latest, windows-latest]\n    runs-on: ${{ matrix.os }}",
        )
        included = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix:\n        include:\n          - os: windows-2022\n    runs-on: ${{ matrix.os }}",
        )
        linux_only = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix:\n        os: [ubuntu-latest, macos-15]\n    runs-on: ${{ matrix.os }}",
        )
        self.assertEqual(rules(matrix), ["windows-shell"])
        self.assertEqual(rules(included), ["windows-shell"])
        self.assertEqual(rules(linux_only), [])

    def test_a_label_built_around_the_matrix_value_is_seen(self):
        built = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix:\n        version: ['2022']\n    runs-on: windows-${{ matrix.version }}",
        )
        self.assertEqual(rules(built), ["windows-shell"])

    def test_a_matrix_read_only_at_run_time_counts_as_windows(self):
        from_json = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix:\n        os: ${{ fromJSON(needs.plan.outputs.os) }}\n    runs-on: ${{ matrix.os }}",
        )
        whole = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix: ${{ fromJSON(needs.plan.outputs.matrix) }}\n    runs-on: ${{ matrix.os }}",
        )
        self.assertEqual(rules(from_json), ["windows-shell"])
        self.assertEqual(rules(whole), ["windows-shell"])

    def test_an_entry_an_include_completes_counts_as_windows(self):
        completed = CI_BEFORE_1040.replace(
            "    runs-on: windows-latest",
            "    strategy:\n      matrix:\n        os: [windows]\n        include:\n          - version: '2022'\n          - os: ubuntu\n            version: latest\n    runs-on: ${{ matrix.os }}-${{ matrix.version }}",
        )
        self.assertEqual(rules(completed), ["windows-shell"])

    def test_sh_does_not_pass(self):
        self.assertEqual(
            rules(CI_BEFORE_1040.replace("        run: |", "        shell: sh\n        run: |")), ["windows-shell"]
        )

    def test_explicit_pwsh_does_not_pass(self):
        self.assertEqual(
            rules(CI_BEFORE_1040.replace("        run: |", "        shell: pwsh\n        run: |")), ["windows-shell"]
        )

    def test_rust_cache_without_save_if_does_not_pass(self):
        missing = """
permissions: {}
on:
  pull_request:
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2
"""
        self.assertEqual(rules(missing), ["rust-cache-save-policy"])

    def test_rust_cache_with_true_or_incomplete_save_if_does_not_pass(self):
        for bad_value in ("true", "${{ github.ref == 'refs/heads/main' }}", "${{ github.event_name == 'push' }}"):
            wf = f"""
permissions: {{}}
on:
  pull_request:
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2
        with:
          save-if: {bad_value}
"""
            with self.subTest(save_if=bad_value):
                self.assertEqual(rules(wf), ["rust-cache-save-policy"])

    def test_rust_cache_with_main_push_or_false_save_if_passes(self):
        for good_value in (check_workflows.RUST_CACHE_SAVE_IF, "false", "'false'"):
            wf = f"""
permissions: {{}}
on:
  pull_request:
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - uses: Swatinem/rust-cache@d1527c8f67ef9af357290475d4af4b0fab8f12e0 # v2
        with:
          save-if: {good_value}
"""
            with self.subTest(save_if=good_value):
                self.assertEqual(rules(wf), [])

    def test_a_checkout_on_pull_request_target_does_not_pass(self):
        for uses in (
            "actions/checkout@v4",
            "actions/checkout@11d5960a326750d5838078e36cf38b85af677262",
            "Actions/Checkout@v4",
        ):
            with self.subTest(uses=uses):
                expected = ["action-pin"] if uses.endswith("@v4") else []
                self.assertEqual(rules(PULL_REQUEST_TARGET.format(uses=uses)), expected + ["pull-request-target-checkout"])

    def test_pull_request_target_without_a_checkout_passes(self):
        labeler = "actions/labeler@bf12e9b00b37c5c0ca2b87b79b2daf7891dbda13"
        self.assertEqual(rules(PULL_REQUEST_TARGET.format(uses=labeler)), [])

    def test_a_checkout_on_pull_request_passes(self):
        on_pr = PULL_REQUEST_TARGET.replace("pull_request_target", "pull_request")
        self.assertEqual(rules(on_pr.format(uses="actions/checkout@11d5960a326750d5838078e36cf38b85af677262")), [])


# A pull_request_target run holds a write token and the base's secrets, so a checkout hands both to PR code (#501).
PULL_REQUEST_TARGET = """
permissions: {{}}
on:
  pull_request_target:
    types: [opened, synchronize, reopened]
jobs:
  label:
    runs-on: ubuntu-latest
    steps:
      - uses: {uses}
"""


CHECK_PR = Path(check_workflows_check_pr.CHECK_PR)
CI_YML = Path(check_workflows.WORKFLOWS) / "ci.yml"
KERNEL_ALONE = (
    "cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings",
    "cargo clippy -p fraktor-actor-kernel --all-targets --features test-support -- -D warnings",
    "cargo clippy -p fraktor-actor-kernel --all-targets --features test-support,blocking-api -- -D warnings",
)
EXAMPLES_NO_STD = "cargo check -p fraktor-examples --no-default-features --target thumbv7em-none-eabihf"


class CheckPrTest(unittest.TestCase):
    """check_pr.sh runs what ci.yml's check job runs (#1956).

    The negative control is check_pr.sh before #1956, cut down to the lines
    whose absence let #1920 reach merge_group: no clippy of the kernel alone.
    """

    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.dir = Path(temporary.name)
        self.ci = CI_YML.read_text(encoding="utf-8")

    def check_pr(self, text: str) -> Path:
        path = self.dir / "check_pr.sh"
        path.write_text(text, encoding="utf-8")
        return path

    def messages(self, check_pr: Path = CHECK_PR, ci: str | None = None) -> list[str]:
        workflow = yaml.safe_load(self.ci if ci is None else ci)
        return check_workflows_check_pr.check_pr_violations("ci.yml", workflow, lambda rule, message: message, check_pr)

    def test_check_pr_runs_every_command_of_the_check_job(self):
        self.assertEqual(self.messages(), [])

    def test_check_pr_without_the_kernel_alone_clippy_does_not_pass(self):
        text = CHECK_PR.read_text(encoding="utf-8")
        for command in KERNEL_ALONE:
            line = command.replace("cargo clippy", 'cargo clippy -j "$jobs"') + "\n"
            self.assertIn(line, text)
            text = text.replace(line, "")
        messages = self.messages(self.check_pr(text))
        self.assertEqual(len(messages), 3, messages)
        for command, message in zip(KERNEL_ALONE, messages):
            self.assertIn(f"`{command}`", message)

    def test_the_build_without_std_needs_the_flags_of_its_step(self):
        text = CHECK_PR.read_text(encoding="utf-8").replace(
            'RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-typed',
            'cargo check -j "$jobs" -p fraktor-actor-typed',
        )
        messages = self.messages(self.check_pr(text))
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("RUSTFLAGS='-D warnings' cargo check -p fraktor-actor-typed", messages[0])

    def test_a_cargo_command_added_to_the_job_alone_does_not_pass(self):
        ci = self.ci.replace(
            "          cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings\n",
            "          cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings\n"
            "          cargo clippy -p fraktor-actor-kernel --lib --features blocking-api -- -D warnings\n",
        )
        self.assertEqual(len(self.messages(ci=ci)), 1)
        listed = {"cargo clippy -p fraktor-actor-kernel --lib --features blocking-api -- -D warnings": "reason"}
        with mock.patch.dict(check_workflows_check_pr.MERGE_GROUP_ONLY, listed):
            self.assertEqual(self.messages(ci=ci), [])

    def test_a_command_split_over_lines_is_read_whole(self):
        ci = self.ci.replace(
            "          cargo clippy -p fraktor-actor-kernel --all-targets -- -D warnings\n",
            "          cargo clippy -p fraktor-actor-kernel \\\n            --all-targets --lib -- -D warnings\n",
        )
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("`cargo clippy -p fraktor-actor-kernel --all-targets --lib -- -D warnings`", messages[0])

    def test_rustflags_assigned_before_the_command_count_as_its_flags(self):
        ci = self.ci.replace("        env:\n          RUSTFLAGS: -D warnings\n", "").replace(
            "          cargo check -p fraktor-actor-typed --target",
            '          RUSTFLAGS="-D warnings" cargo check -p fraktor-actor-typed --target',
        )
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 5, messages)
        self.assertFalse([message for message in messages if "fraktor-actor-typed" in message], messages)

    def test_rustflags_of_the_job_and_the_workflow_count(self):
        job = self.ci.replace(
            "      CHECK_TIMEOUT_MINUTES: 54\n", "      CHECK_TIMEOUT_MINUTES: 54\n      RUSTFLAGS: -D warnings\n", 1
        )
        workflow = self.ci.replace("\nenv:\n", "\nenv:\n  RUSTFLAGS: -D warnings\n", 1)
        self.assertNotEqual(job, self.ci)
        self.assertNotEqual(workflow, self.ci)
        for ci in (job, workflow):
            with self.subTest(ci=ci[:40]):
                messages = self.messages(ci=ci)
                self.assertTrue(messages)
                self.assertTrue(all("RUSTFLAGS='-D warnings'" in message for message in messages), messages)

    def test_a_step_added_to_the_job_without_an_entry_does_not_pass(self):
        ci = self.ci.replace(
            "      - name: cargo fmt\n",
            "      - name: cargo doc\n        run: cargo doc --workspace\n      - name: cargo fmt\n",
            1,
        )
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("step `cargo doc` が", messages[0])
        self.assertIn("`cargo doc --workspace`", messages[1])

    def test_a_step_of_the_fast_gates_job_needs_an_entry_too(self):
        # The fast gates left check for a job of their own (#2704); their steps stay in the table.
        ci = self.ci.replace(
            "      - name: check:aislop\n",
            "      - name: aislop twice\n        run: npm run check:aislop\n      - name: check:aislop\n",
        )
        self.assertNotEqual(ci, self.ci)
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("job `fast-gates` の step `aislop twice` が", messages[0])
        moved = self.ci.replace("      - name: Fast gates (docs-only)\n", "      - name: Fast gates\n")
        messages = self.messages(ci=moved)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("job `docs-check` の step `Fast gates` が", messages[0])
        self.assertIn("`Fast gates (docs-only)` に当たる step", messages[1])

    def test_an_entry_left_after_its_step_is_gone_does_not_pass(self):
        ci = self.ci.replace("      - name: Run time against the limit\n", "      - name: Run time\n")
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("`Run time` が", messages[0])
        self.assertIn("`Run time against the limit` に当たる step", messages[1])

    def test_the_kernel_alone_runs_when_the_kernel_is_in_the_scope(self):
        calls = [
            " ".join(command)
            for _, command in check_workflows_check_pr.check_pr_calls(
                CHECK_PR, scope="fraktor-actor fraktor-actor-kernel"
            )
        ]
        for command in KERNEL_ALONE:
            self.assertIn(command, calls)
        self.assertIn(
            "cargo check -p fraktor-actor-kernel --features blocking-api --target thumbv7em-none-eabihf", calls
        )

    def test_a_scope_without_the_kernel_or_the_bundle_skips_their_checks(self):
        calls = [
            " ".join(command)
            for _, command in check_workflows_check_pr.check_pr_calls(CHECK_PR, scope="fraktor-actor-typed")
        ]
        self.assertFalse(
            [call for call in calls if "fraktor-actor-kernel " in call or "no-test-support" in call], calls
        )
        self.assertIn("cargo check -p fraktor-actor-typed --target thumbv7em-none-eabihf", calls)
        self.assertNotIn(EXAMPLES_NO_STD, calls)

    def test_the_examples_without_std_build_for_thumbv7em_when_the_examples_are_in_the_scope(self):
        calls = [
            " ".join(command)
            for _, command in check_workflows_check_pr.check_pr_calls(CHECK_PR, scope="fraktor-examples")
        ]
        self.assertIn(EXAMPLES_NO_STD, calls)


CONDITION_ONE_CALL = (
    '  python3 scripts/condition_one_coverage.py --binary "$coverage_binary" --out "$coverage_profiles/condition-one"\n'
)


class CheckPrJobsTest(unittest.TestCase):
    """Every job of ci.yml says where it runs before merge_group, and check_pr.sh runs the local ones (#1960)."""

    setUp = CheckPrTest.setUp
    check_pr = CheckPrTest.check_pr
    messages = CheckPrTest.messages

    def without(self, line: str) -> Path:
        text = CHECK_PR.read_text(encoding="utf-8")
        self.assertIn(line, text)
        return self.check_pr(text.replace(line, ""))

    def test_a_job_added_to_ci_without_an_entry_does_not_pass(self):
        ci = self.ci.replace(
            "\n  windows:\n", "\n  riscv:\n    runs-on: ubuntu-latest\n    steps:\n      - run: echo\n\n  windows:\n"
        )
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("job `riscv` が", messages[0])

    def test_an_entry_left_after_its_job_is_gone_does_not_pass(self):
        ci = self.ci.replace("\n  windows:\n", "\n  windows-host:\n")
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("job `windows-host` が", messages[0])
        self.assertIn("JOBS の `windows` に当たる job", messages[1])

    def test_each_row_of_a_fixed_os_matrix_is_an_entry(self):
        ci = self.ci.replace(
            "os: [ubuntu-latest, macos-15-intel]", "os: [ubuntu-latest, macos-15-intel, ubuntu-24.04-arm]"
        )
        self.assertNotEqual(ci, self.ci)
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 1, messages)
        self.assertIn("`execution-host-link-check (ubuntu-24.04-arm)`", messages[0])

    def test_check_pr_without_a_command_of_a_local_job_does_not_pass(self):
        messages = self.messages(
            self.without(
                'CARGO_TARGET_DIR="$kernel_tests" cargo test -j "$jobs" --locked --manifest-path tools/kernel-source-tests/Cargo.toml'
                " --lib --no-default-features --features test-support\n"
            )
        )
        self.assertEqual(len(messages), 1, messages)
        self.assertIn(
            "job `kernel-no-std` の `cargo test --manifest-path tools/kernel-source-tests/Cargo.toml", messages[0]
        )

    def test_the_coverage_build_needs_the_flags_of_its_job(self):
        messages = self.messages(self.without('RUSTFLAGS="-C instrument-coverage" '))
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("job `fsm-timer-scan-coverage` の `RUSTFLAGS='-C instrument-coverage' cargo test", messages[0])
        self.assertIn("job `condition-one-coverage` の", messages[1])

    def test_a_script_of_a_local_job_must_run_in_check_pr(self):
        call = CONDITION_ONE_CALL
        text = CHECK_PR.read_text(encoding="utf-8")
        self.assertIn(call, text)
        for label, variant in (
            ("deleted", text.replace(call, "")),
            ("commented", text.replace(call, "  # " + call.lstrip())),
        ):
            with self.subTest(variant=label):
                messages = self.messages(self.check_pr(variant))
                self.assertEqual(len(messages), 1, messages)
                self.assertIn("job `condition-one-coverage` の `scripts/condition_one_coverage.py`", messages[0])

    def test_the_table_of_jobs_holds_without_a_check_job(self):
        ci = self.ci.replace("\n  check:\n", "\n  check-all:\n", 1)
        self.assertNotEqual(ci, self.ci)
        messages = self.messages(ci=ci)
        self.assertEqual(len(messages), 2, messages)
        self.assertIn("job `check-all` が", messages[0])
        self.assertIn("JOBS の `check` に当たる job", messages[1])

    def test_a_job_left_to_merge_group_needs_none_of_its_commands_here(self):
        check_pr = self.without(CONDITION_ONE_CALL)
        moved = {"condition-one-coverage": (check_workflows_check_pr.MERGE_GROUP, "reason")}
        with mock.patch.dict(check_workflows_check_pr.JOBS, moved):
            self.assertEqual(self.messages(check_pr), [])

    def test_the_armv5te_half_is_merge_group_only_until_a_machine_runs_it(self):
        command = [sys.executable, str(check_workflows_check_pr.__file__), "--merge-group-only"]
        armv5te = "cargo test -j 4 --locked --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi"
        host = "cargo test --locked --manifest-path scripts/issue-263/irq-model/Cargo.toml"
        self.assertEqual(subprocess.run([*command, armv5te], check=False).returncode, 0)
        self.assertEqual(subprocess.run([*command, host], check=False).returncode, 1)

    def test_the_lint_does_not_depend_on_the_armv5te_tools_of_the_machine(self):
        armv5te = (
            "cargo test --manifest-path scripts/issue-263/irq-model/Cargo.toml --target armv5te-unknown-linux-gnueabi"
        )
        calls = [" ".join(call) for _, call in check_workflows_check_pr.check_pr_calls(CHECK_PR, "--all")]
        self.assertIn(armv5te, calls)
        self.assertEqual(self.messages(), [])
        with mock.patch.dict(check_workflows_check_pr.MERGE_GROUP_ONLY, {}, clear=True):
            self.assertEqual(self.messages(), [])

    def test_a_scope_that_selects_no_job_runs_none(self):
        calls = check_workflows_check_pr.check_pr_calls(CHECK_PR, scope="fraktor-actor-typed")
        self.assertFalse(
            [call for _, call in calls if any("kernel-source-tests" in word or "irq-model" in word for word in call)]
        )

    def run_id_allocator_with_listed_armv5te(self, check_pr: Path) -> subprocess.CompletedProcess[str]:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            repo = root / "repo"
            scripts = repo / "scripts"
            scripts.mkdir(parents=True)
            (scripts / "check_pr.sh").write_text(check_pr.read_text(encoding="utf-8"), encoding="utf-8")
            stubs = {
                **{
                    name: check_workflows_check_pr.RECORD if name.endswith(".py") else ""
                    for name in check_workflows_check_pr.STUBBED_SCRIPTS
                },
                "scripts/select_rust_scope.py": check_workflows_check_pr.SCOPE,
                "scripts/select_check_pr_jobs.py": check_workflows_check_pr.JOB_SELECTION,
                "scripts/mbt_test_selection.py": check_workflows_check_pr.MBT_SELECTION,
                "scripts/check_workflows_check_pr.py": "#!/usr/bin/env python3\nimport sys\nsys.exit(0)\n",
                "scripts/select_formal_targets.py": check_workflows_check_pr.NO_FORMAL_TARGETS,
            }
            for name, text in stubs.items():
                (repo / name).parent.mkdir(parents=True, exist_ok=True)
                check_workflows_check_pr.write(repo / name, text)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            check_workflows_check_pr.write(bin_dir / "cargo", check_workflows_check_pr.CARGO)
            check_workflows_check_pr.write(bin_dir / "git", check_workflows_check_pr.GIT)
            check_workflows_check_pr.write(bin_dir / "jq", check_workflows_check_pr.JQ)
            check_workflows_check_pr.write(bin_dir / "rustup", check_workflows_check_pr.RUSTUP)
            for tool in check_workflows_check_pr.TOOLS:
                check_workflows_check_pr.write(bin_dir / tool, "#!/bin/sh\n")
            (bin_dir / "python3").symlink_to(sys.executable)
            (root / "cargo.log").touch()
            (root / "scripts.log").touch()
            env = {
                "PATH": f"{bin_dir}:/usr/bin:/bin",
                "HOME": temporary,
                "FRAKTOR_CHECK_PR_LOG_DIR": str(root / "logs"),
                "CHECK_PR_CARGO_LOG": str(root / "cargo.log"),
                "CHECK_PR_SCOPE": "",
                "CHECK_PR_ALL_JOBS": "id-allocator",
                "CHECK_PR_JOBS": "id-allocator",
                "CHECK_PR_SCRIPT_LOG": str(root / "scripts.log"),
            }
            return subprocess.run(
                ["bash", str(scripts / "check_pr.sh")],
                cwd=repo,
                env=env,
                capture_output=True,
                text=True,
                timeout=60,
                check=False,
            )

    def test_armv5te_still_in_merge_group_only_warns_instead_of_failing_check_pr(self):
        result = self.run_id_allocator_with_listed_armv5te(CHECK_PR)
        output = result.stdout + result.stderr
        self.assertEqual(result.returncode, 0, output)
        self.assertIn("::warning::", output)
        self.assertIn("MERGE_GROUP_ONLY", output)

    def test_pre_2042_exit_1_fails_when_armv5te_runs_while_still_in_merge_group_only(self):
        warning_line = '      echo "::warning::\\`$armv5te\\` ran here; remove it from MERGE_GROUP_ONLY in scripts/check_workflows_check_pr.py" >&2\n'
        pre_fix = (
            '      echo "error: \\`$armv5te\\` ran here; remove it from MERGE_GROUP_ONLY in scripts/check_workflows_check_pr.py" >&2\n'
            "      exit 1\n"
        )
        text = CHECK_PR.read_text(encoding="utf-8")
        self.assertIn(warning_line, text)
        result = self.run_id_allocator_with_listed_armv5te(self.check_pr(text.replace(warning_line, pre_fix, 1)))
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)


class ActionPinTests(unittest.TestCase):
    def test_external_steps_require_exact_lowercase_commit(self):
        for ref in ("v6", "main", "abc1234", "A" * 40, "a" * 39, "a" * 41, "g" * 40, "a" * 40 + "/extra"):
            with self.subTest(ref=ref):
                uses = f"owner/repo/subdir@{ref}"
                text = f"permissions: {{}}\njobs:\n  build:\n    steps:\n      - uses: '{uses}'"
                violations = check_workflows.lint("example.yml", text)
                self.assertEqual([v.rule for v in violations], ["action-pin"])
                self.assertIn(uses, violations[0].message)

    def test_reusable_workflows_and_local_paths(self):
        text = """
permissions: {}
jobs:
  external:
    uses: owner/repo/.github/workflows/build.yml@main
  local:
    uses: ./.github/workflows/build.yml
  build:
    steps:
      - uses: ./.github/actions/build
      - uses: docker://alpine:3
      - uses: actions/checkout@d23441a48e516b6c34aea4fa41551a30e30af803 # v6
        with:
          uses: input/value@v1
"""
        self.assertEqual(rules(text), ["action-pin"])
        self.assertEqual(rules(text.replace("@main", "@" + "a" * 40)), [])

    def test_default_scan_includes_composite_steps(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            action = root / "actions" / "build" / "action.yml"
            action.parent.mkdir(parents=True)
            action.write_text("runs:\n  using: composite\n  steps:\n    - uses: actions/cache@v5\n")
            errors = io.StringIO()
            with (
                mock.patch.object(check_workflows, "WORKFLOWS", root / "workflows"),
                redirect_stdout(io.StringIO()),
                redirect_stderr(errors),
            ):
                self.assertEqual(check_workflows.main([]), 1)
            self.assertIn(f"{action}: [action-pin]", errors.getvalue())
            self.assertEqual(check_workflows.lint(str(action), action.read_text().replace("v5", "a" * 40)), [])


class LeanVerifyRunnerSelectionTest(unittest.TestCase):
    """Verify lean-verify.yml routes fork PRs to ubuntu-24.04 and trusted runs to fraktor-lean (#2109)."""

    @staticmethod
    def eval_lean_verify_runs_on(
        runs_on_expr: str, *, event_name: str, repository: str, pr_head_repo: str | None = None
    ) -> list[str] | str:
        import json
        import re

        match = re.fullmatch(
            r"\$\{\{\s*\(github\.event_name != 'pull_request' \|\| "
            r"github\.event\.pull_request\.head\.repo\.full_name == github\.repository\)\s*"
            r"&&\s*fromJSON\('([^']+)'\)\s*\|\|\s*'([^']+)'\s*\}\}",
            runs_on_expr.strip(),
        )
        assert match is not None, f"unexpected runs-on expression: {runs_on_expr!r}"
        trusted_runner = json.loads(match.group(1))
        fallback_runner = match.group(2)
        is_trusted = event_name != "pull_request" or pr_head_repo == repository
        return trusted_runner if is_trusted else fallback_runner

    def test_lean_verify_routes_trusted_events_and_fork_prs(self):
        import yaml

        wf_path = check_workflows.WORKFLOWS / "lean-verify.yml"
        workflow = yaml.safe_load(wf_path.read_text(encoding="utf-8"))
        runs_on = workflow["jobs"]["verify"]["runs-on"]
        expected_self_hosted = ["self-hosted", "linux", "fraktor-lean"]

        self.assertEqual(
            self.eval_lean_verify_runs_on(
                runs_on,
                event_name="pull_request",
                repository="fraktor-io/fraktor-rs",
                pr_head_repo="fraktor-io/fraktor-rs",
            ),
            expected_self_hosted,
        )
        self.assertEqual(
            self.eval_lean_verify_runs_on(
                runs_on,
                event_name="pull_request",
                repository="fraktor-io/fraktor-rs",
                pr_head_repo="external-contributor/fraktor-rs",
            ),
            "ubuntu-24.04",
        )
        self.assertEqual(
            self.eval_lean_verify_runs_on(runs_on, event_name="workflow_dispatch", repository="fraktor-io/fraktor-rs"),
            expected_self_hosted,
        )
        self.assertEqual(
            self.eval_lean_verify_runs_on(runs_on, event_name="schedule", repository="fraktor-io/fraktor-rs"),
            expected_self_hosted,
        )

    @staticmethod
    def load_lean_verify_workflow() -> dict:
        wf_path = check_workflows.WORKFLOWS / "lean-verify.yml"
        return yaml.safe_load(wf_path.read_text(encoding="utf-8"))

    @staticmethod
    def find_step(workflow: dict, name: str) -> dict:
        for step in workflow["jobs"]["verify"]["steps"]:
            if step.get("name") == name:
                return step
        raise AssertionError(f"step not found: {name}")

    def run_prebaked_probe(self, script: str, wf_env: dict, extra_env: dict[str, str]) -> str:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lean_dir = root / "tools" / "lean"
            lean_dir.mkdir(parents=True)
            (lean_dir / "lean-toolchain").write_text("leanprover/lean4:v4.36.0\n", encoding="utf-8")
            prebaked = root / "prebaked-aeneas"
            prebaked.mkdir()
            for tool in ("charon", "aeneas"):
                binary = prebaked / tool
                binary.write_text("#!/bin/sh\necho stub\n", encoding="utf-8")
                binary.chmod(0o755)
            packages = root / "prebaked-packages"
            packages.mkdir()
            github_output = root / "github_output.txt"
            github_output.touch()
            env = {
                "PATH": "/usr/bin:/bin",
                "HOME": temporary,
                "GITHUB_OUTPUT": str(github_output),
                "LEAN_DIR": wf_env["LEAN_DIR"],
                "AENEAS_RELEASE_TAG": wf_env["AENEAS_RELEASE_TAG"],
                "AENEAS_PREBAKED_DIR": str(prebaked),
                "LEAN_TOOLCHAIN_PREBAKED": "leanprover/lean4:v4.36.0",
                "LEAN_PACKAGES_PREBAKED_DIR": str(packages),
                **extra_env,
            }
            result = subprocess.run(
                ["bash", "-c", script], cwd=root, env=env, capture_output=True, text=True, timeout=30, check=False
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            return github_output.read_text(encoding="utf-8").strip()

    def test_prebaked_aeneas_tag_check_rejects_stale_or_missing_image_tag(self):
        workflow = self.load_lean_verify_workflow()
        wf_env = workflow["env"]
        self.assertNotIn("AENEAS_TAG", wf_env)
        self.assertIn("AENEAS_RELEASE_TAG", wf_env)
        script = self.find_step(workflow, "Detect prebaked Layer 1 (Aeneas + Lean + Mathlib)")["run"]
        pinned = wf_env["AENEAS_RELEASE_TAG"]

        self.assertEqual(self.run_prebaked_probe(script, wf_env, {"AENEAS_TAG": pinned}), "hit=true")
        self.assertEqual(
            self.run_prebaked_probe(script, wf_env, {"AENEAS_TAG": "nightly-2025.01.01-0000000"}), "hit=false"
        )
        self.assertEqual(
            self.run_prebaked_probe(
                script, wf_env, {"AENEAS_TAG": pinned, "AENEAS_TAG_PREBAKED": "nightly-2025.01.01-0000000"}
            ),
            "hit=false",
        )
        self.assertEqual(self.run_prebaked_probe(script, wf_env, {}), "hit=false")

    def run_aeneas_download(self, script: str, wf_env: dict, arch: str) -> tuple[int, str, str]:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "tools" / "lean").mkdir(parents=True)
            bin_dir = root / "bin"
            bin_dir.mkdir()
            curl_log = root / "curl.log"
            sha_log = root / "sha.log"
            stubs = {
                "uname": f"#!/bin/sh\necho {arch}\n",
                "curl": f'#!/bin/sh\necho "$@" >> "{curl_log}"\nwhile [ $# -gt 0 ]; do\n  if [ "$1" = "-o" ]; then touch "$2"; shift 2; else shift; fi\ndone\n',
                "sha256sum": f'#!/bin/sh\ncat >> "{sha_log}"\n',
                "tar": "#!/bin/sh\nexit 0\n",
            }
            for name, body in stubs.items():
                path = bin_dir / name
                path.write_text(body, encoding="utf-8")
                path.chmod(0o755)
            env = {
                "PATH": f"{bin_dir}:/usr/bin:/bin",
                "HOME": temporary,
                "GITHUB_WORKSPACE": temporary,
                "GITHUB_REPOSITORY": "fraktor-io/fraktor-rs",
                **{k: str(v) for k, v in wf_env.items()},
            }
            result = subprocess.run(
                ["bash", "-c", script], cwd=root, env=env, capture_output=True, text=True, timeout=30, check=False
            )
            curl_out = curl_log.read_text(encoding="utf-8") if curl_log.exists() else ""
            sha_out = sha_log.read_text(encoding="utf-8") if sha_log.exists() else ""
            return result.returncode, curl_out, sha_out

    def test_aeneas_fallback_selects_arch_specific_binaries_and_cache_key(self):
        workflow = self.load_lean_verify_workflow()
        wf_env = workflow["env"]
        cache_key = self.find_step(workflow, "Cache the Aeneas release")["with"]["key"]
        self.assertIn("${{ runner.arch }}", cache_key)
        self.assertIn("AENEAS_SHA256_ARM64", cache_key)
        self.assertIn("AENEAS_LEAN_BUILD_SHA256_ARM64", cache_key)

        script = self.find_step(workflow, "Download and check the Aeneas release")["run"]

        arm_rc, arm_curl, arm_sha = self.run_aeneas_download(script, wf_env, "aarch64")
        self.assertEqual(arm_rc, 0, arm_curl)
        self.assertIn("aeneas-linux-aarch64.tar.gz", arm_curl)
        self.assertIn("lean-build-aeneas-aarch64-unknown-linux-gnu.tar.gz", arm_curl)
        self.assertNotIn("x86_64", arm_curl)
        self.assertIn(wf_env["AENEAS_SHA256_ARM64"], arm_sha)
        self.assertIn(wf_env["AENEAS_LEAN_BUILD_SHA256_ARM64"], arm_sha)

        x86_rc, x86_curl, x86_sha = self.run_aeneas_download(script, wf_env, "x86_64")
        self.assertEqual(x86_rc, 0, x86_curl)
        self.assertIn("aeneas-linux-x86_64.tar.gz", x86_curl)
        self.assertIn("lean-build-aeneas-x86_64-unknown-linux-gnu.tar.gz", x86_curl)
        self.assertIn(wf_env["AENEAS_SHA256"], x86_sha)
        self.assertIn(wf_env["AENEAS_LEAN_BUILD_SHA256"], x86_sha)

        bad_rc, _, _ = self.run_aeneas_download(script, wf_env, "riscv64")
        self.assertNotEqual(bad_rc, 0)


class LinuxCoverageTests(unittest.TestCase):
    def setUp(self):
        workflow = yaml.safe_load((check_workflows.WORKFLOWS / "linux-coverage.yml").read_text())
        self.steps = workflow["jobs"]["coverage"]["steps"]
        self.by_id = {step["id"]: step for step in self.steps if "id" in step}

    def test_each_launch_of_the_same_binary_gets_a_private_profile_directory(self):
        script = self.by_id["tests"]["run"]
        runner = script.split("<<'EOF'\n", 1)[1].split("\nEOF", 1)[0]
        with tempfile.TemporaryDirectory() as tmp:
            paths = []
            for _ in range(2):
                output = subprocess.check_output(
                    ["bash", "-c", runner, "runner", "printenv", "LLVM_PROFILE_FILE"],
                    env={
                        "RUNNER_TEMP": tmp,
                        "LLVM_PROFILE_FILE": f"{tmp}/workspace-%p-%14m.profraw",
                        "PATH": "/usr/bin:/bin",
                    },
                    text=True,
                    stderr=subprocess.PIPE,
                )
                path = Path(output.strip())
                self.assertTrue(path.parent.is_dir())
                self.assertIn("%p", path.name)
                self.assertIn("%m", path.name)
                paths.append(path.parent)
            self.assertNotEqual(*paths)

    def test_profile_staging_preserves_the_workspace_path(self):
        staging = self.by_id["tests"]["run"].split('cp "$RUNNER_TEMP/launches.tsv" diagnostics/\n', 1)[1]
        prefix_script = staging.split("while IFS=", 1)[0]
        for prefix in (
            "/work/fraktor-rs/fraktor-rs/target/llvm-cov-target/fraktor-rs",
            "/build-%cache/target/scallop",
            "/target/%workspace",
            "/target/",
        ):
            with self.subTest(prefix=prefix), tempfile.TemporaryDirectory() as tmp:
                diagnostics = Path(tmp) / "diagnostics"
                diagnostics.mkdir()
                profile = prefix + ("-" if not prefix.endswith("/") else "") + "%p-%14m.profraw"
                result = subprocess.run(
                    ["bash", "-ec", prefix_script],
                    cwd=tmp,
                    env={"LLVM_PROFILE_FILE": profile},
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if prefix.endswith("/"):
                    self.assertNotEqual(result.returncode, 0)
                else:
                    self.assertEqual(result.returncode, 0, result.stderr)
                    self.assertEqual((diagnostics / "profile-prefix.txt").read_text(), prefix + "\n")

    def test_dump_is_separate_from_lcov_and_survives_failed_reconciliation(self):
        self.assertNotIn("--dump", self.by_id["reports"]["run"])
        self.assertIn("diagnostics", self.by_id)
        step = self.by_id["diagnostics"]
        self.assertIn("always()", step["if"])
        self.assertIn("LLVM_COV_FLAGS=--dump cargo llvm-cov report --lcov", step["run"])
        self.assertIn("> /dev/null 2> diagnostics/export.stderr", step["run"])
        self.assertNotIn("llvm.info", step["run"])
        self.assertIn("llvm-profdata show --all-functions --counts", step["run"])
        evidence = next(s for s in self.steps if s.get("with", {}).get("name") == "linux-coverage-evidence")
        self.assertEqual(evidence["if"], "always()")
        for path in ("binaries.jsonl", "diagnostics/"):
            self.assertIn(path, evidence["with"]["path"].splitlines())

    def test_mismatch_blocks_publication_even_when_the_export_succeeds(self):
        self.assertIn("integrity", self.by_id)
        gate = self.by_id["integrity"]
        self.assertIn("always()", gate["if"])
        for artifact in ("html", "lcov"):
            self.assertLess(self.steps.index(gate), self.steps.index(self.by_id[artifact]))
            self.assertNotIn("if", self.by_id[artifact])
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "diagnostics").mkdir()
            (root / "diagnostics/profiles.tsv").write_text("binary\traw\tstaged.profraw\n")
            for name, message in [
                ("diagnostics/merged-inputs.txt", "other.profraw"),
                ("reports.log", "warning: 13342 functions have mismatched data"),
                ("diagnostics/export.stderr", "warning: 1 functions have mismatched data"),
                ("diagnostics/individual.stderr", "hash-mismatch: rejected"),
                ("reports.log", "warning: unknown functions have mismatched data"),
                ("reports.log", "clean"),
            ]:
                for log in ("reports.log", "diagnostics/export.stderr", "diagnostics/individual.stderr"):
                    (root / log).write_text((message if log == name else "ok") + "\n")
                (root / "diagnostics/merged-inputs.txt").write_text(
                    (message if name.endswith("merged-inputs.txt") else "staged.profraw") + "\n"
                )
                result = subprocess.run(
                    ["bash", "-eo", "pipefail", "-c", gate["run"]],
                    cwd=root,
                    check=False,
                    env={"GITHUB_STEP_SUMMARY": str(root / "summary"), "PATH": "/usr/bin:/bin"},
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(result.returncode == 0, message == "clean", (message, result.stderr))
                if "13342" in message:
                    self.assertIn("13342", (root / "summary").read_text())


if __name__ == "__main__":
    unittest.main()
