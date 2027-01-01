#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Unit tests for scripts/select_pr_ci_jobs.py (#2281)."""

from __future__ import annotations

import io
import json
import os
import posixpath
import re
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))

import gha_expr  # noqa: E402
import select_fast_gates  # noqa: E402
import select_pr_ci_jobs as mod  # noqa: E402
import yaml  # noqa: E402

WORKFLOWS = mod.ROOT / ".github" / "workflows"
SELECTOR = "pr-ci-jobs"

ALL_TRUE = {job: True for job in mod.HEAVY_JOBS}
ALL_FALSE = {job: False for job in mod.HEAVY_JOBS}


def _only(*jobs: str) -> dict[str, bool]:
    selected = set(jobs)
    return {job: job in selected for job in mod.HEAVY_JOBS}


def _run_git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


def _init_temp_repo(root: Path) -> str:
    _run_git(root, "init", "-q", "-b", "main")
    _run_git(root, "config", "user.email", "test@example.com")
    _run_git(root, "config", "user.name", "Test User")
    (root / "README.md").write_text("init\n", encoding="utf-8")
    _run_git(root, "add", "README.md")
    _run_git(root, "commit", "-q", "-m", "init")
    return _run_git(root, "rev-parse", "HEAD")


_EMBED = re.compile(r"\binclude_(?:str|bytes)\s*!\s*[(\[{]")
_PLAIN_LITERAL = re.compile(r'\s*"([^"\\]*)"\s*,?\s*[)\]}]')
_NOT_CODE = re.compile(
    r"//[^\n]*|/\*.*?\*/|(?<!\w)b?r(#*)\".*?\"\1|\"(?:[^\"\\]|\\.)*\"|'(?:[^'\\\n]|\\[^\n]+?)'", re.S
)


def _blank_comments_and_literals(text: str) -> str:
    """Spaces over Rust comments and string and char literals, keeping every offset and newline."""
    return _NOT_CODE.sub(lambda found: re.sub(r"[^\n]", " ", found.group()), text)


def markdown_embed_problems(rs_path: str, text: str) -> tuple[int, list[str]]:
    """Count the include_str!/include_bytes! calls in one .rs and list each that a docs-only PR could change or that cannot be resolved."""
    calls, problems = 0, []
    for found in _EMBED.finditer(_blank_comments_and_literals(text)):
        calls += 1
        where = f"{rs_path}:{text.count(chr(10), 0, found.start()) + 1}"
        literal = _PLAIN_LITERAL.match(text, found.end())
        if literal is None:
            problems.append(f"{where}: the argument is not one plain string literal, so its target cannot be resolved")
            continue
        target = posixpath.normpath(posixpath.join(posixpath.dirname(rs_path), literal.group(1)))
        if literal.group(1).startswith("/") or target == ".." or target.startswith("../"):
            problems.append(f"{where}: {literal.group(1)!r} resolves outside the repository")
        elif mod.docs_only("pull_request", [target]):
            problems.append(f"{where}: embeds {target}; add it to DOCS_ONLY_EXCLUDED in scripts/select_pr_ci_jobs.py")
    return calls, problems


class SelectPrCiJobsSafeSkipTests(unittest.TestCase):
    def test_examples_only_skips_all_heavy_jobs(self) -> None:
        result = mod.select_pr_ci_jobs("pull_request", ["examples/examples/classic_timers.rs", "examples/README.md"])
        self.assertEqual(result, ALL_FALSE)

    def test_docs_and_specs_and_ledger_only_skips_all_heavy_jobs(self) -> None:
        files = [
            "docs/guides/testing-and-verification.md",
            "specs/requirements/substream_lifecycle/ears.yaml",
            "ledger/nodes.yaml",
            "quint-verify/substream_lifecycle.json",
            "README.md",
            "README.ja.md",
            "AGENTS.md",
        ]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_stream_crates_and_lean_only_skips_all_heavy_jobs(self) -> None:
        files = [
            "crates/stream-testkit/bundle/src/lib.rs",
            "crates/stream-typed/kernel/src/lib.rs",
            "tools/lean/product/StreamDomain/Proofs.lean",
        ]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_stream_kernel_runs_no_std_reentry_and_skips_other_heavy_jobs(self) -> None:
        # tools/no-std-reentry-verify/Cargo.toml directly depends on fraktor-stream-kernel.
        files = ["crates/stream/kernel/src/lib.rs", "crates/stream/domain/src/attributes.rs"]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), _only("no-std-reentry"))

    def test_testkit_typed_only_skips_all_heavy_jobs(self) -> None:
        files = ["crates/actor-testkit-typed/bundle/src/logging_test_kit/logging_event.rs"]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_independent_crates_skip_all_heavy_jobs_and_are_not_docs_only(self) -> None:
        files = [
            "crates/stream-testkit/bundle/src/lib.rs",
            "crates/fraktor-stream-typed-kernel/src/lib.rs",
            "crates/actor-testkit/bundle/src/lib.rs",
            "crates/fraktor-testkit-typed/src/lib.rs",
        ]
        crate_map = {
            path.removesuffix("/src/lib.rs"): pkg
            for path, pkg in zip(
                files,
                (
                    "fraktor-stream-testkit",
                    "fraktor-stream-typed-kernel",
                    "fraktor-testkit",
                    "fraktor-testkit-typed",
                ),
                strict=True,
            )
        }
        for event in ("pull_request", "merge_group"):
            with self.subTest(event=event):
                self.assertFalse(mod.docs_only(event, files))
                self.assertEqual(mod.select_pr_ci_jobs(event, files, crate_map=crate_map), ALL_FALSE)
        for path in files:
            with self.subTest(path=path):
                self.assertEqual(mod.select_pr_ci_jobs("pull_request", [path], crate_map=crate_map), ALL_FALSE)

    def test_persistence_remote_and_cluster_crates_skip_all_heavy_jobs(self) -> None:
        # select_pr_ci_jobs_closure_test.py reads from the manifests that no heavy job builds them.
        files = [
            "crates/persistence/kernel/src/lib.rs",
            "crates/persistence-typed/domain/src/lib.rs",
            "crates/persistence-query/bundle/Cargo.toml",
            "crates/remote/adaptor-tokio/tests/a_test.rs",
            "crates/remote-testkit/bundle/src/lib.rs",
            "crates/cluster/domain/src/lib.rs",
            "crates/cluster-sharding/domain/src/lib.rs",
        ]
        for event in ("pull_request", "merge_group"):
            for paths in (files, *([path] for path in files)):
                with self.subTest(event=event, paths=paths):
                    self.assertFalse(mod.docs_only(event, paths))
                    self.assertEqual(mod.select_pr_ci_jobs(event, paths), ALL_FALSE)

    def test_a_shared_input_beside_a_persistence_change_still_selects_its_jobs(self) -> None:
        persistence = "crates/persistence/kernel/src/lib.rs"
        for other in (
            "crates/actor/kernel/src/lib.rs",
            "crates/actor/port/src/lib.rs",
            "crates/actor/domain/src/lib.rs",
            "Cargo.toml",
            "Cargo.lock",
            ".github/workflows/ci.yml",
            "scripts/condition_one_coverage.py",
            "crates/fraktor-persistencefoo/src/lib.rs",
            "crates/persistence/unknown/src/lib.rs",
        ):
            with self.subTest(other=other):
                self.assertEqual(mod.select_pr_ci_jobs("pull_request", [persistence, other]), ALL_TRUE)
        stream = [persistence, "crates/stream/kernel/src/lib.rs"]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", stream), _only("no-std-reentry"))

    def test_a_quint_spec_of_a_skipped_crate_still_selects_the_quint_checks(self) -> None:
        for path in (
            "crates/persistence/kernel/specs/impl/a_impl.qnt",
            "crates/remote/domain/specs/boundary/a_boundary.qnt",
            "crates/cluster/domain/specs/interface/a_contract.qnt",
        ):
            with self.subTest(path=path):
                self.assertEqual(mod.select_pr_ci_jobs("pull_request", [path]), ALL_FALSE)
                self.assertTrue(mod.needs_quint_pr_checks("pull_request", [path]))

    def test_unknown_crate_with_a_known_prefix_fails_closed(self) -> None:
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", ["crates/fraktor-testkitfoo/src/lib.rs"]), ALL_TRUE)

    def test_actor_typed_only_runs_no_std_reentry_and_skips_other_heavy_jobs(self) -> None:
        # tools/no-std-reentry-verify/Cargo.toml directly depends on fraktor-actor-typed-kernel.
        files = ["crates/actor-typed/kernel/src/behavior.rs"]
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), _only("no-std-reentry"))

    def test_mbt_replay_for_quint_skips_all_heavy_jobs(self) -> None:
        reader = lambda _p: json.dumps({"job": "quint", "source": "crates/stream/kernel/src/lib.rs"})
        result = mod.select_pr_ci_jobs(
            "pull_request", ["mbt-replays/stream-substream-lifecycle.json"], read_file=reader
        )
        self.assertEqual(result, ALL_FALSE)

    def test_mbt_replay_for_kernel_no_std_runs_only_kernel_no_std(self) -> None:
        reader = lambda _p: json.dumps({"job": "kernel-no-std", "source": "crates/actor/kernel/src/lib.rs"})
        result = mod.select_pr_ci_jobs("pull_request", ["mbt-replays/child-order.json"], read_file=reader)
        self.assertEqual(result, _only("kernel-no-std"))

    def test_adaptor_and_actor_scoped_jobs(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/actor/adaptor-std/src/lib.rs"]),
            _only("no-std-reentry", "embedded-link-check"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/actor/adaptor-tokio/src/boundary.rs"]),
            _only("embedded-link-check"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/actor/bundle/src/lib.rs"]), _only("embedded-link-check")
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["crates/actor/bundle/tests/death_watch_traces.json"]),
            _only("embedded-link-check", "kernel-no-std", "condition-one-coverage"),
        )

    def test_mixed_stream_and_website_pr_skips_heavy_jobs_but_is_not_docs_only(self) -> None:
        files = ["crates/stream-testkit/bundle/src/lib.rs", "website/zensical.toml"]
        self.assertFalse(mod.docs_only("pull_request", files))
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", files), ALL_FALSE)

    def test_tool_specific_paths_run_owning_jobs(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/no-std-reentry-verify/src/lib.rs"]), _only("no-std-reentry")
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/kernel-source-tests/Cargo.toml"]),
            _only("kernel-no-std", "condition-one-coverage"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/embedded-link-check/check.py"]), _only("embedded-link-check")
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["tools/execution-host-link-check/check.py"]),
            _only("execution-host-link-check"),
        )


class SelectPrCiJobsFailClosedTests(unittest.TestCase):
    def test_global_fail_closed_paths_enable_all_heavy_jobs(self) -> None:
        fail_closed_paths = [
            "Cargo.toml",
            "Cargo.lock",
            "rust-toolchain.toml",
            ".github/workflows/ci.yml",
            ".github/actions/quint-evaluator/action.yml",
            ".github/release-gate.py",
            "scripts/select_pr_ci_jobs.py",
            "tools/syn-check/src/main.rs",
            "crates/actor/kernel/src/kernel/executor/actor_cell.rs",
            "crates/actor/port/src/lib.rs",
            "crates/actor/domain/src/lib.rs",
            "crates/fraktor-new-unknown-crate/src/lib.rs",
            "UNKNOWN_TOP_LEVEL_FILE",
            "../escape.rs",
            "/absolute/path.rs",
            "",
        ]
        for path in fail_closed_paths:
            with self.subTest(path=path):
                self.assertEqual(mod.select_pr_ci_jobs("pull_request", ["docs/guide.md", path]), ALL_TRUE)

    def test_a_merge_group_to_main_selects_as_a_pull_request_does(self) -> None:
        # #576: a merge group runs the heavy jobs its own change selects.
        for paths in (
            ["crates/actor/kernel/specs/impl/frequency_sketch_impl.qnt"],
            ["crates/stream/kernel/src/lib.rs"],
            ["tools/lean/Demo.lean"],
            ["crates/actor/kernel/src/lib.rs"],
        ):
            expected = mod.select_pr_ci_jobs("pull_request", paths)
            for base_ref in ("main", "refs/heads/main"):
                with self.subTest(paths=paths, base_ref=base_ref):
                    self.assertEqual(mod.select_pr_ci_jobs("merge_group", paths, base_ref=base_ref), expected)
        self.assertNotEqual(mod.select_pr_ci_jobs("merge_group", ["tools/lean/Demo.lean"]), ALL_TRUE)

    def test_other_events_enable_all_heavy_jobs_when_not_docs_only(self) -> None:
        for event in ("push", "workflow_dispatch", ""):
            with self.subTest(event=event):
                self.assertEqual(mod.select_pr_ci_jobs(event, ["crates/stream/kernel/src/lib.rs"]), ALL_TRUE)
        for event in ("workflow_dispatch", ""):
            with self.subTest(event=event):
                self.assertEqual(mod.select_pr_ci_jobs(event, ["docs/guide.md"]), ALL_TRUE)

    def test_non_main_base_ref_enables_all_heavy_jobs(self) -> None:
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", ["docs/guide.md"], base_ref="release/1.0"), ALL_TRUE)
        self.assertEqual(mod.select_pr_ci_jobs("merge_group", ["docs/guide.md"], base_ref="refs/heads/dev"), ALL_TRUE)
        self.assertEqual(mod.select_pr_ci_jobs("push", ["docs/guide.md"], base_ref="refs/heads/dev"), ALL_TRUE)

    def test_none_or_empty_paths_enable_all_heavy_jobs(self) -> None:
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", None), ALL_TRUE)
        self.assertEqual(mod.select_pr_ci_jobs("pull_request", []), ALL_TRUE)

    def test_unreadable_or_invalid_mbt_replay_fails_closed_for_mbt_jobs(self) -> None:
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["mbt-replays/missing.json"], read_file=lambda _p: None),
            _only("kernel-no-std", "no-std-reentry"),
        )
        self.assertEqual(
            mod.select_pr_ci_jobs("pull_request", ["mbt-replays/bad.json"], read_file=lambda _p: "{invalid"),
            _only("kernel-no-std", "no-std-reentry"),
        )


class DocsOnlyTests(unittest.TestCase):
    """pull_request, merge_group, and push to main with exclusively docs-only paths skip heavy CI (#249)."""

    def test_docs_website_and_semantic_verify_paths_are_docs_only_across_supported_events(self) -> None:
        path_sets = (
            ["README.md"],
            ["docs/design/ci-md-only-skip-design.md", "README.ja.md"],
            ["tools/syn-check/README.md"],
            ["docs/assets/logo.png"],
            ["README.ja.md", "README.md", "docs/assets/logo.png"],
            ["ledger/nodes.yaml"],
            ["ledger/nodes.yaml", "docs/foo.md", "ledger/README.md", "website/zensical.toml"],
            ["scripts/issue-263/README.md", "benchmarks/actor-compare/README.md", "docs/guides/coding-rules.md"],
            [
                "website/zensical.toml",
                "website/scripts/build_site.py",
                "website/assets/app.js",
                "website/docs/index.md",
            ],
            [
                "tools/doc-semantic-verify/claims.yaml",
                "tools/doc-semantic-verify/schema.json",
                "tools/doc-semantic-verify/verify.py",
                "tools/doc-semantic-verify/Proof.lean",
                "tools/doc-semantic-verify/scripts/run_tests.sh",
            ],
            [
                "docs/guides/testing-and-verification.md",
                "README.md",
                "website/zensical.toml",
                "tools/doc-semantic-verify/verify.py",
            ],
        )
        event_refs = (
            ("pull_request", "main"),
            ("merge_group", "main"),
            ("merge_group", "refs/heads/main"),
            ("push", "main"),
            ("push", "refs/heads/main"),
        )
        for event, base_ref in event_refs:
            for paths in path_sets:
                with self.subTest(event=event, base_ref=base_ref, paths=paths):
                    self.assertTrue(mod.docs_only(event, paths, base_ref=base_ref))
                    self.assertEqual(mod.select_pr_ci_jobs(event, paths, base_ref=base_ref), ALL_FALSE)

    def test_markdown_a_build_or_rust_test_may_read_is_not_docs_only(self) -> None:
        self.assertTrue(mod.docs_only("pull_request", ["tools/doc-semantic-verify/tests/case.md"]))
        for path in (
            "tools/syn-check/tests/legacy_ui/RESULTS.md",
            "tools/syn-check/tests/ui/legacy/SUMMARY.md",
            "tools/no-std-reentry-verify/src/notes.md",
            "crates/actor/bundle/README.md",
        ):
            self.assertFalse(mod.docs_only("pull_request", [path]), path)

    def test_github_allowlisted_docs_and_metadata_are_docs_only(self) -> None:
        allowed_sets = (
            [".github/index.md"],
            [".github/index.ja.md"],
            [".github/workflows/README.md"],
            [".github/PULL_REQUEST_TEMPLATE.md"],
            [".github/CODEOWNERS"],
            [".github/ISSUE_TEMPLATE/bug_report.md"],
            [".github/ISSUE_TEMPLATE/config.yml"],
            [".github/ISSUE_TEMPLATE/enhancement_request.md"],
            [".github/ISSUE_TEMPLATE/feature.yaml"],
            [
                ".github/index.md",
                ".github/workflows/README.md",
                ".github/CODEOWNERS",
                ".github/ISSUE_TEMPLATE/config.yml",
                "docs/guides/coding-rules.md",
            ],
        )
        for event, base_ref in (
            ("pull_request", "main"),
            ("merge_group", "refs/heads/main"),
            ("push", "refs/heads/main"),
        ):
            for paths in allowed_sets:
                with self.subTest(event=event, paths=paths):
                    self.assertTrue(mod.docs_only(event, paths, base_ref=base_ref))
                    self.assertEqual(mod.select_pr_ci_jobs(event, paths, base_ref=base_ref), ALL_FALSE)

    def test_github_executable_and_unknown_paths_fail_closed(self) -> None:
        disallowed_sets = (
            [".github/workflows/ci.yml"],
            [".github/workflows/docs.yaml"],
            [".github/actions/setup/action.yml"],
            [".github/actions/quint-evaluator/README.md"],
            [".github/release-gate.py"],
            [".github/scripts/helper.sh"],
            [".github/ISSUE_TEMPLATE/helper.py"],
            [".github/ISSUE_TEMPLATE/check.sh"],
            [".github/tests/test_release.py"],
            [".github/tests/README.md"],
            [".github/dependabot.yml"],
            [".github/unknown-config.toml"],
            [".github/CODEOWNERS", ".github/workflows/ci.yml"],
            [".github/index.md", "crates/actor/bundle/src/lib.rs"],
        )
        for paths in disallowed_sets:
            with self.subTest(paths=paths):
                self.assertFalse(mod.docs_only("pull_request", paths, base_ref="main"))
                selected = mod.select_pr_ci_jobs("pull_request", paths, base_ref="main")
                self.assertTrue(any(selected.values()), selected)
        for paths in disallowed_sets[:-1]:
            with self.subTest(fail_closed_all_true=paths):
                self.assertEqual(mod.select_pr_ci_jobs("pull_request", paths, base_ref="main"), ALL_TRUE)

    def test_mixing_any_non_docs_path_fails_closed_across_all_three_events(self) -> None:
        disallowed = (
            "Cargo.toml",
            "Cargo.lock",
            ".gitignore",
            "crates/actor/bundle/src/lib.rs",
            ".github/workflows/docs-ci.yml",
            "scripts/select_pr_ci_jobs.py",
            "tools/lean/Main.lean",
            "tools/syn-check/src/main.rs",
            "tools/license-headers/license_headers.py",
            "docs/foo.rs",
            "docs/design/x.tsv",
            "docs/assets/logo.PNG",
            "docs/assets/logo.jpg",
            "docs/assets/logo.svg",
            "docs/assets/logo.png.rs",
            ".github/assets/logo.png",
            "crates/actor/bundle/assets/logo.png",
            "tools/syn-check/src/logo.png",
            "tools/syn-check/tests/ui/logo.png",
            "tools/doc-semantic-verify/foo.qnt",
            "website/foo.qnt",
            "website/../Cargo.toml",
            "../outside.md",
            "/abs/README.md",
            "",
        )
        event_refs = (("pull_request", "main"), ("merge_group", "refs/heads/main"), ("push", "refs/heads/main"))
        for event, base_ref in event_refs:
            for bad_path in disallowed:
                paths = ["README.md", "docs/assets/logo.png", "website/zensical.toml", bad_path]
                with self.subTest(event=event, bad_path=bad_path):
                    self.assertFalse(mod.docs_only(event, paths, base_ref=base_ref))
                    if event == "push":
                        self.assertEqual(mod.select_pr_ci_jobs(event, paths, base_ref=base_ref), ALL_TRUE)
                    if event == "merge_group":
                        self.assertEqual(
                            mod.select_pr_ci_jobs(event, paths, base_ref=base_ref),
                            mod.select_pr_ci_jobs("pull_request", paths),
                        )

    def test_only_the_exact_ledger_file_is_docs_only_and_mixing_it_fails_closed(self) -> None:
        disallowed = (
            "ledger/tools/pekko_baseline.py",
            "ledger/tools/ledger_node_check.py",
            "ledger/other.yaml",
            "ledger/capabilities.yaml",
            "ledger/nodes.yml",
            "ledger/nodes.yaml.bak",
            "ledger/nodes.yaml/x",
            "ledger/nodes.yaml/",
            "ledger/sub/nodes.yaml",
            "ledger/mbt-targets/actor.json",
            "Ledger/nodes.yaml",
            "x/ledger/nodes.yaml",
            "nodes.yaml",
            "./ledger/nodes.yaml",
            " ledger/nodes.yaml",
            "ledger/nodes.yaml ",
            "ledger\\nodes.yaml",
            "ledger//nodes.yaml",
            "ledger/../ledger/nodes.yaml",
            "/ledger/nodes.yaml",
            "crates/actor/kernel/src/lib.rs",
            "crates/actor/kernel/specs/a.qnt",
            "tools/lean/product/PoolDrain/Proofs.lean",
            "tools/xtask/xtask/src/goal_complete_gate.rs",
            "scripts/check_fast_gates.sh",
            ".github/workflows/ci.yml",
            "Cargo.toml",
        )
        for event, base_ref in (("pull_request", "main"), ("merge_group", "refs/heads/main")):
            for path in disallowed:
                with self.subTest(event=event, path=path):
                    self.assertFalse(mod.docs_only(event, [path], base_ref=base_ref))
                    for paths in (["ledger/nodes.yaml", path], [path, "ledger/nodes.yaml", "docs/foo.md"]):
                        self.assertFalse(mod.docs_only(event, paths, base_ref=base_ref), paths)
                    if not path.startswith("crates/"):
                        self.assertTrue(
                            mod.run_check_tools(event, ["ledger/nodes.yaml", path], base_ref=base_ref), path
                        )

    def test_other_events_targets_and_unknown_changes_fail_closed(self) -> None:
        for event in ("workflow_dispatch", "schedule", ""):
            self.assertFalse(mod.docs_only(event, ["README.md"]), event)
            self.assertEqual(mod.select_pr_ci_jobs(event, ["README.md"]), ALL_TRUE, event)
        for event, base_ref in (
            ("pull_request", "release"),
            ("pull_request", "refs/heads/dev"),
            ("merge_group", "release"),
            ("merge_group", "refs/heads/dev"),
            ("push", "release"),
            ("push", "refs/heads/dev"),
        ):
            self.assertFalse(mod.docs_only(event, ["README.md"], base_ref=base_ref), (event, base_ref))
            self.assertEqual(
                mod.select_pr_ci_jobs(event, ["README.md"], base_ref=base_ref), ALL_TRUE, (event, base_ref)
            )
        for event in ("pull_request", "merge_group", "push"):
            self.assertFalse(mod.docs_only(event, None))
            self.assertFalse(mod.docs_only(event, []))
            self.assertEqual(mod.select_pr_ci_jobs(event, None), ALL_TRUE)
            self.assertEqual(mod.select_pr_ci_jobs(event, []), ALL_TRUE)

    def test_cli_reports_docs_only_false_when_git_diff_fails(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_file = Path(tmp) / "github_output.txt"
            with redirect_stdout(io.StringIO()):
                mod.main(["--event", "pull_request", "--base", "", "--github-output", str(output_file)])
            self.assertIn(f"{mod.DOCS_ONLY}=false", output_file.read_text(encoding="utf-8").splitlines())

    def test_only_the_two_spec_kind_pages_are_read_by_tests(self) -> None:
        for path in ("docs/design/spec-kind.md", "docs/design/spec-kind.ja.md"):
            self.assertFalse(mod.docs_only("pull_request", [path]), path)
        for path in ("docs/design/spec-kind-notes.md", "docs/design/spec-kinds.ja.md", "docs/spec-kind.md"):
            self.assertTrue(mod.docs_only("pull_request", [path]), path)

    def test_no_rust_source_embeds_markdown(self) -> None:
        listed = subprocess.run(
            ["git", "-C", str(mod.ROOT), "grep", "-lE", "include_(str|bytes)", "--", "*.rs"],
            capture_output=True,
            text=True,
        )
        self.assertIn(listed.returncode, (0, 1), listed.stderr)
        calls, problems = 0, []
        for rs_path in listed.stdout.splitlines():
            found, found_problems = markdown_embed_problems(rs_path, (mod.ROOT / rs_path).read_text(encoding="utf-8"))
            calls += found
            problems += found_problems
        self.assertGreater(calls, 0, "the scan parsed no include_str!/include_bytes! call")
        self.assertEqual(problems, [], "a Rust source embeds a file a docs-only PR may change:\n" + "\n".join(problems))


class MarkdownEmbedProblemsTests(unittest.TestCase):
    def test_excluded_crate_readme_is_allowed(self) -> None:
        text = '#![doc = include_str!("../README.md")]\n'
        self.assertEqual(markdown_embed_problems("crates/x/src/lib.rs", text), (1, []))

    def test_docs_only_target_names_the_source_and_the_target(self) -> None:
        text = '//! x\n#![doc = include_str!("../README.md")]\n'
        self.assertEqual(
            markdown_embed_problems("tools/x/src/lib.rs", text),
            (
                1,
                [
                    "tools/x/src/lib.rs:2: embeds tools/x/README.md; add it to DOCS_ONLY_EXCLUDED in scripts/select_pr_ci_jobs.py"
                ],
            ),
        )

    def test_embedding_the_ledger_fails(self) -> None:
        text = 'const LEDGER: &str = include_str!("../../../ledger/nodes.yaml");\n'
        calls, problems = markdown_embed_problems("tools/x/src/m.rs", text)
        self.assertEqual((calls, len(problems)), (1, 1))
        self.assertIn("embeds ledger/nodes.yaml", problems[0])

    def test_adding_the_target_to_the_exclusion_allows_it(self) -> None:
        text = '#![doc = include_str!("../README.md")]\n'
        with mock.patch.object(mod, "DOCS_ONLY_EXCLUDED", (*mod.DOCS_ONLY_EXCLUDED, "tools/x/README.md")):
            self.assertEqual(markdown_embed_problems("tools/x/src/lib.rs", text), (1, []))

    def test_multi_line_and_bytes_calls_are_resolved(self) -> None:
        text = 'const A: &str = include_str!(\n    "../../../docs/a.md",\n);\nconst B: &[u8] = include_bytes!("../../../README.md");\n'
        _, problems = markdown_embed_problems("tools/x/src/m.rs", text)
        self.assertEqual(
            [problem.split(":")[:3] for problem in problems],
            [
                [
                    "tools/x/src/m.rs",
                    "1",
                    " embeds docs/a.md; add it to DOCS_ONLY_EXCLUDED in scripts/select_pr_ci_jobs.py",
                ],
                [
                    "tools/x/src/m.rs",
                    "4",
                    " embeds README.md; add it to DOCS_ONLY_EXCLUDED in scripts/select_pr_ci_jobs.py",
                ],
            ],
        )

    def test_an_embedded_png_fails_unless_it_is_excluded(self) -> None:
        text = 'const LOGO: &[u8] = include_bytes!("../../../docs/assets/logo.png");\n'
        self.assertEqual(
            markdown_embed_problems("tools/x/src/m.rs", text),
            (
                1,
                [
                    "tools/x/src/m.rs:1: embeds docs/assets/logo.png; add it to DOCS_ONLY_EXCLUDED in scripts/select_pr_ci_jobs.py"
                ],
            ),
        )
        with mock.patch.object(mod, "DOCS_ONLY_EXCLUDED", (*mod.DOCS_ONLY_EXCLUDED, "docs/assets/logo.png")):
            self.assertEqual(markdown_embed_problems("tools/x/src/m.rs", text), (1, []))
        in_crate = 'const LOGO: &[u8] = include_bytes!("logo.png");\n'
        self.assertEqual(markdown_embed_problems("crates/x/src/lib.rs", in_crate), (1, []))

    def test_unresolvable_arguments_fail(self) -> None:
        for argument in (
            'concat!(env!("CARGO_MANIFEST_DIR"), "/README.md")',
            'r"../README.md"',
            '"..\\README.md"',
            "$path",
        ):
            calls, problems = markdown_embed_problems("crates/x/src/lib.rs", f"include_str!({argument})\n")
            self.assertEqual(calls, 1, argument)
            self.assertEqual(len(problems), 1, argument)
            self.assertIn("cannot be resolved", problems[0], argument)

    def test_targets_outside_the_repository_fail(self) -> None:
        for argument in ('"../../../../README.md"', '"/etc/README.md"'):
            _, problems = markdown_embed_problems("crates/x/src/lib.rs", f"include_str!({argument})\n")
            self.assertEqual(len(problems), 1, argument)
            self.assertIn("outside the repository", problems[0], argument)

    def test_comments_and_literals_are_not_calls(self) -> None:
        text = (
            '// include_str!($path)\n/// include_str!("../README.md")\n/* include_bytes!(x) */\n'
            'pub const HELP: &str = "include_str!($path)";\n'
            'pub const RAW: &str = r#"include_str!("x")"#;\nfn f<\'a>(_: &\'a str) -> char { \'"\' }\n'
        )
        self.assertEqual(markdown_embed_problems("tools/x/src/lib.rs", text), (0, []))

    def test_a_call_after_a_literal_with_slashes_is_still_read(self) -> None:
        text = 'const URL: &str = "https://x"; const A: &str = include_str!("../README.md");\n'
        _, problems = markdown_embed_problems("tools/x/src/lib.rs", text)
        self.assertEqual(len(problems), 1)
        self.assertIn("embeds tools/x/README.md", problems[0])

    def test_non_markdown_target_is_allowed(self) -> None:
        self.assertEqual(markdown_embed_problems("tools/x/src/lib.rs", 'include_str!("../data.json")\n'), (1, []))


class SelectPrCiJobsCliTests(unittest.TestCase):
    def test_cli_outputs_json_and_github_output(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            output_file = Path(tmp) / "github_output.txt"
            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main(
                    [
                        "--event",
                        "pull_request",
                        "--base-ref",
                        "main",
                        "--files",
                        "docs/design/ci-pr-path-skip-design.md",
                        "--github-output",
                        str(output_file),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                json.loads(buf.getvalue()),
                {**ALL_FALSE, mod.DOCS_ONLY: True, mod.RUN_CHECK_TOOLS: False, mod.QUINT_PR_CHECKS: False},
            )
            lines = output_file.read_text(encoding="utf-8").splitlines()
            self.assertEqual(
                lines,
                [f"{job}=false" for job in mod.HEAVY_JOBS]
                + [f"{mod.DOCS_ONLY}=true", f"{mod.RUN_CHECK_TOOLS}=false", f"{mod.QUINT_PR_CHECKS}=false"],
            )

    def test_cli_git_diff_and_empty_or_invalid_base_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base_sha = _init_temp_repo(repo)
            (repo / "docs").mkdir()
            (repo / "docs" / "note.md").write_text("hello\n", encoding="utf-8")
            _run_git(repo, "add", "docs/note.md")
            _run_git(repo, "commit", "-q", "-m", "add doc")
            head_sha = _run_git(repo, "rev-parse", "HEAD")

            for event, base_ref in (
                ("pull_request", "main"),
                ("merge_group", "refs/heads/main"),
                ("push", "refs/heads/main"),
            ):
                with self.subTest(event=event, base_ref=base_ref):
                    buf = io.StringIO()
                    with redirect_stdout(buf):
                        rc = mod.main(
                            [
                                "--event",
                                event,
                                "--base-ref",
                                base_ref,
                                "--base",
                                base_sha,
                                "--head",
                                head_sha,
                                "--repo-root",
                                str(repo),
                            ]
                        )
                    self.assertEqual(rc, 0)
                    self.assertEqual(
                        json.loads(buf.getvalue()),
                        {**ALL_FALSE, mod.DOCS_ONLY: True, mod.RUN_CHECK_TOOLS: False, mod.QUINT_PR_CHECKS: False},
                    )

            for event, base_ref in (
                ("pull_request", "main"),
                ("merge_group", "refs/heads/main"),
                ("push", "refs/heads/main"),
            ):
                for bad_base in ("", mod.ZERO_SHA, "deadbeef" * 5):
                    with self.subTest(event=event, bad_base=bad_base):
                        buf = io.StringIO()
                        with redirect_stdout(buf):
                            rc = mod.main(
                                [
                                    "--event",
                                    event,
                                    "--base-ref",
                                    base_ref,
                                    "--base",
                                    bad_base,
                                    "--head",
                                    head_sha,
                                    "--repo-root",
                                    str(repo),
                                ]
                            )
                        self.assertEqual(rc, 0)
                        self.assertEqual(
                            json.loads(buf.getvalue()),
                            {
                                **ALL_TRUE,
                                mod.DOCS_ONLY: False,
                                mod.RUN_CHECK_TOOLS: True,
                                mod.QUINT_PR_CHECKS: event == "pull_request",
                            },
                        )

    def test_cli_reads_both_sides_of_a_renamed_or_deleted_png(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            _init_temp_repo(repo)
            (repo / "docs").mkdir()
            (repo / "docs" / "logo.png").write_bytes(b"\x89PNG\r\n\x1a\n" + bytes(range(256)))
            _run_git(repo, "add", "docs/logo.png")
            _run_git(repo, "commit", "-q", "-m", "add image")
            base_sha = _run_git(repo, "rev-parse", "HEAD")
            for change, expected in (
                (("rm", "-q", "docs/logo.png"), True),
                (("mv", "docs/logo.png", "docs/mark.png"), True),
                (("mv", "docs/logo.png", "docs/logo.rs"), False),
                (("mv", "docs/logo.png", "docs/logo.PNG.bin"), False),
            ):
                with self.subTest(change=change):
                    _run_git(repo, "checkout", "-q", "--detach", base_sha)
                    _run_git(repo, *change)
                    _run_git(repo, "commit", "-q", "-m", "change image")
                    buf = io.StringIO()
                    with redirect_stdout(buf):
                        args = ["--event", "pull_request", "--base-ref", "main", "--base", base_sha]
                        mod.main([*args, "--repo-root", str(repo), "--github-output", ""])
                    self.assertEqual(json.loads(buf.getvalue())[mod.DOCS_ONLY], expected)

    def test_cli_runs_everything_when_a_changed_path_is_no_regular_file(self) -> None:
        everything = {**ALL_TRUE, mod.DOCS_ONLY: False, mod.RUN_CHECK_TOOLS: True}
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            commit = _init_temp_repo(repo)
            blob = _run_git(repo, "rev-parse", "HEAD:README.md")
            target = _run_git(repo, "hash-object", "-w", "README.md")
            for index, path in enumerate(("ledger/nodes.yaml", "docs/foo.md")):
                # Each mode against an absent file and a regular one, so that both columns of the raw diff count.
                for before, after, light in (
                    (None, "100644", True),
                    ("100644", "100755", True),
                    ("100644", None, True),
                    (None, "120000", False),
                    ("100644", "120000", False),
                    ("120000", "100644", False),
                    ("120000", None, False),
                    ("100644", "160000", False),
                    ("160000", None, False),
                ):
                    revisions = []
                    for mode in (before, after):
                        _run_git(repo, "read-tree", commit)
                        if mode is not None:
                            entry = commit if mode == "160000" else target if mode == "120000" else blob
                            _run_git(repo, "update-index", "--add", "--cacheinfo", f"{mode},{entry},{path}")
                        # A regular documentation file changes as well: one such path must not hide the other.
                        if mode == after:
                            _run_git(repo, "update-index", "--add", "--cacheinfo", f"100644,{blob},docs/z.md")
                        tree = _run_git(repo, "write-tree")
                        revisions.append(_run_git(repo, "commit-tree", tree, "-p", commit, "-m", f"change {index}"))
                    for event, base_ref in (("pull_request", "main"), ("merge_group", "refs/heads/main")):
                        with self.subTest(path=path, before=before, after=after, event=event):
                            buf, err = io.StringIO(), io.StringIO()
                            with redirect_stdout(buf), mock.patch.object(sys, "stderr", err):
                                args = ["--event", event, "--base-ref", base_ref, "--base", revisions[0]]
                                args += ["--head", revisions[1], "--repo-root", str(repo), "--github-output", ""]
                                self.assertEqual(mod.main(args), 0)
                            selection = json.loads(buf.getvalue())
                            if light:
                                self.assertTrue(selection[mod.DOCS_ONLY], selection)
                            else:
                                quint = {mod.QUINT_PR_CHECKS: event == "pull_request"}
                                self.assertEqual(selection, {**everything, **quint})
                                self.assertIn("no regular file", err.getvalue())

    def test_cli_git_diff_reads_mbt_replay_from_head_not_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            base_sha = _init_temp_repo(repo)
            replays_dir = repo / "mbt-replays"
            replays_dir.mkdir()
            replay_file = replays_dir / "sample.json"
            replay_file.write_text(json.dumps({"job": "kernel-no-std"}) + "\n", encoding="utf-8")
            _run_git(repo, "add", "mbt-replays/sample.json")
            _run_git(repo, "commit", "-q", "-m", "add kernel-no-std replay")
            target_head = _run_git(repo, "rev-parse", "HEAD")

            # Mutate working tree after target_head so a worktree read would misclassify.
            replay_file.write_text(json.dumps({"job": "quint"}) + "\n", encoding="utf-8")
            _run_git(repo, "add", "mbt-replays/sample.json")
            _run_git(repo, "commit", "-q", "-m", "switch replay to quint")

            buf = io.StringIO()
            with redirect_stdout(buf):
                rc = mod.main(
                    [
                        "--event",
                        "pull_request",
                        "--base-ref",
                        "main",
                        "--base",
                        base_sha,
                        "--head",
                        target_head,
                        "--repo-root",
                        str(repo),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                json.loads(buf.getvalue()),
                {**_only("kernel-no-std"), mod.DOCS_ONLY: False, mod.RUN_CHECK_TOOLS: True, mod.QUINT_PR_CHECKS: True},
            )


STATUS_FUNCTIONS = ("success()", "failure()", "always()", "cancelled()")


def evaluate_if(expr: str, context: dict[str, str | None]) -> bool:
    """Evaluate a job condition as GitHub does, status functions included.

    A missing output is null, which differs from every string. Without a
    status function GitHub adds success(), which is false when a needed job
    was skipped or failed.
    """
    text = expr
    for call in STATUS_FUNCTIONS:
        text = text.replace(call, "true" if context.get(call) == "true" else "false")
    result = bool(gha_expr.evaluate(text, _nested(context)))
    if any(call in expr for call in STATUS_FUNCTIONS):
        return result
    return result and context.get("success()") == "true"


def _nested(context: dict[str, str | None]) -> dict:
    tree: dict = {}
    for path, value in context.items():
        if path.endswith("()"):
            continue
        *parents, leaf = path.split(".")
        node = tree
        for key in parents:
            node = node.setdefault(key, {})
        node[leaf] = value
    return tree


def _load(name: str) -> dict:
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding="utf-8"))


DOCS_SKIPPED_JOBS = (
    "check",
    "check-tests",
    "check-tests-workspace",
    "check-loom",
    "check-lints",
    "check-lints-build",
    "check-tools",
    "fast-gates",
    "fast-gates-aislop",
    "merge-group-preflight",
    "merge-group-tests",
    "merge-group-tests-gate",
    "itf-cache-verify",
    "itf-mbt",
    "quint-pr-checks",
    "quint-parts",
    "windows",
    "id-allocator",
)
NEEDS_SELECTOR = mod.ALL_JOBS | {*DOCS_SKIPPED_JOBS, "docs-check"}


def _context(
    event: str,
    outputs: dict[str, str] | None,
    jobs: str | None = None,
    docs_only: str | None = None,
    ref: str = "refs/heads/main",
) -> dict[str, str | None]:
    selector_events = event in ("pull_request", "merge_group")
    selector_succeeded = selector_events and outputs is not None
    context: dict[str, str | None] = {
        "github.event_name": event,
        "github.ref": ref,
        "inputs.jobs": jobs,
        "success()": "true" if selector_succeeded else "false",
        "always()": "true",
        "needs.matrix-plan.result": "success",
    }
    for job in mod.HEAVY_JOBS:
        context[f"needs.{SELECTOR}.outputs.{job}"] = None if outputs is None else outputs[job]
    context[f"needs.{SELECTOR}.outputs.{mod.DOCS_ONLY}"] = docs_only
    return context


class CiWorkflowWiringTests(unittest.TestCase):
    """ci.yml runs a heavy job unless the selector said false (#2281, #249)."""

    def setUp(self) -> None:
        self.workflow = _load("ci.yml")
        self.jobs = self.workflow["jobs"]

    def _runs(self, job: str, context: dict[str, str | None]) -> bool:
        return evaluate_if(self.jobs[job]["if"], context)

    def test_selector_runs_for_pr_and_merge_group_and_main_runs_hourly(self) -> None:
        selector = self.jobs[SELECTOR]
        for event, ref, expected in (
            ("pull_request", "refs/pull/1/merge", True),
            ("merge_group", "refs/heads/gh-readonly-queue/main/pr-1", True),
            ("schedule", "refs/heads/main", False),
            ("workflow_dispatch", "refs/heads/main", False),
        ):
            context = {**_context(event, None, "all", ref=ref), "success()": "true"}
            self.assertEqual(evaluate_if(selector["if"], context), expected, (event, ref))
        on = self.workflow[True]
        self.assertNotIn("paths", on["pull_request"] or {})
        self.assertNotIn("paths-ignore", on["pull_request"] or {})
        self.assertNotIn("push", on)
        self.assertEqual(on["schedule"], [{"cron": "17 0,6,9,12,15,18,21 * * *"}, {"cron": "17 3 * * *"}])
        self.assertEqual(
            selector["outputs"],
            {
                job: f"${{{{ steps.select.outputs.{job} }}}}"
                for job in (*mod.HEAVY_JOBS, mod.DOCS_ONLY, mod.RUN_CHECK_TOOLS, mod.QUINT_PR_CHECKS)
            }
            | {
                name: f"${{{{ steps.shards.outputs.{name} }}}}"
                for name in ("merge-group-shard-count", "merge-group-shards-json")
            },
        )
        step = next(step for step in selector["steps"] if step.get("id") == "select")
        self.assertIs(step["continue-on-error"], True)
        self.assertIn("scripts/select_pr_ci_jobs.py", step["run"])
        self.assertIn('base="HEAD^1"', step["run"])
        self.assertIn("MERGE_GROUP_BASE_SHA", step["env"])
        checkout = selector["steps"][0]
        self.assertEqual(checkout["with"]["fetch-depth"], 2)

    def test_heavy_jobs_need_the_selector_and_other_jobs_do_not(self) -> None:
        for name, job in self.jobs.items():
            needs = job.get("needs", [])
            needs = [needs] if isinstance(needs, str) else needs
            self.assertEqual(SELECTOR in needs, name in NEEDS_SELECTOR, name)
            self.assertNotIn("name", job if name in mod.ALL_JOBS else {}, name)

    def test_pull_request_skips_exactly_the_jobs_the_selector_says_false(self) -> None:
        short_steps = {
            "kernel-no-std": "kernel_no_std_tests",
            "execution-host-link-check": "execution_host_link",
            "embedded-link-check": "embedded_link",
            "condition-one-coverage": "condition_one",
        }
        steps = {step.get("id"): step for step in self.jobs["kernel-no-std"]["steps"]}
        for selected in mod.HEAVY_JOBS:
            only = {other: "true" if other == selected else "false" for other in mod.HEAVY_JOBS}
            ctx = _context("pull_request", only)
            self.assertEqual(self._runs("no-std-reentry", ctx), selected == "no-std-reentry", selected)
            self.assertEqual(self._runs("kernel-no-std", ctx), selected in short_steps, selected)
            self.assertEqual(
                self._runs("execution-host-link-check", ctx), selected == "execution-host-link-check", selected
            )
            step_ctx = {**ctx, "steps.coverage_build.outcome": "success"}
            for check_name, step_id in short_steps.items():
                self.assertEqual(
                    evaluate_if(steps[step_id]["if"], step_ctx), check_name == selected, (selected, check_name)
                )

    def test_missing_selector_output_runs_every_heavy_job(self) -> None:
        ci_heavy_jobs = ("no-std-reentry", "kernel-no-std", "execution-host-link-check")
        for event in ("pull_request", "push"):
            for job in ci_heavy_jobs:
                self.assertTrue(self._runs(job, _context(event, None)), (event, job))

    def test_merge_group_and_dispatch_keep_their_conditions(self) -> None:
        ci_heavy_jobs = ("no-std-reentry", "kernel-no-std", "execution-host-link-check")
        all_false = {job: "false" for job in mod.HEAVY_JOBS}
        all_true = {job: "true" for job in mod.HEAVY_JOBS}
        for job in ci_heavy_jobs:
            # Redundant heavy jobs are skipped on merge_group in favor of the two-stage pipeline (#2070).
            self.assertFalse(self._runs(job, _context("merge_group", all_true)), job)
            self.assertFalse(self._runs(job, _context("merge_group", all_false)), job)
            self.assertTrue(self._runs(job, _context("workflow_dispatch", None, "all")), job)
            self.assertTrue(self._runs(job, _context("workflow_dispatch", None, job)), job)
            self.assertFalse(self._runs(job, _context("workflow_dispatch", None, "check")), job)
            self.assertFalse(self._runs(job, {**_context("push", None), "cancelled()": "true"}), job)
            self.assertFalse(self._runs(job, _context("pull_request", all_false)), job)

    def test_docs_only_runs_docs_check_and_skips_all_rust_and_quint_jobs_across_pr_and_merge_group(self) -> None:
        ci_heavy_jobs = ("no-std-reentry", "kernel-no-std", "execution-host-link-check")
        all_false = {job: "false" for job in mod.HEAVY_JOBS}
        for event in ("pull_request", "merge_group"):
            context = _context(event, all_false, docs_only="true")
            self.assertTrue(self._runs("docs-check", context), event)
            for job in (*DOCS_SKIPPED_JOBS, *ci_heavy_jobs):
                self.assertFalse(self._runs(job, context), (event, job))
            self.assertFalse(self._runs("quint", {**context, "needs.quint-parts.result": "skipped"}), event)

    def test_check_tests_runs_beside_the_test_jobs_and_check_waits_for_all_of_them(self) -> None:
        # GitHub skips a required job whose need ended badly, and a skipped required check counts as good.
        tests, loom = self.jobs["check-tests"], self.jobs["check-loom"]
        self.assertEqual((tests["needs"], tests["if"]), (loom["needs"], loom["if"]))
        needed = ("check-tests-workspace", "check-loom", "check-tests", "check-lints", "check-lints-build")
        self.assertEqual(set(needed) - set(self.jobs["check"]["needs"]), set())
        all_true = {job: "true" for job in mod.HEAVY_JOBS}
        for event, outputs, jobs_in in (("pull_request", all_true, None), ("workflow_dispatch", None, "check")):
            for result in ("success", "failure", "cancelled", "skipped"):
                results = {f"needs.{job}.result": result for job in needed}
                context = {**_context(event, outputs, jobs_in, "false" if outputs else None), **results}
                self.assertTrue(self._runs("check-tests", context), (event, result))
                self.assertTrue(self._runs("check", context), (event, result))

    def test_loom_and_the_workspace_shards_have_one_condition(self) -> None:
        loom, shards = (self.jobs[job] for job in ("check-loom", "check-tests-workspace"))
        planned = " && needs.matrix-plan.result == 'success' }}"
        self.assertEqual(loom["if"].replace(" }}", planned), shards["if"])
        self.assertEqual([*loom["needs"], "matrix-plan"], shards["needs"])

    def test_matrix_plan_runs_beside_the_selector_under_the_other_conditions_of_the_shards(self) -> None:
        loom, plan = (self.jobs[job] for job in ("check-loom", "matrix-plan"))
        not_docs_only = f" && needs.{SELECTOR}.outputs.{mod.DOCS_ONLY} != 'true'"
        self.assertEqual(loom["if"].count(not_docs_only), 1)
        self.assertEqual(loom["if"].replace(not_docs_only, ""), plan["if"])
        self.assertEqual([need for need in loom["needs"] if need != SELECTOR], plan["needs"])
        # Every job that reads the plan still waits for the selector, which may skip it.
        for name, job in self.jobs.items():
            if "needs.matrix-plan.result" in str(job.get("if")):
                self.assertIn(SELECTOR, job["needs"], name)

    def test_quint_runs_when_quint_parts_succeeded_even_after_a_skipped_selector(self) -> None:
        # #2477: pr-ci-jobs is skipped on push and workflow_dispatch, so success() is false there.
        all_false = {job: "false" for job in mod.HEAVY_JOBS}
        for event, outputs, docs_only in (("push", None, None), ("workflow_dispatch", None, None)):
            context = _context(event, outputs, "all", docs_only)
            self.assertTrue(self._runs("quint-parts", context), event)
            self.assertTrue(self._runs("quint", {**context, "needs.quint-parts.result": "success"}), event)
        pr_ctx = _context("pull_request", all_false, "all", "false")
        self.assertTrue(self._runs("itf-mbt", pr_ctx))
        self.assertFalse(self._runs("quint-parts", pr_ctx))
        for event in ("pull_request", "merge_group"):
            docs_only_ctx = _context(event, all_false, docs_only="true")
            self.assertFalse(self._runs("quint-parts", docs_only_ctx), event)
            self.assertFalse(self._runs("quint", {**docs_only_ctx, "needs.quint-parts.result": "skipped"}), event)
        self.assertFalse(
            self._runs(
                "quint", {**_context("workflow_dispatch", None, "docs-check"), "needs.quint-parts.result": "skipped"}
            )
        )

    def test_pr_itf_mbt_replaces_legacy_quint_on_pull_request(self) -> None:
        all_false = {job: "false" for job in mod.HEAVY_JOBS}
        pr_ctx = _context("pull_request", all_false, "all", "false")
        pr_draft_ctx = {**pr_ctx, "github.event.pull_request.draft": "true"}
        pr_docs_ctx = _context("pull_request", all_false, "all", "true")

        # itf-cache-verify checks the cache that itf-mbt replays, so both have one condition. itf-mbt
        # also needs a plan.
        planned = " && needs.matrix-plan.result == 'success' }}"
        self.assertEqual(self.jobs["itf-cache-verify"]["if"].replace(" }}", planned), self.jobs["itf-mbt"]["if"])
        self.assertFalse(self._runs("itf-mbt", {**pr_ctx, "needs.matrix-plan.result": "failure"}))
        for result in ("success", "failure", "cancelled", "skipped"):
            gate_ctx = {**pr_ctx, "needs.itf-mbt.result": result}
            self.assertEqual(self._runs("itf-mbt-gate", gate_ctx), result == "success", result)

        # Ready non-docs pull_request runs itf-mbt and skips legacy quint-parts / quint.
        self.assertTrue(self._runs("itf-mbt", pr_ctx))
        self.assertFalse(self._runs("quint-parts", pr_ctx))
        self.assertFalse(self._runs("quint", {**pr_ctx, "needs.quint-parts.result": "skipped"}))

        # Draft or docs-only pull_request skips itf-mbt.
        self.assertFalse(self._runs("itf-mbt", pr_draft_ctx))
        self.assertFalse(self._runs("itf-mbt", pr_docs_ctx))

        # schedule and workflow_dispatch run legacy live quint and skip itf-mbt.
        for event, jobs_in in (("schedule", None), ("workflow_dispatch", "all"), ("workflow_dispatch", "quint")):
            with self.subTest(event=event, jobs_in=jobs_in):
                ctx = {
                    **_context(event, None, jobs_in, None),
                    "needs.schedule-gate.result": "success",
                    "needs.schedule-gate.outputs.defer": "false",
                    "needs.quint-parts.result": "success",
                }
                self.assertFalse(self._runs("itf-mbt", ctx))
                self.assertTrue(self._runs("quint-parts", ctx))
                self.assertTrue(self._runs("quint", ctx))

        # merge_group skips both itf-mbt and quint.
        mg_ctx = {**_context("merge_group", all_false, "all", "false"), "needs.quint-parts.result": "skipped"}
        self.assertFalse(self._runs("itf-mbt", mg_ctx))
        self.assertFalse(self._runs("quint-parts", mg_ctx))
        self.assertFalse(self._runs("quint", mg_ctx))

    def test_itf_cache_paths_are_not_docs_only_and_trigger_check_tools(self) -> None:
        manifest, trace = "itf-cache/manifests/demo.json", "itf-cache/traces/demo/init.itf.json"
        for paths in ([manifest], [trace], [manifest, trace]):
            with self.subTest(paths=paths):
                self.assertFalse(mod.docs_only("pull_request", paths, base_ref="main"))
                self.assertTrue(mod.run_check_tools("pull_request", paths, base_ref="main"))
                self.assertFalse(mod.needs_quint_pr_checks("pull_request", paths, base_ref="main"))
                selection = mod.select_pr_ci_jobs("pull_request", paths, base_ref="main")
                self.assertEqual(selection, {job: False for job in mod.HEAVY_JOBS})

    def test_quint_pr_checks_runs_only_when_spec_or_fixture_inputs_change(self) -> None:
        self.assertFalse(mod.needs_quint_pr_checks("pull_request", ["crates/actor/kernel/src/lib.rs"], base_ref="main"))
        self.assertTrue(
            mod.needs_quint_pr_checks(
                "pull_request", ["crates/actor/kernel/specs/interface/foo_contract.qnt"], base_ref="main"
            )
        )
        self.assertTrue(
            mod.needs_quint_pr_checks("pull_request", ["quint-fixtures/stream_byte_reader_le.json"], base_ref="main")
        )
        for tooling_path in ("tools/xtask/Cargo.lock", "tools/xtask/xtask/src/main.rs", "scripts/select_pr_ci_jobs.py"):
            self.assertTrue(mod.needs_quint_pr_checks("pull_request", [tooling_path], base_ref="main"), tooling_path)
        self.assertFalse(
            mod.needs_quint_pr_checks("merge_group", ["quint-fixtures/stream_byte_reader_le.json"], base_ref="main")
        )
        all_false = {job: "false" for job in mod.HEAVY_JOBS}
        pr_ctx = _context("pull_request", all_false, "all", "false")
        self.assertTrue(self._runs("quint-pr-checks", {**pr_ctx, "needs.pr-ci-jobs.outputs.quint-pr-checks": "true"}))
        self.assertFalse(self._runs("quint-pr-checks", {**pr_ctx, "needs.pr-ci-jobs.outputs.quint-pr-checks": "false"}))

    def test_quint_pr_checks_covers_every_declared_quint_fixture_output_and_mutants(self) -> None:
        fixture_files = sorted((mod.ROOT / "quint-fixtures").glob("*.json"))
        # mbt-replays/frozen-fixtures.lock only shrinks, so a fixed number would stop every migration.
        self.assertTrue(fixture_files)
        checked = 0
        for fixture_file in fixture_files:
            data = json.loads(fixture_file.read_text(encoding="utf-8"))
            out = data.get("out")
            if not out:
                continue
            checked += 1
            self.assertTrue(
                mod.needs_quint_pr_checks("pull_request", [out], base_ref="main"),
                f"{fixture_file.name}: declared out {out!r} must trigger quint-pr-checks",
            )
            if out.endswith("_traces.json"):
                mutant_out = out.removesuffix("_traces.json") + "_sample_mutant_traces.json"
                self.assertTrue(
                    mod.needs_quint_pr_checks("pull_request", [mutant_out], base_ref="main"),
                    f"{fixture_file.name}: derived mutant {mutant_out!r} must trigger quint-pr-checks",
                )
        self.assertGreater(checked, 0)

    def test_docs_check_runs_only_for_docs_only_pr_or_merge_group_or_its_dispatch(self) -> None:
        for event in ("pull_request", "merge_group"):
            for docs_only in ("false", "", None):
                context = _context(event, ALL_TRUE_OUTPUTS, docs_only=docs_only)
                self.assertFalse(self._runs("docs-check", context), (event, docs_only))
                if event != "merge_group":
                    for job in ("windows", "id-allocator"):
                        self.assertTrue(self._runs(job, context), (event, job, docs_only))
        self.assertFalse(self._runs("docs-check", _context("push", None, docs_only="true", ref="refs/heads/main")))
        self.assertTrue(self._runs("check", _context("push", None)))
        self.assertTrue(self._runs("fast-gates", _context("push", None)))
        self.assertTrue(self._runs("fast-gates-aislop", _context("push", None)))
        self.assertTrue(self._runs("quint-parts", _context("push", None)))
        self.assertTrue(self._runs("docs-check", _context("workflow_dispatch", None, "docs-check")))
        self.assertFalse(self._runs("docs-check", _context("workflow_dispatch", None, "all")))
        self.assertFalse(self._runs("check", _context("workflow_dispatch", None, "docs-check")))
        self.assertFalse(self._runs("fast-gates", _context("workflow_dispatch", None, "docs-check")))
        self.assertFalse(self._runs("fast-gates-aislop", _context("workflow_dispatch", None, "docs-check")))

    def test_no_selection_starts_the_std_io_tests_on_windows(self) -> None:
        (step,) = [step for step in self.jobs["windows"]["steps"] if "std_io" in str(step)]
        for event in ("pull_request", "merge_group"):
            for outputs in (ALL_TRUE_OUTPUTS, {job: "false" for job in mod.HEAVY_JOBS}, None):
                for docs_only in ("true", "false", "", None):
                    context = _context(event, outputs, docs_only=docs_only)
                    # A step without a status function runs only after success().
                    context["success()"] = "true"
                    self.assertFalse(evaluate_if(step.get("if", "true"), context), (event, outputs, docs_only))

    def test_workflow_call_exports_docs_only_and_the_docs_check_result(self) -> None:
        outputs = _load("ci.yml")[True]["workflow_call"]["outputs"]
        self.assertEqual(outputs["docs-only"]["value"], f"${{{{ jobs.{SELECTOR}.outputs.{mod.DOCS_ONLY} }}}}")
        self.assertEqual(outputs["docs-check-result"]["value"], "${{ jobs.docs-check.outputs.last-step-result }}")
        docs_check = self.jobs["docs-check"]
        self.assertEqual(docs_check["runs-on"], "ubuntu-latest")
        self.assertEqual(docs_check["outputs"]["last-step-result"], "${{ steps.fast_gates.outcome }}")
        last = docs_check["steps"][-1]
        self.assertEqual(last.get("id"), "fast_gates")
        self.assertIn("scripts/check_fast_gates.sh --docs-only", last["run"])
        step_runs = [str(step.get("run", "")) for step in docs_check["steps"]]
        self.assertFalse(any("npm ci" in run for run in step_runs), step_runs)
        self.assertFalse(any("prepare_pekko_source.sh" in run for run in step_runs), step_runs)
        # The job has no pinned Node, and its last step reaches prepare_pekko_source.sh through the
        # fast gates. So every call there must decide about npm, and a docs-only run must have no gate
        # that installs it. tools/xtask/tests/fast_gates/selection.rs runs the script and records the value.
        script = (mod.ROOT / "scripts" / "check_fast_gates.sh").read_text(encoding="utf-8")
        commands = [line.strip() for line in script.splitlines() if not re.match(r"\s*(#|echo )", line)]
        self.assertEqual([line for line in commands if re.search(r"\bnpm (ci|install)\b", line)], [])
        self.assertEqual(
            [line for line in commands if "prepare_pekko_source.sh" in line],
            ['PEKKO_SOURCE_SKIP_NPM="$skip_npm" bash tools/pekko-source/prepare_pekko_source.sh'],
        )
        self.assertIn("  skip_npm=1\n  if selected aislop; then\n    skip_npm=0\n  fi\n", script)
        self.assertNotIn("aislop", select_fast_gates.select_gates(False, docs_only=True))
        steps = [*self.jobs["check-tests"]["steps"], *self.jobs["check-lints"]["steps"]]
        for step_name in ("Verify merge group parents", "Ignored tests name no issue this PR closes (#1557)"):
            check_step = next(step for step in steps if step.get("name") == step_name)
            docs_step = next(step for step in docs_check["steps"] if step.get("name") == step_name)
            self.assertEqual(docs_step, check_step, step_name)


ALL_TRUE_OUTPUTS = {job: "true" for job in mod.HEAVY_JOBS}


class FraktorCiGateTests(unittest.TestCase):
    """Fraktor CI Gate reads only the reusable workflow's result and the check job's outputs."""

    def setUp(self) -> None:
        gate = _load("main-pr-ci.yml")["jobs"]["gate"]
        self.gate = gate
        self.script = next(step["run"] for step in gate["steps"] if step.get("name") == "Require CI success")

    def _exit_code(self, ci_result: str, event: str = "pull_request", quint_specs: str = "false", **extra: str) -> int:
        env = {
            **os.environ,
            "CI_RESULT": ci_result,
            "CHECK_RESULT": "success",
            "FAST_GATES_RESULT": "success",
            "MERGE_GROUP_PREFLIGHT_RESULT": "success",
            "MERGE_GROUP_TESTS_RESULT": "success",
            "EVENT": event,
            "FULL_CHECK": "true",
            "GITHUB_STEP_SUMMARY": "",
            "DOCS_ONLY": "",
            "DOCS_CHECK_RESULT": "",
            "ITF_MBT_RAN": "true",
            "QUINT_PR_CHECKS_NEEDED": "false",
            "QUINT_PR_CHECKS_RAN": "",
            **extra,
        }
        return subprocess.run(["bash", "-e", "-c", self.script], env=env, capture_output=True).returncode

    def test_gate_does_not_read_the_heavy_jobs(self) -> None:
        self.assertEqual(self.gate["needs"], "ci")
        for value in self.gate["steps"][0]["env"].values():
            self.assertNotRegex(value, "|".join(re.escape(job) for job in mod.HEAVY_JOBS))

    def test_gate_passes_success_and_fails_failure_or_cancelled(self) -> None:
        for event, specs in (("pull_request", "false"), ("merge_group", "true"), ("merge_group", "unchanged")):
            self.assertEqual(self._exit_code("success", event, specs), 0, (event, specs))
            for result in ("failure", "cancelled", "skipped", ""):
                self.assertEqual(self._exit_code(result, event, specs), 1, (event, specs, result))

    def test_a_run_whose_itf_mbt_job_did_not_finish_fails(self) -> None:
        # #2477, #2879: a skipped itf-mbt or required quint-pr-checks job must fail Fraktor CI Gate on pull_request.
        for ran in ("", "false"):
            self.assertEqual(self._exit_code("success", "pull_request", "false", ITF_MBT_RAN=ran), 1, ran)
            self.assertEqual(
                self._exit_code(
                    "success", "pull_request", "false", QUINT_PR_CHECKS_NEEDED="true", QUINT_PR_CHECKS_RAN=ran
                ),
                1,
                ran,
            )
            self.assertEqual(
                self._exit_code("success", "pull_request", "false", QUINT_PR_CHECKS_NEEDED="", QUINT_PR_CHECKS_RAN=ran),
                1,
                ran,
            )
        self.assertEqual(
            self._exit_code(
                "success", "pull_request", "false", QUINT_PR_CHECKS_NEEDED="true", QUINT_PR_CHECKS_RAN="true"
            ),
            0,
        )

    def test_docs_only_pull_request_and_merge_group_pass_on_the_docs_check_alone(self) -> None:
        skipped_check = {
            "CHECK_RESULT": "",
            "FAST_GATES_RESULT": "",
            "FULL_CHECK": "",
            "ITF_MBT_RAN": "",
            "QUINT_PR_CHECKS_NEEDED": "",
            "QUINT_PR_CHECKS_RAN": "",
            "DOCS_ONLY": "true",
        }
        for event in ("pull_request", "merge_group"):
            self.assertEqual(self._exit_code("success", event, **skipped_check, DOCS_CHECK_RESULT="success"), 0, event)
            for result in ("failure", "cancelled", "skipped", ""):
                self.assertEqual(
                    self._exit_code("success", event, **skipped_check, DOCS_CHECK_RESULT=result), 1, result
                )
            self.assertEqual(self._exit_code("failure", event, **skipped_check, DOCS_CHECK_RESULT="success"), 1, event)

    def _gate_of_change(self, event: str, paths: list[str], results: dict[str, str]) -> int:
        """The gate's answer for a change, from the selector's own classification and the results of the jobs."""
        base_ref = "refs/heads/main" if event == "merge_group" else "main"
        light = mod.docs_only(event, paths, base_ref=base_ref)
        return self._exit_code("success", event, DOCS_ONLY="true" if light else "false", **results)

    def test_a_ledger_only_change_needs_docs_check_and_any_other_ledger_change_needs_the_full_jobs(self) -> None:
        light_run = {
            "CHECK_RESULT": "",
            "FAST_GATES_RESULT": "",
            "MERGE_GROUP_PREFLIGHT_RESULT": "",
            "MERGE_GROUP_TESTS_RESULT": "",
            "FULL_CHECK": "",
            "ITF_MBT_RAN": "",
            "QUINT_PR_CHECKS_NEEDED": "false",
            "QUINT_PR_CHECKS_RAN": "",
            "DOCS_CHECK_RESULT": "success",
        }
        full_run = {"DOCS_CHECK_RESULT": ""}
        light = (["ledger/nodes.yaml"], ["ledger/nodes.yaml", "docs/foo.md"])
        full = (
            ["ledger/nodes.yaml", "ledger/tools/pekko_baseline.py"],
            ["ledger/nodes.yaml", "crates/actor/kernel/src/lib.rs"],
            ["ledger/other.yaml"],
        )
        for event in ("pull_request", "merge_group"):
            for paths in light:
                with self.subTest(event=event, paths=paths):
                    self.assertEqual(self._gate_of_change(event, paths, light_run), 0)
                    # The ledger checks run inside docs-check, so a run without its result has not checked the ledger.
                    for result in ("failure", "cancelled", "skipped", ""):
                        results = {**light_run, "DOCS_CHECK_RESULT": result}
                        self.assertEqual(self._gate_of_change(event, paths, results), 1, result)
            for paths in full:
                with self.subTest(event=event, paths=paths):
                    self.assertEqual(self._gate_of_change(event, paths, full_run), 0)
                    self.assertEqual(self._gate_of_change(event, paths, light_run), 1)
                    for result in ("failure", "cancelled", "skipped", ""):
                        results = {**full_run, "FAST_GATES_RESULT": result}
                        self.assertEqual(self._gate_of_change(event, paths, results), 1, result)

    def test_docs_only_is_ignored_for_other_events_and_when_not_true(self) -> None:
        skipped_check = {
            "CHECK_RESULT": "",
            "FAST_GATES_RESULT": "",
            "FULL_CHECK": "",
            "ITF_MBT_RAN": "",
            "QUINT_PR_CHECKS_NEEDED": "",
            "QUINT_PR_CHECKS_RAN": "",
            "DOCS_CHECK_RESULT": "success",
        }
        self.assertEqual(self._exit_code("success", "push", **skipped_check, DOCS_ONLY="true"), 1)
        for docs_only in ("", "false", "TRUE"):
            self.assertEqual(self._exit_code("success", **skipped_check, DOCS_ONLY=docs_only), 1, docs_only)


class RunCheckToolsSelectionTests(unittest.TestCase):
    def test_product_only_pr_and_merge_group_skip_check_tools(self) -> None:
        product_paths = [
            "crates/actor/bundle/src/lib.rs",
            "crates/actor/bundle/tests/actor_spec.rs",
            "crates/actor/bundle/specs/actor_lifecycle.qnt",
            "crates/actor/bundle/benches/mailbox.rs",
            "crates/actor/bundle/examples/hello.rs",
        ]
        for event in ("pull_request", "merge_group"):
            with self.subTest(event=event):
                self.assertFalse(mod.run_check_tools(event, product_paths))
        self.assertFalse(mod.run_check_tools("merge_group", product_paths, base_ref="refs/heads/main"))

    def test_product_records_skip_check_tools_and_never_clear_a_requirement(self) -> None:
        records = ["docs/verification/public-api-coverage.tsv", "docs/verification/public-api-evidence.json"]
        product = "crates/actor/bundle/src/lib.rs"
        for event in ("pull_request", "merge_group"):
            self.assertFalse(mod.run_check_tools(event, [product, *records]))
        for record in records:
            for order in ([record, "tools/xtask/src/lib.rs"], ["tools/xtask/src/lib.rs", record]):
                self.assertTrue(mod.run_check_tools("pull_request", order), order)
            for event in ("schedule", "workflow_dispatch"):
                self.assertTrue(mod.run_check_tools(event, [record]), (event, record))

    def test_non_product_paths_force_check_tools(self) -> None:
        forcing_paths = [
            "crates/actor/bundle/Cargo.toml",
            "crates/actor/bundle/build.rs",
            "crates/actor/bundle/README.md",
            "Cargo.toml",
            "Cargo.lock",
            "Makefile.toml",
            "tools/xtask/xtask/src/main.rs",
            ".github/workflows/ci.yml",
            "scripts/select_pr_ci_jobs.py",
            "mbt-replays/tools-check.json",
            "quint-verify/tools_check.json",
            "quint-fixtures/tools_check.json",
            "docs/guides/testing-and-verification.md",
            "docs/design/spec-kind.md",
            "docs/verification/spec-separation.lock",
            "docs/verification/public-api-baseline.sha256",
            "docs/verification/x/public-api-coverage.tsv",
            "docs/verification/../verification/public-api-coverage.tsv",
            "docs/pekko-differences/2530.yaml",
            "ledger/nodes.yaml",
            "ledger/tools/ledger_scala_cases.py",
            "ledger/mbt-targets/actor.json",
            "itf-cache/manifests/demo.json",
            " docs/verification/public-api-coverage.tsv",
            "crates//src/file.rs",
            "crates/./src/file.rs",
            "crates/../src/file.rs",
            "crates/bad name/src/file.rs",
            " crates/actor/bundle/src/outside.rs",
            "crates/actor/bundle/src/outside.rs ",
            "crates/unregistered-crate/src/lib.rs",
            "../escape.rs",
            "/abs/crates/actor/bundle/src/lib.rs",
            "",
        ]
        for path in forcing_paths:
            with self.subTest(path=path):
                self.assertTrue(
                    mod.run_check_tools("pull_request", ["crates/actor/bundle/src/lib.rs", path]),
                    f"{path} must force run-check-tools",
                )

    def test_docs_only_skips_check_tools(self) -> None:
        self.assertFalse(mod.run_check_tools("pull_request", ["docs/guides/testing-and-verification.md"]))
        self.assertFalse(mod.run_check_tools("merge_group", ["README.md"], base_ref="refs/heads/main"))
        self.assertFalse(mod.run_check_tools("pull_request", ["ledger/nodes.yaml"]))
        self.assertFalse(mod.run_check_tools("merge_group", ["ledger/nodes.yaml"], base_ref="refs/heads/main"))

    def test_fail_closed_on_empty_none_other_events_and_non_main(self) -> None:
        self.assertTrue(mod.run_check_tools("pull_request", None))
        self.assertTrue(mod.run_check_tools("pull_request", []))
        self.assertTrue(mod.run_check_tools("merge_group", None))
        self.assertTrue(mod.run_check_tools("merge_group", []))
        self.assertTrue(mod.run_check_tools("schedule", ["crates/actor/bundle/src/lib.rs"]))
        self.assertTrue(mod.run_check_tools("workflow_dispatch", ["crates/actor/bundle/src/lib.rs"]))
        self.assertTrue(mod.run_check_tools("pull_request", ["crates/actor/bundle/src/lib.rs"], base_ref="release"))


class SelectPrCiJobsCrateLayoutTests(unittest.TestCase):
    @staticmethod
    def _write_workspace(root: Path, crates: list[tuple[str, str]]) -> None:
        members = []
        for rel_dir, pkg_name in crates:
            manifest = root / rel_dir / "Cargo.toml"
            manifest.parent.mkdir(parents=True, exist_ok=True)
            manifest.write_text(f'[package]\nname = "{pkg_name}"\nversion = "0.1.0"\n', encoding="utf-8")
            members.append(f'"{rel_dir}"')
        (root / "Cargo.toml").write_text(f"[workspace]\nmembers = [{', '.join(members)}]\n", encoding="utf-8")

    def test_flat_and_two_level_layouts_select_identical_jobs_and_check_tools(self) -> None:
        pairs = [
            ("crates/fraktor-actor-kernel", "crates/actor/kernel", "fraktor-actor-kernel"),
            ("crates/fraktor-actor-adaptor-std", "crates/actor/adaptor-std", "fraktor-actor-adaptor-std"),
            ("crates/fraktor-actor", "crates/actor/bundle", "fraktor-actor"),
            ("crates/fraktor-stream-kernel", "crates/stream/kernel", "fraktor-stream-kernel"),
            ("crates/fraktor-testkit", "crates/actor-testkit/bundle", "fraktor-testkit"),
            ("crates/fraktor-stream-testkit", "crates/stream-testkit/bundle", "fraktor-stream-testkit"),
        ]
        with tempfile.TemporaryDirectory() as tmp:
            flat_root = Path(tmp) / "flat"
            grouped_root = Path(tmp) / "grouped"
            flat_root.mkdir()
            grouped_root.mkdir()
            self._write_workspace(flat_root, [(f, pkg) for f, _, pkg in pairs])
            self._write_workspace(grouped_root, [(g, pkg) for _, g, pkg in pairs])
            for flat_dir, grouped_dir, _ in pairs:
                for suffix in ("src/lib.rs", "tests/x.json", "build.rs", "Cargo.toml"):
                    fp = f"{flat_dir}/{suffix}"
                    gp = f"{grouped_dir}/{suffix}"
                    self.assertEqual(
                        mod.select_pr_ci_jobs("pull_request", [fp], repo_root=flat_root),
                        mod.select_pr_ci_jobs("pull_request", [gp], repo_root=grouped_root),
                        (fp, gp),
                    )
                    self.assertEqual(
                        mod.run_check_tools("pull_request", [fp], repo_root=flat_root),
                        mod.run_check_tools("pull_request", [gp], repo_root=grouped_root),
                        (fp, gp),
                    )

    def test_deleted_renamed_unregistered_broken_duplicate_and_empty_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._write_workspace(root, [("crates/fraktor-actor", "fraktor-actor")])
            # Boundary: crates/fraktor-actor must not match crates/fraktor-actor-kernel.
            self.assertEqual(
                mod.select_pr_ci_jobs("pull_request", ["crates/fraktor-actor-kernel/src/lib.rs"], repo_root=root),
                ALL_TRUE,
            )
            self.assertTrue(
                mod.run_check_tools("pull_request", ["crates/fraktor-actor-kernel/src/lib.rs"], repo_root=root)
            )
            # Deleted / unregistered crate runs everything.
            self.assertEqual(
                mod.select_pr_ci_jobs("pull_request", ["crates/deleted/src/lib.rs"], repo_root=root), ALL_TRUE
            )
            self.assertTrue(mod.run_check_tools("pull_request", ["crates/deleted/src/lib.rs"], repo_root=root))
            # Renamed package (unknown package name) runs everything.
            self._write_workspace(root, [("crates/actor/bundle", "fraktor-actor-renamed")])
            self.assertEqual(
                mod.select_pr_ci_jobs("pull_request", ["crates/actor/bundle/src/lib.rs"], repo_root=root), ALL_TRUE
            )
            # Broken manifest, duplicate package name, and zero crates run everything with a stderr warning.
            for label, setup in (
                ("broken", lambda r: (r / "Cargo.toml").write_text("[workspace\nbroken", encoding="utf-8")),
                (
                    "duplicate",
                    lambda r: self._write_workspace(r, [("crates/a", "fraktor-dup"), ("crates/b", "fraktor-dup")]),
                ),
                (
                    "empty",
                    lambda r: (r / "Cargo.toml").write_text('[workspace]\nmembers = ["examples"]\n', encoding="utf-8"),
                ),
            ):
                case_dir = root / label
                case_dir.mkdir()
                setup(case_dir)
                err = io.StringIO()
                with mock.patch.object(sys, "stderr", err):
                    jobs = mod.select_pr_ci_jobs("pull_request", ["crates/a/src/lib.rs"], repo_root=case_dir)
                    tools = mod.run_check_tools("pull_request", ["crates/a/src/lib.rs"], repo_root=case_dir)
                self.assertEqual(jobs, ALL_TRUE, label)
                self.assertTrue(tools, label)
                self.assertIn("warning:", err.getvalue(), label)

    def test_git_mode_package_rename_and_new_manifest_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)
            self._write_workspace(
                repo,
                [
                    ("crates/fraktor-actor-kernel", "fraktor-actor-kernel"),
                    ("crates/fraktor-stream-testkit", "fraktor-stream-testkit"),
                ],
            )
            (repo / "crates/fraktor-actor-kernel/src").mkdir(parents=True)
            (repo / "crates/fraktor-actor-kernel/src/lib.rs").write_text("// v1\n", encoding="utf-8")
            for cmd in (
                ["git", "init", "-b", "main"],
                ["git", "config", "user.email", "test@example.com"],
                ["git", "config", "user.name", "Test"],
                ["git", "add", "."],
                ["git", "commit", "-m", "base"],
            ):
                subprocess.run(cmd, cwd=repo, check=True, capture_output=True)
            base_sha = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
            ).stdout.strip()

            # 1. Editing Cargo.toml without changing [package].name keeps existing selection (ALL_FALSE).
            (repo / "crates/fraktor-stream-testkit/Cargo.toml").write_text(
                '[package]\nname = "fraktor-stream-testkit"\nversion = "0.1.1"\n', encoding="utf-8"
            )
            subprocess.run(["git", "commit", "-am", "bump version"], cwd=repo, check=True, capture_output=True)
            bump_sha = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
            ).stdout.strip()
            buf, err = io.StringIO(), io.StringIO()
            with mock.patch.object(sys, "stdout", buf), mock.patch.object(sys, "stderr", err):
                rc = mod.main(
                    [
                        "--event",
                        "pull_request",
                        "--base-ref",
                        "main",
                        "--base",
                        base_sha,
                        "--head",
                        bump_sha,
                        "--repo-root",
                        str(repo),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                json.loads(buf.getvalue()),
                {**ALL_FALSE, mod.DOCS_ONLY: False, mod.RUN_CHECK_TOOLS: True, mod.QUINT_PR_CHECKS: False},
            )

            # 2. Renaming [package].name to a known skip pattern (fraktor-testkit) must fail closed (ALL_TRUE).
            (repo / "crates/fraktor-actor-kernel/Cargo.toml").write_text(
                '[package]\nname = "fraktor-testkit"\nversion = "0.1.0"\n', encoding="utf-8"
            )
            (repo / "crates/fraktor-actor-kernel/src/lib.rs").write_text("// v2\n", encoding="utf-8")
            subprocess.run(["git", "commit", "-am", "rename package"], cwd=repo, check=True, capture_output=True)
            rename_sha = subprocess.run(
                ["git", "rev-parse", "HEAD"], cwd=repo, check=True, capture_output=True, text=True
            ).stdout.strip()
            buf, err = io.StringIO(), io.StringIO()
            with mock.patch.object(sys, "stdout", buf), mock.patch.object(sys, "stderr", err):
                rc = mod.main(
                    [
                        "--event",
                        "pull_request",
                        "--base-ref",
                        "main",
                        "--base",
                        bump_sha,
                        "--head",
                        rename_sha,
                        "--repo-root",
                        str(repo),
                    ]
                )
            self.assertEqual(rc, 0)
            self.assertEqual(
                json.loads(buf.getvalue()),
                {**ALL_TRUE, mod.DOCS_ONLY: False, mod.RUN_CHECK_TOOLS: True, mod.QUINT_PR_CHECKS: False},
            )
            self.assertIn("warning:", err.getvalue())

            # 3. A new or unreadable crate manifest in base must also fail closed.
            err = io.StringIO()
            with mock.patch.object(sys, "stderr", err):
                self.assertFalse(
                    mod.crate_paths.check_base_crate_manifests(
                        ["crates/fraktor-new/Cargo.toml"],
                        {"crates/fraktor-new": "fraktor-new"},
                        lambda _p: None,
                    )
                )
            self.assertIn("warning:", err.getvalue())
            err = io.StringIO()
            with mock.patch.object(sys, "stderr", err):
                self.assertFalse(
                    mod.crate_paths.check_base_crate_manifests(
                        ["crates/fraktor-new/Cargo.toml"],
                        {"crates/fraktor-new": "fraktor-new"},
                        lambda _p: "[package\nbroken",
                    )
                )
            self.assertIn("warning:", err.getvalue())


if __name__ == "__main__":
    unittest.main()
