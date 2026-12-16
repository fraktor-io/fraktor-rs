# SPDX-License-Identifier: Apache-2.0
"""Static tables and stub scripts for check_workflows_check_pr.py."""

from __future__ import annotations

LOCAL, MERGE_GROUP, DISPATCH, CI_ONLY = "local", "merge-group", "dispatch", "ci-only"

JOBS = {
    "check": (LOCAL, "check_pr.sh。step ごとの対応は STEPS"),
    "fast-gates": (LOCAL, "check_pr.sh の fast gates。#2704 で check から分けた。step ごとの対応は STEPS"),
    "quint-parts": (CI_ONLY, "quint の part を選ぶだけで、何も検査しない"),
    "pr-ci-jobs": (CI_ONLY, "PR の段で重いジョブ 6 本のどれを流すかを選ぶだけで、何も検査しない（#2281）"),
    "docs-check": (LOCAL, "check_pr.sh の fast gates。md だけの PR で check の代わりに流す（オーナー承認）"),
    "quint": (
        MERGE_GROUP,
        (
            "specs・fixtures・mbt の3つ。PR の段で自前 fraktor-pr、merge_group で自前 fraktor が流す（#2043）。"
            "手元の check_pr.sh には未組み込み（予定：#2009）"
        ),
    ),
    "no-std-reentry": (LOCAL, "check_pr.sh の [rust 5/7] no-std reentry verify (#689)"),
    "kernel-no-std": (LOCAL, "check_pr.sh の [jobs] kernel-no-std"),
    "id-allocator": (LOCAL, "check_pr.sh の [jobs] id-allocator。armv5te の行は PR の段の ubuntu-latest で流す"),
    "execution-host-link-check (ubuntu-latest)": (
        LOCAL,
        "check_pr.sh の [jobs] execution-host-link-check（Spark は linux の ARM64）",
    ),
    "execution-host-link-check (macos-15-intel)": (
        MERGE_GROUP,
        ("Apple の ld64 の行。Spark では流せないため PR の段と push: main の macos-15-intel で流す（#2043）"),
    ),
    "embedded-link-check": (LOCAL, "check_pr.sh の [jobs] embedded-link-check"),
    "fsm-timer-scan-coverage": (LOCAL, "check_pr.sh の [jobs] fsm-timer-scan-coverage"),
    "condition-one-coverage": (LOCAL, "check_pr.sh の [jobs] condition-one-coverage"),
    "windows": (
        MERGE_GROUP,
        "Spark では流せない（Windows）ため PR の段と push: main の windows-latest で流す（#2043）",
    ),
    "cargo-mutants": (DISPATCH, "workflow_dispatch の jobs=cargo-mutants だけ。merge group でも流れない"),
    "bug-pr-mbt": (DISPATCH, "workflow_dispatch の jobs=bug-pr-mbt だけ。PR の段の判定は bug-pr-mbt.yml"),
    "ignored-tests": (DISPATCH, "workflow_dispatch の jobs=ignored-tests だけ。毎晩の分は ignored-tests.yml"),
}

STEPS = {
    "Record the job's start": (CI_ONLY, "records the start for `Run time against the limit`; it checks nothing"),
    "Verify PR test merge parents": (CI_ONLY, "the parents of the PR's test merge exist only in a pull_request run"),
    "Verify merge group parents": (CI_ONLY, "the group's base and head exist only in a merge_group run"),
    "Ignored tests name no issue this PR closes (#1557)": (
        CI_ONLY,
        "reads the issues the PR or the group closes from GitHub; the PR's run checks it too",
    ),
    "Report Quint and MBT gaps": (
        CI_ONLY,
        "the report fails nothing; its test report_qnt_gaps_test.py runs here in the PR's run too",
    ),
    "Fetch the commits the gates compare with": (
        CI_ONLY,
        "a clone check_pr.sh runs in has the base already; the fast-gates job's shallow checkout does not (#2704)",
    ),
    "npm ci": (LOCAL, "check_fast_gates.sh requires node_modules/"),
    "Pekko source": (LOCAL, "check_fast_gates.sh fetches pekko/ when it is missing"),
    "Fast gates (python, ledger, license, hygiene)": (LOCAL, "check_fast_gates.sh"),
    "Fast gates (docs-only)": (LOCAL, "check_fast_gates.sh --docs-only"),
    "check:aislop": (LOCAL, "check_fast_gates.sh"),
    "actor Cargo dependency directions (#930)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "Install pinned cargo-deny (#2675)": (LOCAL, "check_pr.sh requires cargo-deny on PATH"),
    "Dependency licenses (#2675)": (LOCAL, "dependency licenses (cargo-deny, #2675)"),
    "actor source dependency directions (#930)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "execution host definers carry links (#999)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "kernel source tests manifest (#1021)": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "Replay draft decisions": (LOCAL, "[rust 3/7] cargo test"),
    "cargo test": (LOCAL, "[rust 3/7] cargo test"),
    "cargo test (port contracts with tokio)": (LOCAL, "[rust 3/7] cargo test"),
    "cargo test (tracing logger)": (LOCAL, "[rust 3/7] cargo test"),
    "cargo clippy": (LOCAL, "[rust 2/7] cargo clippy"),
    "cargo clippy (kernel crate alone,": (LOCAL, "[rust 2/7] cargo clippy (kernel crate alone, #950)"),
    "cargo fmt": (LOCAL, "[rust 1/7] cargo fmt --check"),
    "cargo check (no_std, thumbv7em)": (LOCAL, "[rust 4/7] cargo check (no_std, thumbv7em)"),
    "cargo check (no_std, thumbv7em, blocking waits)": (LOCAL, "[rust 4/7] cargo check (no_std, thumbv7em)"),
    "no-test-support verify (#440)": (LOCAL, "[rust 4/7] no-test-support verify (#440)"),
    "lock discipline trial (#1286,": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "Workflow replays": (LOCAL, "[rust 3/7] cargo test"),
    "quint shards domain (#2620)": (LOCAL, "[rust 3/7] cargo test の mbt_run と、tools tests の差分試験"),
    "syn-check tests": (LOCAL, "[rust 6/7] syn-check tests"),
    "No syn-check suppression comments": (LOCAL, "[rust 3/7] crate dependencies and tools tests"),
    "syn checker at the base": (LOCAL, "[rust 6/7] syn checker at the base"),
    "syn checker": (LOCAL, "[rust 7/7] syn checker"),
    "PR public API additions": (CI_ONLY, "a report for PRs to a base other than main; it fails nothing"),
    "MBT replays are selected": (
        LOCAL,
        "MBT replays are selected (check), after check_pr.sh's cargo test wrapped in mbt_test_selection.py; a scoped run checks the replays of its packages (#1960)",
    ),
    "Report candidate MBT replay selection": (CI_ONLY, "a report with continue-on-error; it fails nothing"),
    "Run time against the limit": (CI_ONLY, "a warning about the job's own run time; it fails nothing"),
}

EQUIVALENT = {"cargo fmt --check": "cargo fmt --all -- --check"}
IGNORED_FLAGS = {"--locked", "--quiet"}

STUBBED_SCRIPTS = (
    "scripts/local_rust_pause_guard.py",
    "scripts/select_fast_gates.py",
    "scripts/check_fast_gates.sh",
    "scripts/check_crate_dependencies_test.py",
    "scripts/check_crate_dependencies.py",
    "scripts/syn_check_at_base.sh",
    "scripts/check_cargo_deny_licenses_test.py",
    "scripts/check_cargo_deny_licenses.py",
    "scripts/check_execution_host_definers_test.py",
    "scripts/check_execution_host_definers.py",
    "scripts/check_kernel_source_tests_manifest_test.py",
    "scripts/check_kernel_source_tests_manifest.py",
    "scripts/condition_one_coverage.py",
    "scripts/fsm_timer_scan_coverage.py",
    "tools/execution-host-link-check/check_test.py",
    "tools/execution-host-link-check/check.py",
    "tools/embedded-link-check/check_test.py",
    "tools/embedded-link-check/check.py",
    "tools/quint-shards-domain/differential.py",
)

GIT = '#!/bin/sh\n[ "$1" = grep ] && exit 1\necho 0000000000000000000000000000000000000000\n'
CARGO = """#!/bin/sh
printf '%s\\t%s\\n' "${RUSTFLAGS:-}" "$*" >> "$CHECK_PR_CARGO_LOG"
# no-test-support verify: only the default build of the verify crate has adaptor-std.
if [ "$1" = tree ]; then
  case " $* " in
    *" --no-default-features "*|*" -i "*) ;;
    *) echo fraktor-actor-adaptor-std ;;
  esac
fi
"""
SCOPE = "#!/usr/bin/env python3\nimport os\nprint(os.environ.get('CHECK_PR_SCOPE', ''))\n"
JOB_SELECTION = (
    "#!/usr/bin/env python3\nimport os, sys\n"
    "print(os.environ['CHECK_PR_ALL_JOBS'] if sys.argv[-1] == 'all' else os.environ.get('CHECK_PR_JOBS', ''))\n"
)
MBT_SELECTION = (
    "#!/usr/bin/env python3\nimport os, subprocess, sys\n"
    "open(os.environ['CHECK_PR_SCRIPT_LOG'], 'a').write(os.path.relpath(sys.argv[0]) + '\\n')\n"
    "if '--' in sys.argv:\n    sys.exit(subprocess.run(sys.argv[sys.argv.index('--') + 1:]).returncode)\n"
)
RECORD = (
    "#!/usr/bin/env python3\nimport os, sys\n"
    "open(os.environ['CHECK_PR_SCRIPT_LOG'], 'a').write(os.path.relpath(sys.argv[0]) + '\\n')\n"
)
RECORD_SHELL = '#!/bin/sh\necho "${0#./} $*" >> "$CHECK_PR_SCRIPT_LOG"\n'
NOT_LISTED = "#!/usr/bin/env python3\nimport sys\nsys.exit(1)\n"
TOOLS = ("qemu-arm", "arm-linux-gnueabi-gcc", "rustc")
RUSTUP = "#!/bin/sh\necho thumbv7em-none-eabihf\n"
NO_FORMAL_TARGETS = "#!/usr/bin/env python3\nprint('{\"targets\": []}')\n"
JQ = "#!/bin/sh\ncat > /dev/null\necho /bin/sh\n"
