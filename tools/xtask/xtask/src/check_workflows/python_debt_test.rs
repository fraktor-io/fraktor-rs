// SPDX-License-Identifier: Apache-2.0
use std::fs;

use tempfile::tempdir;

use super::{emit_report, scan_makefile, scan_repo, scan_workflow};

#[test]
fn positive_workflow_and_makefile_python_invocations_emit_exact_warnings_and_gha_annotation() {
  let root = tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  fs::write(
    root.path().join(".github/workflows/demo.yml"),
    r#"name: Demo
on: workflow_dispatch
jobs:
  run:
    runs-on: ubuntu-latest
    steps:
      - name: Run Python script
        run: python3 scripts/foo.py --check
      - name: Run via uv and inline python
        run: |
          uv run python3 scripts/bar.py
          python3 -c 'print("hello")'
"#,
  )
  .unwrap();
  fs::write(
    root.path().join("Makefile.toml"),
    r#"[config]
skip_core_tasks = true

[tasks.ci-ok]
command = "cargo"
args = ["run", "--locked", "--manifest-path", "tools/xtask/Cargo.toml", "-p", "xtask", "--", "check-workflows"]
"#,
  )
  .unwrap();

  let findings = scan_repo(root.path()).unwrap();
  assert_eq!(findings.len(), 3, "{findings:?}");
  assert_eq!((findings[0].path.as_str(), findings[0].line), (".github/workflows/demo.yml", 8));
  assert_eq!((findings[1].path.as_str(), findings[1].line), (".github/workflows/demo.yml", 11));
  assert_eq!((findings[2].path.as_str(), findings[2].line), (".github/workflows/demo.yml", 12));

  let mut out = Vec::new();
  let mut err = Vec::new();
  emit_report(&findings, false, &mut out, &mut err).unwrap();
  assert!(out.is_empty(), "non-GHA stdout must stay empty: {}", String::from_utf8_lossy(&out));
  let stderr = String::from_utf8(err).unwrap();
  assert!(
    stderr.contains(
      "warning[workflow-python-debt]: .github/workflows/demo.yml:8: invokes Python (python3 scripts/foo.py --check); \
       migrate to makers + xtask + formal verification and delete the Python script (#2164)"
    ),
    "{stderr}"
  );
  assert!(
    stderr.contains(
      "warning[workflow-python-debt]: .github/workflows/demo.yml:11: invokes Python (uv run python3 scripts/bar.py); \
       migrate to makers + xtask + formal verification and delete the Python script (#2164)"
    ),
    "{stderr}"
  );
  assert!(
    stderr.contains(
      "warning[workflow-python-debt]: .github/workflows/demo.yml:12: invokes Python (python3 -c 'print(\"hello\")'); \
       migrate to makers + xtask + formal verification and delete the Python script (#2164)"
    ),
    "{stderr}"
  );
  assert!(stderr.contains("warnings by rule: workflow-python-debt=3\n"), "{stderr}");
  assert!(
    stderr.contains("1 workflow/makefile file(s), 0 violations, 3 workflow-python-debt warning(s)\n"),
    "{stderr}"
  );

  let mut gha_out = Vec::new();
  let mut gha_err = Vec::new();
  emit_report(&findings, true, &mut gha_out, &mut gha_err).unwrap();
  let stdout = String::from_utf8(gha_out).unwrap();
  assert_eq!(
    stdout,
    "::warning title=Workflow Python debt (#2164)::3 Python invocation(s) remain across 1 workflow/Makefile file(s). \
     Port them to makers + xtask + formal verification and delete the Python scripts.\n"
  );
}

#[test]
fn makefile_python_command_uv_args_and_script_are_detected() {
  let makefile = r##"# python3 scripts/ignored_comment.py
[config]
skip_core_tasks = true

[tasks.direct]
command = "python3"
args = ["scripts/one.py"]

[tasks.via-uv]
command = "uv"
args = [
  "run",
  "--with",
  "pyyaml",
  "python3",
  "scripts/two.py",
]

[tasks.via-script]
script = [
  "# python3 scripts/comment.py",
  "scripts/three.py --flag",
]

[tasks.via-multiline]
script = """
cargo --version
python3 -c 'print(1)'
"""

[tasks.clean]
command = "cargo"
args = ["run", "-p", "xtask", "--", "check-workflows"]
"##;

  let findings = scan_makefile("Makefile.toml", makefile);
  let lines: Vec<usize> = findings.iter().map(|f| f.line).collect();
  assert_eq!(lines, vec![6, 11, 22, 28], "{findings:?}");
}

#[test]
fn noise_filter_ignores_comments_setup_python_globs_and_non_invocation_references() {
  let workflow = r#"# scripts/ci_quint_parts.py picks parts
name: CodeQL
on:
  pull_request:
    paths:
      - '**/*.py'
      - 'scripts/quint_pr_changed.py'
jobs:
  analyze:
    runs-on: ubuntu-latest
    strategy:
      matrix:
        language:
          - python
    steps:
      - name: Setup Python and verify release-gate.py metadata
        uses: actions/setup-python@v5
        with:
          python-version: "3.12"
      - uses: actions/checkout@v6
        with:
          sparse-checkout: |
            scripts/lean_clean_check.py
      - name: Inspect files without running Python
        run: |
          # python3 scripts/not_run.py
          if git diff --quiet --no-renames "$BASE" HEAD -- \
            scripts/check_cargo_audit.py scripts/check_cargo_deny_licenses.py; then
            echo "ledger/tools/spec_port_gaps.py unchanged"
          fi
          if [[ -f website/scripts/build_site.py ]]; then
            echo "exists"
          fi
          git show "$BASE:scripts/mbt_registry.py" > "$tools/mbt_registry.py"
          echo "uv-managed Python dependencies: not scanned"
          cargo run -p xtask -- check-workflows
"#;

  let findings = scan_workflow(".github/workflows/codeql.yml", workflow);
  assert!(findings.is_empty(), "expected no false positives, got {findings:?}");
}

#[test]
fn shell_wrappers_pipes_substitutions_and_heredocs_are_handled_accurately() {
  let workflow = r#"name: Complex
on: workflow_dispatch
jobs:
  run:
    runs-on: ubuntu-latest
    steps:
      - run: |
          PATH="$PWD/node_modules/.bin:$PATH" python3 scripts/mbt_test_selection.py
          title=$(python3 -c 'print("x")')
          done < <(python3 .github/crates-io.py plan --format lines)
          prev=$(git tag | awk '{print $1}' | python3 .github/release-gate.py latest-tag || true)
          python3 - "$REPO" <<'PY'
          import sys
          python3 = "inside heredoc, must not double count"
          PY
          scripts/direct_exec.py --ok
      - run: >-
          python3 scripts/lean_clean_check.py gate
          --shards-result "$SHARDS_RESULT"
"#;

  let findings = scan_workflow(".github/workflows/complex.yml", workflow);
  let lines: Vec<usize> = findings.iter().map(|f| f.line).collect();
  assert_eq!(lines, vec![8, 9, 10, 11, 12, 16, 18], "{findings:?}");
}

#[test]
fn clean_repo_emits_none_and_no_gha_annotation() {
  let root = tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  fs::write(
    root.path().join(".github/workflows/clean.yml"),
    r#"name: Clean
on: workflow_dispatch
jobs:
  check:
    runs-on: ubuntu-latest
    steps:
      - run: makers ci-check-workflows-needs
      - run: cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows
"#,
  )
  .unwrap();
  fs::write(
    root.path().join("Makefile.toml"),
    r#"[config]
skip_core_tasks = true

[tasks.ci-check-workflows-needs]
command = "cargo"
args = ["run", "--locked", "--manifest-path", "tools/xtask/Cargo.toml", "-p", "xtask", "--", "check-workflows", "--needs"]
"#,
  )
  .unwrap();

  let findings = scan_repo(root.path()).unwrap();
  assert!(findings.is_empty(), "{findings:?}");

  let mut out = Vec::new();
  let mut err = Vec::new();
  emit_report(&findings, true, &mut out, &mut err).unwrap();
  let stdout = String::from_utf8(out).unwrap();
  let stderr = String::from_utf8(err).unwrap();
  assert!(stdout.is_empty(), "clean repo must not emit ::warning even on GITHUB_ACTIONS=true: {stdout}");
  assert_eq!(stderr, "warnings by rule: none\n");
  assert!(!stderr.contains("warning[workflow-python-debt]"), "{stderr}");
}

#[test]
fn arithmetic_bit_shifts_here_strings_and_real_heredocs_are_distinguished() {
  let workflow = r#"name: ShiftsAndHeredocs
on: workflow_dispatch
jobs:
  run:
    runs-on: ubuntu-latest
    steps:
      - run: |
          val=$(( 1 << shift ))
          python3 scripts/foo.py
          (( x = a << b ))
          python3 scripts/bar.py
          nested=$(( (1 + (2)) << shift ))
          (( x <<= 2 ))
          let x<<=1
          cat <<< word
          python3 scripts/baz.py
          cat <<EOF
          python3 scripts/inside_bare_heredoc.py
          EOF
          cat <<'SINGLE'
          python3 scripts/inside_single_heredoc.py
          SINGLE
          cat <<-DASH
          python3 scripts/inside_dash_heredoc.py
          DASH
          cat <<"DOUBLE"
          python3 scripts/inside_double_heredoc.py
          DOUBLE
          python3 scripts/after_heredocs.py
"#;

  let findings = scan_workflow(".github/workflows/shifts.yml", workflow);
  let lines: Vec<usize> = findings.iter().map(|f| f.line).collect();
  assert_eq!(lines, vec![9, 11, 16, 29], "{findings:?}");
}
