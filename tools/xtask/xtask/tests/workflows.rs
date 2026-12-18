// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  process::{id, Command},
};
use std::{os::unix::fs::symlink, path::Path};
use tempfile::tempdir;

#[test]
fn publish_requires_both_success_and_evidence() {
  let output = env::temp_dir().join(format!("workflow-output-{}", id()));
  fs::File::create_new(&output).unwrap();
  for outcome in ["success", "skipped", "cancelled", "failure", ""] {
    for full in ["true", "false", ""] {
      fs::write(&output, "").unwrap();
      let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(["check-workflows", "--publish"])
        .env("GITHUB_OUTPUT", &output)
        .env("VERIFY_OUTCOME", outcome)
        .env("FULL_CHECK", full)
        .output()
        .unwrap();
      let expected = outcome == "success" && full == "true";
      assert_eq!(result.status.success(), expected);
      assert_eq!(fs::read_to_string(&output).unwrap(), format!("full-check={expected}\n"));
    }
  }
  fs::remove_file(output).unwrap();
}

#[test]
fn only_xtask_checkers_run_as_cargo() {
  let script = include_str!("../../../../scripts/check_fast_gates.sh");
  let invocation = r#"cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows --if-needed --gates "$gates""#;
  let links = "cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- md-links";
  let calls: Vec<_> =
    script.lines().map(str::trim).filter(|line| !line.starts_with('#') && line.contains("cargo ")).collect();
  assert_eq!(calls, [
    invocation,
    links,
    &format!(r#"queue_task "md-links" "xtask md-links" {links}"#),
    &format!(r#"queue_task "workflows" "xtask check-workflows" {invocation}"#),
  ]);
}

#[test]
fn workflow_and_local_drift_are_rejected() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = tempdir().unwrap();
  let dir = root.path().join(".github/workflows");
  fs::create_dir_all(&dir).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let entry = entry.unwrap();
    if entry.path().is_file() {
      fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
  }
  fs::create_dir(root.path().join("scripts")).unwrap();
  symlink(repo.join("scripts/select_check_pr_jobs.py"), root.path().join("scripts/select_check_pr_jobs.py")).unwrap();
  let script = "scripts/check_pr.sh";
  let ci = ".github/workflows/ci.yml";
  let draft = ".github/workflows/draft-ready.yml";
  let agent = ".github/workflows/pr-agent.yml";
  let signal = ".github/workflows/pr-agent-signal.yml";
  fs::copy(repo.join(script), root.path().join(script)).unwrap();
  let run =
    || Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
  let baseline = run();
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  for (file, from, to, reason) in [
    (
      ci,
      "python3 scripts/condition_one_coverage.py",
      "python3 scripts/condition_one_coverage.py && python3 scripts/check_workflows.py",
      "missing local script scripts/check_workflows.py",
    ),
    (ci, "timeout-minutes: 54", "timeout-minutes: 55", "layout=false"),
    (ci, "elapsed * 2 > limit", "elapsed > limit", "layout=false"),
    (ci, "git rev-list --first-parent", "git rev-list", "layout=false"),
    (ci, "  check:\n", "  missing-check:\n", "invalid worker set"),
    (ci, "  check:\n", "  surprise: {}\n  check:\n", "layout=false"),
    (
      ci,
      "    runs-on: ubuntu-latest\n    timeout-minutes: 5\n    permissions:\n      contents: read\n    outputs:\n      matrix:",
      "    runs-on: [self-hosted, linux, fraktor, fraktor-pr]\n    timeout-minutes: 5\n    permissions:\n      contents: \
       read\n    outputs:\n      matrix:",
      "routing=false",
    ),
    (".github/workflows/main-pr-ci.yml", "reopened, ready_for_review", "reopened", "invalid main PR gate triggers"),
    (".github/workflows/pr-agent.yml", "fraktor-pr-agent", "fraktor-pr", "runner or event contract changed"),
    (".github/workflows/pr-agent.yml", "needs: authorize", "needs: []", "runner or event contract changed"),
    (signal, "[opened, reopened]", "[opened, reopened, ready_for_review]", "runner or event contract changed"),
    (signal, "[opened, reopened]", "[opened, reopened, synchronize]", "runner or event contract changed"),
    (agent, ".state == \"open\" and .base", ".base", "PR authorization changed"),
    (agent, " and .base.ref == \"main\")", ")", "PR authorization changed"),
    (agent, "\"$head_repo\" == \"$GITHUB_REPOSITORY\"", "-n \"$head_repo\"", "PR authorization changed"),
    (agent, "\"open\" and .base", "\"open\" and .draft == false and .base", "PR authorization changed"),
    (agent, "--connect-timeout 3 --max-time 5 ", "", "missing preflight or isolation"),
    (agent, "exec >/dev/null 2>&1\n", "", "missing preflight or isolation"),
    (agent, "for attempt in 1 2; do", "for attempt in 1 2 3; do", "missing preflight or isolation"),
    (agent, "-o pipefail {0}", "-eo pipefail {0}", "without errexit"),
    (
      agent,
      "diagnose warning \"$reason\"\n            exit 0",
      "diagnose warning \"$reason\"\n            exit 1",
      "missing preflight or isolation",
    ),
    (
      agent,
      "failed command=$command\"\n",
      "failed command=$command\"\n                exit 1\n",
      "advisory failure can fail main",
    ),
    (
      agent,
      "*) exit 0 ;;\n          esac\n          python3",
      "*) exit 1 ;;\n          esac\n          python3",
      "advisory failure can fail main",
    ),
    (agent, "reason=endpoint_timeout ;;", "reason=timeout ;;", "diagnostic endpoint_timeout is not emitted"),
    (agent, "/models\" 3>&-)", "/models\")", "missing preflight or isolation"),
    (agent, "sleep 10 3>&-", "sleep 10", "client keeps fd 3"),
    (agent, "curl_exit=0 reason=\n", "curl_exit=0 reason=\n          probe=\"$(python3 -V)\"\n", "client keeps fd 3"),
    (agent, "\"$command\" 3>&-; then", "\"$command\"; then", "client keeps fd 3"),
    (
      agent,
      "exec >/dev/null 2>&1\n",
      "exec >/dev/null 2>&1\n          echo \"$endpoint\" >&3\n",
      "unreviewed runner output",
    ),
    (draft, "          permission-contents: write\n", "", "draft-ready.yml: app token lacks contents: write"),
    (draft, "          permission-pull-requests: write\n", "", "draft-ready.yml: app token lacks pull-requests: write"),
    (draft, "permission-contents: write", "permission-contents: read", "app token lacks contents: write"),
    (draft, "actions/create-github-app-token@", "actions/other-token@", "draft-ready.yml: missing app token step"),
    (
      script,
      r#"cargo clippy -j "$jobs" -p fraktor-actor-kernel --all-targets -- -D warnings"#,
      ":",
      "missing local command",
    ),
    (
      script,
      r#"RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-port"#,
      r#"cargo check -j "$jobs" -p fraktor-actor-port"#,
      "missing local command",
    ),
    (script, "-C instrument-coverage", "-C debug-assertions", "missing local command"),
    (script, "scripts/condition_one_coverage.py", "scripts/other.py", "missing local script"),
  ] {
    let target = root.path().join(file);
    let original = fs::read_to_string(&target).unwrap();
    assert!(original.contains(from), "{from}");
    fs::write(&target, original.replacen(from, to, 1)).unwrap();
    let output = run();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && error.contains(reason), "{from}: {error}");
    fs::write(target, original).unwrap();
  }
}

#[test]
fn workflow_selection_uses_real_git_and_cli() {
  let root = tempdir().unwrap();
  let output = Command::new("bash")
    .current_dir(root.path())
    .env_clear()
    .env("HOME", root.path())
    .env("PATH", env::var_os("PATH").unwrap())
    .env("REPO", Path::new(env!("CARGO_MANIFEST_DIR")).join("../../.."))
    .env("XTASK", env!("CARGO_BIN_EXE_xtask"))
    .args(["-ec", r#"
      git init -q -b main
      mkdir -p scripts docs/design tools/xtask/{xtask/src,workflows-domain/src} .git/bin .github/workflows
      cp "$REPO"/scripts/{check_fast_gates.sh,select_fast_gates*.py,local_rust_pause_guard.py} scripts/
      touch docs/design/issue-206-file-origin.tsv
      echo 'jobs: {}' > .github/workflows/ci.yml
      echo 'jobs: {}' > .github/workflows/main-pr-ci.yml
      files=(tools/xtask/{xtask/src/check_workflows.rs,workflows-domain/src/lib.rs,workflows-domain/src/contract.rs,Cargo.lock})
      touch "${files[@]}"
      git add .
      git -c user.name=Test -c user.email=test@example.invalid commit -qm base
      git switch -qc topic
      export PATH="$PWD/.git/bin:$PATH"
      printf '%s\n' '#!/bin/sh' 'while [ "$1" != -- ]; do shift; done' 'shift' 'exec "$XTASK" "$@"' > .git/bin/cargo
      printf '%s\n' '#!/bin/sh' 'exit 0' > .git/bin/uv
      chmod +x .git/bin/{cargo,uv}
      # Only a real validation of the malformed fixture can produce this diagnostic.
      must_validate() {
        if bash scripts/check_fast_gates.sh --skip-aislop "$@" >.git/log 2>&1; then exit 1; fi
        grep -q 'invalid worker set' .git/log || { cat .git/log; exit 1; }
      }
      touch unrelated.rs
      bash scripts/check_fast_gates.sh --skip-aislop
      rm unrelated.rs
      echo changed >> "${files[0]}"
      must_validate
      git restore "${files[0]}"
      for gates in "$(GITHUB_ACTIONS=true python3 scripts/select_fast_gates.py --skip-aislop)" "$(python3 scripts/select_fast_gates.py --all)"; do
        if "$XTASK" check-workflows --if-needed --gates "$gates" >.git/log 2>&1; then exit 1; fi
        grep -q "invalid worker set" .git/log
      done
      for file in "${files[@]}"; do
        echo changed >> "$file"
        must_validate
        git restore "$file"
      done
      file="${files[0]}"
      echo changed >> "$file"
      bash scripts/check_fast_gates.sh --docs-only
      git add "$file"
      : > "$file"
      must_validate
      git restore --staged "$file"
      touch tools/xtask/new.rs
      must_validate
      git add tools/xtask/new.rs
      git -c user.name=Test -c user.email=test@example.invalid commit -qm changed
      must_validate
      git update-ref refs/remotes/origin/main HEAD
      bash scripts/check_fast_gates.sh --skip-aislop
      if GIT_DIR=missing "$XTASK" check-workflows --if-needed --gates '' >.git/log 2>&1; then exit 1; fi
      grep -q 'invalid worker set' .git/log
    "#])
    .output()
    .unwrap();
  assert!(
    output.status.success(),
    "{}{}",
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
}
