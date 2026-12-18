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
  let quint = ".github/workflows/quint-verify.yml";
  fs::copy(repo.join(script), root.path().join(script)).unwrap();
  let run =
    || Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
  let baseline = run();
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let sonar = ".github/workflows/sonarqube-cloud.yml";
  let workflow = fs::read_to_string(repo.join(sonar)).unwrap();
  let revision = workflow.split_once("sonarqube-scan-action@").unwrap().1.split_whitespace().next().unwrap();
  let contract = "runner or event contract changed in sonarqube-cloud.yml";
  let step = |name| format!("expected reviewed step: {name}\n{contract}");
  for (file, from, to, reason) in [
    (sonar, "  push:", "  pull_request:\n  push:", contract),
    (sonar, "branches: [main]", "branches: [topic]", contract),
    (sonar, "ubuntu-latest", "self-hosted", contract),
    (sonar, "contents: read", "contents: write", contract),
    (sonar, "jobs:", "env:\n  SONAR_TOKEN: ${{ secrets.SONAR_TOKEN }}\njobs:", contract),
    (sonar, "    env:", "    env:\n      SONAR_TOKEN: ${{ secrets.SONAR_TOKEN }}", contract),
    (sonar, "    runs-on:", "    container: example/image:latest\n    runs-on:", contract),
    (
      sonar,
      "        with:",
      "        env:\n          EXTRA: ${{ secrets.SONAR_TOKEN }}\n        with:",
      &step("actions/checkout"),
    ),
    (sonar, "cancel-in-progress: false", "cancel-in-progress: true", contract),
    (sonar, "    runs-on:", "    continue-on-error: true\n    runs-on:", contract),
    (sonar, "github.ref != 'refs/heads/main'", "false", &step("Skip other refs")),
    (
      sonar,
      "github.ref == 'refs/heads/main' && env.HAS_TOKEN != 'true' && github.event_name ==",
      "env.HAS_TOKEN != 'true' && github.event_name ==",
      &step("Require token for dispatch"),
    ),
    (sonar, "    runs-on:", "    permissions: write-all\n    runs-on:", contract),
    (sonar, "secrets.SONAR_TOKEN != ''", "true", contract),
    (sonar, "exit 1", "exit 0", &step("Require token for dispatch")),
    (sonar, "::notice::Skipping", "::error::Skipping", &step("Skip automatic analysis")),
    (sonar, "fetch-depth: 0", "fetch-depth: 1", &step("actions/checkout")),
    (sonar, "persist-credentials: false", "persist-credentials: true", &step("actions/checkout")),
    (sonar, "origin refs/heads/main", "origin HEAD", &step("Read current main")),
    (sonar, "steps.main.outputs.sha == github.sha", "true", &step("SonarSource/sonarqube-scan-action")),
    (
      sonar,
      revision,
      "v9",
      "sonarqube-cloud.yml: invalid pin or cache policy for SonarSource/sonarqube-scan-action@v9",
    ),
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
    (
      ".github/workflows/main-pr-ci.yml",
      "      issues: read\n      pull-requests: read\n    uses: ./.github/workflows/ci.yml",
      "      pull-requests: read\n    uses: ./.github/workflows/ci.yml",
      "main-pr-ci.yml: job ci lacks issues: read for lock-issues",
    ),
    (
      ci,
      "          GH_TOKEN: ${{ github.token }}\n          GH_REPO: ${{ github.repository }}\n",
      "          GH_REPO: ${{ github.repository }}\n",
      "job check-lints runs lock-issues without issues: read and GH_TOKEN",
    ),
    (
      ci,
      "Cargo.toml -- lock-issues .",
      "Cargo.toml -- --help",
      "lock-issues runs in jobs [], expected [\"check-lints\"]",
    ),
    (quint, "types: [checks_requested]", "types: []", "runner or event contract changed"),
    (quint, r#""linux", "fraktor-mq""#, r#""linux", "fraktor-pr""#, "runner or event contract changed"),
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
    if file == sonar {
      assert_eq!(error, format!("{reason}\ninvalid diff or incomplete verification\n"));
    }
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
