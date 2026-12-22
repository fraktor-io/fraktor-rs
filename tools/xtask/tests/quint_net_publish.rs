// SPDX-License-Identifier: Apache-2.0
//! CLI integration tests for `xtask quint-net publish` with stubbed `gh` executables (#2117).

#![cfg(unix)]

use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn repo_root() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..")
}

fn install_gh(dir: &Path, script: &str) {
  let gh = dir.join("gh");
  let status = Command::new("/bin/sh")
    .args(["-c", "printf '%s' \"$1\" > \"$2\" && chmod 755 \"$2\""])
    .arg("sh")
    .arg(script)
    .arg(&gh)
    .status()
    .expect("install gh stub");
  assert!(status.success(), "failed to install gh stub");
}

fn run_publish_cli(stub_dir: &Path, env_vars: &[(&str, &str)], extra_args: &[&str]) -> Output {
  let mut cmd = xtask_cli();
  cmd.arg("quint-net").arg("publish").args(extra_args);
  cmd.env_clear();
  let path_env = format!("{}:/usr/bin:/bin", stub_dir.display());
  cmd.env("PATH", path_env);
  for (key, val) in env_vars {
    cmd.env(key, val);
  }
  cmd.output().expect("run xtask quint-net publish")
}

#[test]
fn opens_english_issue_and_writes_step_summary_through_cli() {
  let tmp = tempdir().unwrap();
  let log_path = tmp.path().join("gh.log");
  let summary_path = tmp.path().join("summary.md");
  let script = format!(
    r#"#!/bin/sh
printf '%s\n' "$*" >> "{log}"
case "$*" in
  *"/attempts/1/jobs?per_page=100"*)
    printf '%s\n' '[{{"total_count":1,"jobs":[{{"id":42,"name":"quint (specs 1/2)","conclusion":"failure"}}]}}]'
    ;;
  *"repos/fraktor-io/fraktor-rs/issues?"*)
    printf '%s\n' '[[]]'
    ;;
  *"repos/fraktor-io/fraktor-rs/commits/"*)
    printf '%s\n' 'feat(quint): test change (#2117)'
    ;;
  *"actions/workflows/ci.yml/runs"*)
    printf '%s\n' '{{"workflow_runs":[]}}'
    ;;
  "issue create "*)
    printf '%s\n' 'https://github.com/fraktor-io/fraktor-rs/issues/999'
    ;;
  *)
    printf 'unexpected gh call: %s\n' "$*" >&2
    exit 1
    ;;
esac
"#,
    log = log_path.display()
  );
  install_gh(tmp.path(), &script);

  let sha = "a".repeat(40);
  let root = repo_root();
  let out = run_publish_cli(
    tmp.path(),
    &[
      ("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs"),
      ("RUN_ID", "12345"),
      ("RUN_ATTEMPT", "1"),
      ("RUN_URL", "https://github.com/fraktor-io/fraktor-rs/actions/runs/12345"),
      ("HEAD_SHA", &sha),
      ("GITHUB_STEP_SUMMARY", summary_path.to_str().unwrap()),
    ],
    &["--root", root.to_str().unwrap()],
  );
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("https://github.com/fraktor-io/fraktor-rs/issues/999"));

  let gh_log = fs::read_to_string(&log_path).unwrap();
  assert!(
    gh_log.contains("issue create --repo fraktor-io/fraktor-rs --title ci: quint (specs) failed in hourly CI on main")
  );
  assert!(gh_log.contains("# Trigger"));
  assert!(gh_log.contains("MERGE_GROUP_SELECTIVE = False"));
  assert!(gh_log.contains("<!-- quint-net https://github.com/fraktor-io/fraktor-rs/actions/runs/12345/attempts/1 failure quint%20%28specs%29 -->"));
  assert!(gh_log.contains("--label bug --label severity:major --label ci"));

  let summary = fs::read_to_string(&summary_path).unwrap();
  assert!(summary.contains("Opened https://github.com/fraktor-io/fraktor-rs/issues/999"));
}

#[test]
fn fails_closed_on_missing_env_malformed_json_and_api_errors() {
  let tmp = tempdir().unwrap();
  install_gh(tmp.path(), "#!/bin/sh\nprintf 'not-json'\n");
  let sha = "a".repeat(40);
  let root = repo_root();
  let root_str = root.to_str().unwrap();

  // Missing required env var.
  let missing = run_publish_cli(tmp.path(), &[("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs")], &["--root", root_str]);
  assert_eq!(missing.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&missing.stderr).contains("missing required environment variable `RUN_ID`"));

  // Invalid RUN_ID.
  let bad_id = run_publish_cli(
    tmp.path(),
    &[
      ("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs"),
      ("RUN_ID", "not-a-number"),
      ("RUN_URL", "https://github.com/fraktor-io/fraktor-rs/actions/runs/1"),
      ("HEAD_SHA", &sha),
    ],
    &["--root", root_str],
  );
  assert_eq!(bad_id.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&bad_id.stderr).contains("invalid RUN_ID"));

  // Invalid HEAD_SHA.
  let bad_sha = run_publish_cli(
    tmp.path(),
    &[
      ("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs"),
      ("RUN_ID", "1"),
      ("RUN_URL", "https://github.com/fraktor-io/fraktor-rs/actions/runs/1"),
      ("HEAD_SHA", "deadbeef"),
    ],
    &["--root", root_str],
  );
  assert_eq!(bad_sha.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&bad_sha.stderr).contains("invalid HEAD_SHA"));

  // Malformed JSON from gh api.
  let malformed = run_publish_cli(
    tmp.path(),
    &[
      ("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs"),
      ("RUN_ID", "1"),
      ("RUN_URL", "https://github.com/fraktor-io/fraktor-rs/actions/runs/1"),
      ("HEAD_SHA", &sha),
    ],
    &["--root", root_str],
  );
  assert_eq!(malformed.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&malformed.stderr).contains("invalid JSON from gh"));

  // Missing switch file in --root fails closed.
  install_gh(
    tmp.path(),
    r#"#!/bin/sh
case "$*" in
  *"/attempts/1/jobs?per_page=100"*)
    printf '%s\n' '[{"total_count":1,"jobs":[{"id":1,"name":"quint (specs)","conclusion":"failure"}]}]'
    ;;
  *"/issues?"*)
    printf '%s\n' '[[]]'
    ;;
esac
"#,
  );
  let missing_root = run_publish_cli(
    tmp.path(),
    &[
      ("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs"),
      ("RUN_ID", "1"),
      ("RUN_URL", "https://github.com/fraktor-io/fraktor-rs/actions/runs/1"),
      ("HEAD_SHA", &sha),
    ],
    &["--root", tmp.path().to_str().unwrap()],
  );
  assert_eq!(missing_root.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&missing_root.stderr).contains("scripts/ci_quint_parts.py"));
}

#[test]
fn flushes_stdout_urls_before_exiting_on_partial_failure() {
  let tmp = tempdir().unwrap();
  let script = r#"#!/bin/sh
case "$*" in
  *"/attempts/1/jobs?per_page=100"*)
    printf '%s\n' '[{"total_count":2,"jobs":[{"id":41,"name":"quint (fixtures)","conclusion":"failure"},{"id":42,"name":"quint (specs)","conclusion":"failure"}]}]'
    ;;
  *"repos/fraktor-io/fraktor-rs/issues?"*)
    printf '%s\n' '[[]]'
    ;;
  *"repos/fraktor-io/fraktor-rs/commits/"*)
    printf '%s\n' 'feat(quint): partial failure test (#2117)'
    ;;
  *"actions/workflows/ci.yml/runs"*)
    printf '%s\n' '{"workflow_runs":[]}'
    ;;
  "issue create "*"quint (fixtures)"*)
    printf '%s\n' 'https://github.com/fraktor-io/fraktor-rs/issues/1001'
    ;;
  "issue create "*"quint (specs)"*)
    printf 'simulated create failure\n' >&2
    exit 1
    ;;
  *)
    printf 'unexpected gh call: %s\n' "$*" >&2
    exit 1
    ;;
esac
"#;
  install_gh(tmp.path(), script);

  let sha = "b".repeat(40);
  let root = repo_root();
  let out = run_publish_cli(
    tmp.path(),
    &[
      ("GITHUB_REPOSITORY", "fraktor-io/fraktor-rs"),
      ("RUN_ID", "12346"),
      ("RUN_ATTEMPT", "1"),
      ("RUN_URL", "https://github.com/fraktor-io/fraktor-rs/actions/runs/12346"),
      ("HEAD_SHA", &sha),
    ],
    &["--root", root.to_str().unwrap()],
  );
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(
    stdout.contains("https://github.com/fraktor-io/fraktor-rs/issues/1001"),
    "buffered stdout URL was lost on partial failure; stdout:\n{stdout}\nstderr:\n{stderr}"
  );
  assert!(stderr.contains("quint-net publish completed with errors"), "stderr:\n{stderr}");
}
