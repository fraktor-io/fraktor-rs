// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! `xtask merge-group-split` and one shard of `merge-group-tests` in a small workspace (#2177). The
//! unit graphs come from the real Cargo. A `cargo` in front of it writes down each call, answers
//! the ones that would compile, and can lose a test name from the graph.

use std::{
  env, fs,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::{Command, Output},
};

use workflow_verify::xtask_cli;

#[path = "merge_group_split/workspace.rs"]
mod workspace;

const CARGO: &str = r#"#!/bin/bash
echo "${RUSTC_BOOTSTRAP-unset} $*" >> "$RECORD"
case "$*" in
  *--unit-graph*)
    if [ -n "${LOSE:-}" ]; then
      args=()
      for arg in "$@"; do
        if [ "$arg" = "$LOSE" ]; then unset 'args[${#args[@]}-1]'; else args+=("$arg"); fi
      done
      set -- "${args[@]}"
    fi
    exec "$REAL_CARGO" "$@" ;;
  "nextest list"*) cat "$LISTED" ;;
esac
"#;

fn suite(package: &str, kind: &str, name: &str) -> String {
  format!(
    r#""{package}::{name}": {{"package-name": "{package}", "kind": "{kind}", "binary-name": "{name}", "status": "listed"}}"#
  )
}

fn first_shard() -> Vec<String> {
  vec![suite("plain", "lib", "plain"), suite("wide", "lib", "wide"), suite("wide", "test", "c_first")]
}

fn second_shard() -> Vec<String> {
  vec![
    suite("held", "test", "a_only"),
    suite("held", "test", "integration"),
    suite("plain", "test", "b_first"),
    suite("plain", "test", "integration"),
  ]
}

struct Observed {
  output: Output,
  stderr: String,
  calls:  Vec<String>,
}

impl Observed {
  fn stdout(&self) -> String {
    String::from_utf8(self.output.stdout.clone()).unwrap()
  }

  fn builds(&self) -> Vec<&str> {
    self.calls.iter().map(String::as_str).filter(|call| !call.contains("--unit-graph")).collect()
  }
}

fn observe(root: &Path, args: &[&str], listed: &[String], lose: Option<&str>) -> Observed {
  let bin = tempfile::tempdir().unwrap();
  let cargo = bin.path().join("cargo");
  fs::write(&cargo, CARGO).unwrap();
  fs::set_permissions(&cargo, fs::Permissions::from_mode(0o755)).unwrap();
  let record = bin.path().join("calls");
  let list = bin.path().join("list.json");
  fs::write(&list, format!(r#"{{"test-count": 9, "rust-suites": {{{}}}}}"#, listed.join(","))).unwrap();
  let search = env::join_paths(
    [bin.path().to_path_buf()].into_iter().chain(env::split_paths(&env::var_os("PATH").unwrap_or_default())),
  );
  let mut command: Command = xtask_cli();
  command
    .current_dir(root)
    .args(args)
    .env("PATH", search.unwrap())
    .env("REAL_CARGO", env!("CARGO"))
    .env("RECORD", &record)
    .env("LISTED", &list)
    .env("CARGO_NET_OFFLINE", "true")
    .env_remove("RUSTC_BOOTSTRAP");
  if let Some(name) = lose {
    command.env("LOSE", name);
  }
  let output = command.output().unwrap();
  let stderr = String::from_utf8(output.stderr.clone()).unwrap();
  let calls = fs::read_to_string(&record).unwrap_or_default().lines().map(str::to_owned).collect();
  Observed { output, stderr, calls }
}

fn shard(part: &'static str, mode: &'static str, packages: &'static str) -> [&'static str; 7] {
  ["check-run", "--merge-group-shard", part, "--scope-mode", mode, "--packages", packages]
}

#[test]
fn the_check_asks_cargo_five_times_and_builds_nothing() {
  let root = workspace::workspace();
  let seen = observe(root.path(), &["merge-group-split"], &[], None);
  assert!(seen.output.status.success(), "{}", seen.stderr);
  assert!(seen.stdout().starts_with("merge-group-split: Complete: "), "{}", seen.stdout());
  assert_eq!(seen.builds(), [""; 0]);
  assert_eq!(seen.calls.len(), 5, "{:?}", seen.calls);
  assert!(seen.calls.iter().all(|call| call.starts_with("1 ")), "{:?}", seen.calls);
  assert!(!root.path().join("target").exists());
}

#[test]
fn shard_one_builds_the_libraries_and_examples_and_runs_its_half_and_the_feature_tests() {
  let root = workspace::workspace();
  let seen = observe(root.path(), &shard("1/2", "full", ""), &first_shard(), None);
  assert!(seen.output.status.success(), "{}", seen.stderr);
  assert!(seen.stdout().ends_with("merge-group shard 1/2: 3 test executables, 9 tests\n"), "{}", seen.stdout());
  let selection = "--workspace --exclude held --lib --test c_first";
  let builds = seen.builds();
  assert_eq!(builds[..3], [
    "unset build --workspace --lib --examples --profile test --locked".to_owned(),
    format!("unset nextest list --locked {selection} --message-format json"),
    format!("unset nextest run --locked {selection} --fail-fast --retries 0 --no-tests=pass"),
  ]);
  assert!(builds[3].starts_with("unset test --locked -p fraktor-actor --features tokio "), "{}", builds[3]);
  assert!(builds[4].contains(" --features tracing --lib "), "{}", builds[4]);
  assert_eq!(builds.len(), 5);
}

#[test]
fn shard_two_narrows_what_runs_and_not_what_it_builds() {
  let root = workspace::workspace();
  let seen = observe(root.path(), &shard("2/2", "selected", "held,wide"), &second_shard(), None);
  assert!(seen.output.status.success(), "{}", seen.stderr);
  let selection = "--workspace --test a_only --test b_first --test integration";
  assert_eq!(seen.builds(), [
    format!("unset nextest list --locked {selection} --message-format json"),
    format!(
      "unset nextest run --locked {selection} --fail-fast --retries 0 --no-tests=pass -E package(held) | package(wide)"
    ),
  ]);
}

#[test]
fn a_split_that_loses_a_test_fails_both_shards_and_builds_nothing() {
  let root = workspace::workspace();
  for part in ["1/2", "2/2"] {
    let seen = observe(root.path(), &shard(part, "full", ""), &first_shard(), Some("c_first"));
    assert_eq!(seen.output.status.code(), Some(1), "{}", seen.stderr);
    assert!(seen.stderr.contains("merge-group-split: Missing: "), "{}", seen.stderr);
    assert!(seen.stderr.contains("missing: wide c_first (test, test)"), "{}", seen.stderr);
    assert_eq!(seen.builds(), [""; 0], "shard {part} must not fall back to another way of running");
  }
}

#[test]
fn a_shard_stops_when_nextest_lists_other_executables() {
  let root = workspace::workspace();
  let seen = observe(root.path(), &shard("2/2", "full", ""), &second_shard()[1..], None);
  assert_eq!(seen.output.status.code(), Some(1), "{}", seen.stderr);
  assert!(seen.stderr.contains("not listed by nextest: held a_only (test)"), "{}", seen.stderr);
  assert!(!seen.calls.iter().any(|call| call.contains("nextest run")), "{:?}", seen.calls);
}
