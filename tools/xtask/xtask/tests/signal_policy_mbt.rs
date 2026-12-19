// SPDX-License-Identifier: Apache-2.0
use pr_signal_yaml::validate;
use serde_json::Value;
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  sync::OnceLock,
};

// The CI workflow replay package and xtask both run this test.
fn scan(root: &Path) -> Output {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "signal-policy", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  });
  Command::new(binary).current_dir(root).output().unwrap()
}

#[test]
fn repository_signals() {
  let repo =
    Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().find(|dir| dir.join(".github/workflows").is_dir()).unwrap();
  let output = scan(repo);
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
}

fn replay(bypass: bool) -> Result<(), usize> {
  let trace: Value = serde_json::from_str(include_str!("data/signal_policy.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 9);
  for (i, state) in states.iter().enumerate() {
    let (stem, trigger) = match state["signal"].as_str().unwrap() {
      | "review" => ("pr-review-signal", "{pull_request_review: {}}"),
      | "agent" => ("pr-example-signal", "pull_request"),
      | "renamed" => ("renamed", "[pull_request_review_comment]"),
      | other => panic!("unknown signal {other}"),
    };
    let cancel = state["cancel"].as_bool().unwrap();
    let isolated = state["isolated"].as_bool().unwrap();
    let suffix = if isolated || bypass { "-${{ github.run_id }}" } else { "" };
    let yaml = format!(
      r#"on: {trigger}
concurrency:
  group: {stem}-${{{{ github.event.pull_request.number }}}}{suffix}
  cancel-in-progress: {cancel}
jobs:
  signal:
    runs-on: ubuntu-latest
    steps:
      - run: echo signal
"#
    );
    let parsed = validate(stem, yaml.as_bytes()).is_ok();
    let root = env::temp_dir().join(format!("signal-{}-{bypass}-{i}", id()));
    let workflows = root.join(".github/workflows");
    fs::create_dir(&root).unwrap();
    fs::create_dir_all(&workflows).unwrap();
    fs::write(workflows.join(format!("{stem}.yml")), yaml).unwrap();
    let output = scan(&root);
    fs::remove_dir_all(root).unwrap();
    assert!(matches!(output.status.code(), Some(0 | 1)));
    if !output.status.success() {
      let error = String::from_utf8_lossy(&output.stderr);
      assert!(
        error.contains(stem) && error.contains(if cancel { "cancel-in-progress" } else { "github.run_id" }),
        "{error}"
      );
    }
    let accepted = output.status.success();
    assert_eq!(accepted, parsed, "CLI and YAML policy disagree at state {i}");
    if accepted != state["accepted"].as_bool().unwrap() {
      return Err(i);
    }
  }
  Ok(())
}

#[test]
fn signal_policy() {
  assert_eq!(replay(false), Ok(()));
}

#[test]
fn rejects_shared_group_bypass() {
  assert_eq!(replay(true), Err(2));
}
