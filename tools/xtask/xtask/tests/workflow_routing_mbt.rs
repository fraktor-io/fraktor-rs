// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::Value;

// The CI workflow replay package and xtask both run this test.
fn xtask(root: &Path, args: &[String]) -> Output {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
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
  Command::new(binary).args(args).current_dir(root).output().unwrap()
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: String,
  actual:   String,
}

const FIELDS: [&str; 7] = ["event", "draft", "origin", "phase", "dispatch", "os", "job"];

fn replay() -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/workflow_routing.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 117);
  for (step, state) in states.iter().enumerate() {
    let mut args = vec!["workflow-route".to_owned()];
    args.extend(FIELDS.iter().map(|field| format!("{field}={}", state["current"][*field].as_str().unwrap())));
    let output = xtask(Path::new("."), &args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let actual = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    let expected = state["runner"].as_str().unwrap();
    if actual != expected {
      let action = if step == 0 { "init" } else { "step" };
      return Err(Divergence { step, action, field: "runner", expected: expected.to_owned(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_workflow_routing_trace() {
  assert_eq!(replay(), Ok(()));
}

/// Runs `check-workflows` on a copy of the repository's workflows in which `edit` rewrote the
/// `runs-on` of `job` in `file`, and returns its exit code and first line.
fn reject(file: &str, job: &str, edit: impl Fn(&str) -> String) -> (Option<i32>, String) {
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  let repo = manifest.ancestors().find(|dir| dir.join(".github/workflows").is_dir()).unwrap();
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let path = entry.unwrap().path();
    if path.is_file() {
      fs::copy(&path, workflows.join(path.file_name().unwrap())).unwrap();
    }
  }
  symlink(repo.join("scripts"), root.path().join("scripts")).unwrap();
  let baseline = xtask(root.path(), &["check-workflows".to_owned()]);
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let path = workflows.join(file);
  let text = fs::read_to_string(&path).unwrap();
  let marker = format!("\n  {job}:\n");
  let (before, after) = text.split_once(&marker).unwrap();
  let start = after.find("    runs-on: ").unwrap();
  let end = start + after[start..].find("\n    timeout-minutes:").unwrap();
  let changed = edit(&after[start..end]);
  assert_ne!(changed, after[start..end], "{file}: {job}");
  fs::write(&path, format!("{before}{marker}{}{changed}{}", &after[..start], &after[end..])).unwrap();
  let output = xtask(root.path(), &["check-workflows".to_owned()]);
  (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next().unwrap_or("").to_owned())
}

#[test]
fn rejects_a_fork_routed_to_the_pool() {
  let fork_guard = "\n        && github.event.pull_request.head.repo.full_name == github.repository";
  assert_eq!(
    reject("ci.yml", "fast-gates", |runs_on| runs_on.replacen(fork_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job fast-gates runs-on is not the fast-gates route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

#[test]
fn rejects_a_draft_heavy_job_routed_to_the_pool() {
  let draft_guard = "\n        && !github.event.pull_request.draft";
  assert_eq!(
    reject("ci.yml", "check-tests", |runs_on| runs_on.replacen(draft_guard, "", 1)),
    (
      Some(1),
      "ci.yml: job check-tests runs-on is not the heavy route of the workflow routing table (#1319)".to_owned()
    ),
  );
}

#[test]
fn rejects_a_required_gate_moved_back_to_hosted() {
  assert_eq!(
    reject("lean-verify.yml", "gate", |_| "    runs-on: ubuntu-latest".to_owned()),
    (
      Some(1),
      "lean-verify.yml: job gate runs-on is not the gate route of the workflow routing table (#1319)".to_owned()
    ),
  );
}
