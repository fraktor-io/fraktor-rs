// SPDX-License-Identifier: Apache-2.0
use std::{
  io::Write,
  path::PathBuf,
  process::{Command, Stdio},
};

use serde_json::json;

fn xtask_classify(title: &str, body: &str, issue_type: Option<&str>, existing_labels: &[&str]) -> Vec<String> {
  let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let config = root.join(".github/labeler.yml");
  let mut child = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["issue-labeler", "classify", "--config"])
    .arg(&config)
    .arg("--stdin-json")
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .expect("spawn xtask");
  let payload = serde_json::to_vec(&json!({
    "title": title,
    "body": body,
    "issue_type": issue_type,
    "existing_labels": existing_labels,
  }))
  .unwrap();
  child.stdin.take().unwrap().write_all(&payload).unwrap();
  let output = child.wait_with_output().expect("wait xtask");
  assert!(output.status.success(), "xtask failed: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).expect("parse JSON labels")
}

#[test]
fn cli_classify_matches_real_labeler_yml() {
  assert_eq!(
    xtask_classify(
      "Investigate release path",
      "Check `tools/xtask/specs/boundary/release_path_boundary.qnt` and `crates/remote/bundle/README.md`.",
      Some("Bug"),
      &[],
    ),
    vec!["area:formal-verification", "area:release", "area:remote", "bug", "ci", "documentation"]
  );
  assert_eq!(xtask_classify("Ambiguous actor question", "No paths here.", None, &[]), Vec::<String>::new());
  assert_eq!(
    xtask_classify("fix(xtask): harden checker against theoretical edge cases", "", None, &["enhancement"]),
    vec!["ci", "enhancement"]
  );
}
