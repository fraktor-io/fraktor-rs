// SPDX-License-Identifier: Apache-2.0
//! Parity between the local documentation-only rule and the CI `docs-only` classification (#1656).
//!
//! The local Rust selector reads `xtask_domain::selection::docs_path`; the CI selector in
//! `scripts/select_pr_ci_jobs.py` decides `docs_only` with its own Python rule. The two
//! must agree on every path of the repository, so a path that one calls documentation and
//! the other does not cannot silently drift apart.
use std::{collections::BTreeMap, env, fs, path::Path, process::Command};

use xtask_domain::selection::{docs_path, select, Change};

/// Asks `scripts/select_pr_ci_jobs.py` whether each tracked path is documentation, through
/// its public `docs_only` classification: a one-path list is documentation-only exactly
/// when that path is documentation.
fn python_rule(root: &Path, paths: &[String]) -> BTreeMap<String, bool> {
  let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
paths = json.loads(sys.stdin.read())
print(json.dumps({path: jobs.docs_only("pull_request", [path]) for path in paths}))
"#;
  let mut child = Command::new("python3")
    .current_dir(root)
    .args(["-c", script])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .expect("spawn python3");
  use std::io::Write;
  let payload = serde_json::to_string(paths).unwrap();
  // Write and close stdin before waiting, so Python's `read()` sees EOF.
  child.stdin.take().unwrap().write_all(payload.as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "select_pr_ci_jobs helper failed: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

fn tracked_paths(root: &Path) -> Vec<String> {
  let output = Command::new("git").args(["-C"]).arg(root).args(["ls-files", "-z"]).output().unwrap();
  assert!(output.status.success());
  let text = String::from_utf8(output.stdout).unwrap();
  text.split('\0').filter(|path| !path.is_empty()).map(str::to_owned).collect()
}

#[test]
fn the_local_documentation_rule_agrees_with_the_ci_rule_on_every_tracked_path() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let paths = tracked_paths(root);
  assert!(!paths.is_empty(), "no tracked paths under {}", root.display());
  let ci = python_rule(root, &paths);
  let mut disagreements = Vec::new();
  for path in &paths {
    let local = docs_path(path);
    let remote = ci.get(path).copied().unwrap_or(false);
    if local != remote {
      disagreements.push((path.clone(), local, remote));
    }
  }
  assert!(
    disagreements.is_empty(),
    "docs_path and select_pr_ci_jobs disagree on {} path(s), for example {:?}",
    disagreements.len(),
    &disagreements[..disagreements.len().min(10)]
  );
}

#[test]
fn the_paths_of_the_acceptance_examples_are_classified_as_documentation() {
  for path in ["README.md", "examples/README.md", "examples/README.ja.md", "website/package.json"] {
    assert!(docs_path(path), "{path} must be documentation for both selectors");
  }
  for path in ["crates/fraktor-actor/src/lib.rs", "examples/examples/smoke_hello.rs", "Cargo.toml"] {
    assert!(!docs_path(path), "{path} must not be documentation");
  }
}

fn python_heavy_jobs(root: &Path, paths: &[String]) -> Vec<String> {
  let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
paths = json.loads(sys.stdin.read())
selected = jobs.select_pr_ci_jobs("pull_request", paths)
print(json.dumps(sorted(job for job, run in selected.items() if run)))
"#;
  let mut child = Command::new("python3")
    .current_dir(root)
    .args(["-c", script])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .expect("spawn python3");
  use std::io::Write;
  child.stdin.take().unwrap().write_all(serde_json::to_string(paths).unwrap().as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "select_pr_ci_jobs helper failed: {}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

fn xtask_heavy_jobs(paths: &[String]) -> Vec<String> {
  let changes: Vec<Change<'_>> = paths
    .iter()
    .map(|path| Change {
      path: path.as_str(),
      blob: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
      regular: true,
      added: true,
      before: "0000000000000000000000000000000000000000",
    })
    .collect();
  let plan = select(&changes).expect("select plan");
  let mut heavy: Vec<String> =
    plan.required.into_iter().filter_map(|job| job.strip_prefix("heavy/").map(str::to_owned)).collect();
  heavy.sort();
  heavy
}

#[test]
fn config_crate_selection_parity_between_python_and_xtask() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_fast_gates_parity_cases.json").is_file())
    .expect("repository root");
  let payload: serde_json::Value =
    serde_json::from_str(&fs::read_to_string(root.join("scripts/select_fast_gates_parity_cases.json")).unwrap())
      .unwrap();
  let config_case = payload["cases"]
    .as_array()
    .unwrap()
    .iter()
    .find(|case| case["head"].as_str() == Some("config-ci-route-head"))
    .expect("config-ci-route-head parity case in scripts/select_fast_gates_parity_cases.json");
  let paths: Vec<String> =
    config_case["paths"].as_array().unwrap().iter().map(|p| p.as_str().unwrap().to_owned()).collect();
  assert!(!paths.is_empty());

  assert_eq!(python_heavy_jobs(root, &paths), Vec::<String>::new());
  assert_eq!(xtask_heavy_jobs(&paths), Vec::<String>::new());
  for path in &paths {
    let single = vec![path.clone()];
    assert_eq!(python_heavy_jobs(root, &single), xtask_heavy_jobs(&single), "parity mismatch on {path}");
  }

  let unknown = vec!["crates/fraktor-configfoo/src/lib.rs".to_owned()];
  let py_unknown = python_heavy_jobs(root, &unknown);
  let xtask_unknown = xtask_heavy_jobs(&unknown);
  assert_eq!(py_unknown.len(), 6);
  assert_eq!(py_unknown, xtask_unknown);
}

#[test]
fn check_tools_selection_parity_between_python_and_domain_on_every_tracked_path() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let paths = tracked_paths(root);
  assert!(!paths.is_empty());

  let script = r#"
import json, sys
sys.path.insert(0, "scripts")
import select_pr_ci_jobs as jobs
paths = json.loads(sys.stdin.read())
print(json.dumps({path: jobs.is_product_code_path(path) for path in paths}))
"#;
  let mut child = Command::new("python3")
    .current_dir(root)
    .args(["-c", script])
    .stdin(std::process::Stdio::piped())
    .stdout(std::process::Stdio::piped())
    .stderr(std::process::Stdio::piped())
    .spawn()
    .expect("spawn python3");
  use std::io::Write;
  child.stdin.take().unwrap().write_all(serde_json::to_string(&paths).unwrap().as_bytes()).unwrap();
  let output = child.wait_with_output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let py_map: BTreeMap<String, bool> = serde_json::from_slice(&output.stdout).unwrap();

  let mut mismatches = Vec::new();
  for path in &paths {
    let rust_is_product = !tools_check_domain::path_requires_check_tools(tools_check_domain::classify_path(path));
    let py_is_product = py_map.get(path).copied().unwrap_or(false);
    if rust_is_product != py_is_product {
      mismatches.push((path.clone(), rust_is_product, py_is_product));
    }
  }
  assert!(
    mismatches.is_empty(),
    "tools_check_domain and select_pr_ci_jobs disagree on {} path(s): {:?}",
    mismatches.len(),
    &mismatches[..mismatches.len().min(10)]
  );
}
