// SPDX-License-Identifier: Apache-2.0
//! Real-path replay of `tools/xtask/specs/scope_select.qnt` (#1656).
//!
//! Every trace state names the two facts the selector reads from the changed paths, and
//! each state is replayed twice: through `selection_scope_domain::verdict` and through
//! `xtask scope-select` on a real Git tree with that change. The positive trace compares
//! both with the spec. The negative traces are the spec's mutants, and each replay names
//! the step, the field and the two verdicts that diverged.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use selection_scope_domain::{verdict, Change};
use serde_json::Value;

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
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
      .expect("built xtask CLI")
  })
}

fn run_cli(root: &Path) -> Output {
  Command::new(xtask()).args(["scope-select", "--root"]).arg(root).output().unwrap()
}

fn git(root: &Path, args: &[&str]) {
  let status = Command::new("git").args(args).current_dir(root).status().unwrap();
  assert!(status.success(), "git {args:?}");
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

fn facts(state: &Value) -> Change {
  Change { changed: state["changed"].as_bool().unwrap(), docs: state["docs"].as_bool().unwrap() }
}

/// The documentation rule `scripts/select_pr_ci_jobs.py` applies to one path, restated
/// here so the replay fails when the two rules drift apart.
fn docs_rule(path: &str) -> bool {
  if path == "ledger/nodes.yaml" {
    return true;
  }
  if path.starts_with("website/") || path.starts_with("tools/doc-semantic-verify/") {
    return !path.ends_with(".qnt");
  }
  if path.starts_with(".github/") {
    if path.starts_with(".github/actions/") || path.starts_with(".github/tests/") {
      return false;
    }
    return path == ".github/CODEOWNERS"
      || path.ends_with(".md")
      || (path.starts_with(".github/ISSUE_TEMPLATE/") && (path.ends_with(".yaml") || path.ends_with(".yml")));
  }
  (path.ends_with(".md") || path.ends_with(".png"))
    && !path.starts_with("crates/")
    && !(path.starts_with("tools/") && (path.contains("/src/") || path.contains("/tests/")))
}

/// Builds a Git repository whose change has the state's facts and returns the CLI verdict.
///
/// `changed` is whether the change names any path. `docs` is whether every named path is
/// documentation: a documentation-only state names `examples/README.md`, an image, and the ledger
/// data, a state with a non-documentation path names `crates/actor/bundle/src/lib.rs` as well.
fn observe(change: Change, root: &Path) -> String {
  git(root, &["init", "-q", "-b", "main"]);
  write(root, "examples/README.md", "# Examples\n");
  write(root, "README.md", "# Project\n");
  write(root, "crates/actor/bundle/src/lib.rs", "pub fn base() {}\n");
  git(root, &["add", "-A"]);
  git(root, &["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "commit", "-qm", "base"]);
  git(root, &["update-ref", "refs/remotes/origin/main", "HEAD"]);
  if change.changed {
    write(root, "examples/README.md", "# Examples\n\nSee the guide.\n");
    write(root, "docs/assets/logo.png", "image");
    write(root, "ledger/nodes.yaml", "nodes: []\n");
    if !change.docs {
      write(root, "crates/actor/bundle/src/lib.rs", "pub fn base() {}\npub fn added() {}\n");
    }
  }
  let output = run_cli(root);
  let stdout = String::from_utf8(output.stdout).unwrap();
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(0), "scope-select: {stderr}");
  stdout.trim().to_owned()
}

/// Checks that the real documentation rule agrees with the facts the trace names, before
/// the CLI answer is compared. A change with paths either names only documentation paths
/// or names one non-documentation path; an empty change names none.
fn consistent(change: Change) -> bool {
  let docs = ["examples/README.md", "README.md", "docs/assets/logo.png", "ledger/nodes.yaml"];
  let rust = "crates/actor/bundle/src/lib.rs";
  if !change.changed {
    return true;
  }
  if change.docs {
    docs.iter().all(|path| docs_rule(path))
  } else {
    std::iter::once(rust).all(|path| !docs_rule(path))
  }
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   String,
  expected: String,
  actual:   String,
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint scope trace");
  let states = trace["verdictsTest"].as_array().unwrap();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let expected = state["result"].as_str().unwrap();
    let change = facts(&state["current"]);
    assert!(consistent(change), "step {step} ({action}): the rules disagree with the trace facts");
    let domain = verdict(change).code();
    if domain != expected {
      return Err(Divergence { step, action: action.into(), expected: expected.into(), actual: domain.into() });
    }
    let root = tempfile::tempdir().unwrap();
    let actual = observe(change, root.path());
    if actual != expected {
      return Err(Divergence { step, action: action.into(), expected: expected.into(), actual });
    }
  }
  Ok(())
}

#[test]
fn replays_scope_select_trace() {
  assert_eq!(replay(include_str!("data/scope_select_traces.json")), Ok(()));
}

#[test]
fn docs_ignored_diverges() {
  assert_eq!(
    replay(include_str!("data/scope_select_docs_ignored_traces.json")),
    Err(Divergence { step: 0, action: "init".into(), expected: "regular".into(), actual: "docs-only".into() })
  );
}

#[test]
fn rust_ignored_diverges() {
  assert_eq!(
    replay(include_str!("data/scope_select_rust_ignored_traces.json")),
    Err(Divergence { step: 1, action: "step".into(), expected: "docs-only".into(), actual: "regular".into() })
  );
}

#[test]
fn empty_as_docs_diverges() {
  assert_eq!(
    replay(include_str!("data/scope_select_empty_as_docs_traces.json")),
    Err(Divergence { step: 4, action: "step".into(), expected: "docs-only".into(), actual: "regular".into() })
  );
}
