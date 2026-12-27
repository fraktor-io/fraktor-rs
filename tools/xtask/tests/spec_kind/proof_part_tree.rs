// SPDX-License-Identifier: Apache-2.0
//! A repository on disk with the proof part of docs/design/spec-kind.md section 4.4, and what
//! `xtask qnt-spec-lint` and `xtask spec-kind` say about it.
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};

use super::repository::{create, run_cli, spec_kind, write, LIST};

pub(crate) const DOCUMENT: &str = include_str!("../../../../docs/design/spec-kind.md");
pub(crate) const RULES: &str = "crates/actor/kernel/specs/boundary/task_slot_boundary.qnt";
pub(crate) const PARENT: &str = "crates/actor/kernel/specs/impl/task_slot_impl.qnt";
pub(crate) const PART: &str = "crates/actor/kernel/specs/impl/task_slot_cancel_impl.qnt";
pub(crate) const OTHER: &str = "crates/actor/kernel/specs/impl/task_slot_other_impl.qnt";
pub(crate) const PARENT_ENTRY: &str = "quint-verify/task_slot_impl.json";
pub(crate) const PART_ENTRY: &str = "quint-verify/task_slot_cancel_impl.json";
pub(crate) const IMPORT: &str = "  import task_slot_impl as model from \"./task_slot_impl\"\n";

pub(crate) fn documented<'a>(document: &'a str, path: &str) -> &'a str {
  let (_, rest) = document.split_once(&format!("`{path}`:\n\n```quint\n")).unwrap_or_else(|| panic!("no {path}"));
  rest.split_once("```\n").unwrap().0
}

pub(crate) struct Tree {
  directory: TempDir,
  xtask:     fn() -> Command,
}

impl Tree {
  /// The example, for the `xtask` that this command starts.
  pub(crate) fn of(xtask: fn() -> Command) -> Self {
    let tree = Self { directory: tempdir().unwrap(), xtask };
    let root = tree.root();
    create(root, &[("fraktor-actor", "crates/actor/bundle"), ("fraktor-actor-kernel", "crates/actor/kernel")]);
    let baseline = "PEKKO_BASELINE_TAG=v2.0.0\nPEKKO_BASELINE_COMMIT=9fbd2283b1cf701c90a1223bf621942c191db61f\n";
    write(root, "tools/pekko-source/pekko-baseline.env", baseline);
    write(root, LIST, "");
    for path in [RULES, PARENT, PART] {
      write(root, path, documented(DOCUMENT, path));
    }
    write(root, PARENT_ENTRY, &entry(PARENT, "task_slot_impl").to_string());
    let mut part = entry(PART, "task_slot_cancel_impl");
    part["proof_part_of"] = json!(PARENT);
    write(root, PART_ENTRY, &part.to_string());
    tree
  }

  pub(crate) fn root(&self) -> &Path {
    self.directory.path()
  }

  /// Sets a field of a registration.
  pub(crate) fn set(&self, file: &str, field: &str, value: Value) {
    self.edit(file, |entry| entry[field] = value);
  }

  pub(crate) fn unset(&self, file: &str, field: &str) {
    self.edit(file, |entry| drop(entry.as_object_mut().unwrap().remove(field).unwrap()));
  }

  fn edit(&self, file: &str, change: impl FnOnce(&mut Value)) {
    let mut entry = serde_json::from_str(&fs::read_to_string(self.root().join(file)).unwrap()).unwrap();
    change(&mut entry);
    write(self.root(), file, &entry.to_string());
  }

  pub(crate) fn replace(&self, path: &str, from: &str, to: &str) {
    let text = fs::read_to_string(self.root().join(path)).unwrap();
    assert!(text.contains(from), "{path} has no {from:?}");
    write(self.root(), path, &text.replacen(from, to, 1));
  }

  pub(crate) fn remove(&self, path: &str) {
    fs::remove_file(self.root().join(path)).unwrap();
  }

  /// `xtask qnt-spec-lint <root>` as a developer starts it, also when the test itself runs in CI:
  /// the trees here have no commit to compare the ratchets with, and a run in CI needs one.
  pub(crate) fn qnt_spec_lint(&self) -> Output {
    let mut command = (self.xtask)();
    command.arg("qnt-spec-lint").arg(self.root());
    for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"] {
      command.env_remove(name);
    }
    command.output().unwrap()
  }

  /// `<rule>: <message>` of every error that `qnt-spec-lint` prints for the part.
  pub(crate) fn lint(&self) -> Vec<String> {
    let output = self.qnt_spec_lint();
    let stderr = String::from_utf8(output.stderr).unwrap();
    let errors: Vec<String> = stderr
      .lines()
      .filter(|line| line.starts_with(PART))
      .map(|line| line.split_once("error[qnt-spec-lint/").unwrap().1.replacen("]: ", ": ", 1))
      .collect();
    assert_eq!(output.status.code(), Some(i32::from(stderr.contains(": error["))), "{stderr}");
    errors
  }

  /// `<code>: <detail>` of every error that `spec-kind` prints for the part.
  pub(crate) fn kind(&self) -> Vec<String> {
    let output = run_cli(self.root());
    let stderr = String::from_utf8(output.stderr).unwrap();
    let errors: Vec<&str> = stderr.lines().filter(|line| line.starts_with('[')).collect();
    assert_eq!(output.status.code(), Some(i32::from(!errors.is_empty())), "{stderr}");
    let of_part = |line: &&str| Some(line.strip_prefix('[')?.replacen(&format!("] {PART}: "), ": ", 1));
    errors.iter().filter(|line| line.contains(&format!("] {PART}: "))).filter_map(of_part).collect()
  }

  /// What `spec-kind --proof-part` prints for the part, or its `<code>: <detail>`.
  pub(crate) fn verdict(&self) -> Result<String, String> {
    let output = spec_kind(self.root()).arg("--proof-part").arg(PART).output().unwrap();
    let (stdout, stderr) = (String::from_utf8(output.stdout).unwrap(), String::from_utf8(output.stderr).unwrap());
    if output.status.success() {
      return Ok(stdout.trim().to_owned());
    }
    assert_eq!((output.status.code(), stdout.as_str()), (Some(1), ""), "{stderr}");
    let error = stderr.lines().find_map(|line| line.split_once(&format!("[PROOF_PART] {PART}: ")));
    Err(error.unwrap_or_else(|| panic!("{stderr}")).1.to_owned())
  }
}

pub(crate) fn entry(spec: &str, main: &str) -> Value {
  json!({"spec": spec, "main": main, "invariant": "invariant", "max_steps": 1, "full_max_steps": 1})
}
