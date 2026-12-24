// SPDX-License-Identifier: Apache-2.0
//! Repositories on disk with the files that `xtask spec-kind` reads.
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use workflow_verify::xtask_cli;

pub(crate) const LIST: &str = "docs/verification/spec-separation.lock";

pub(crate) fn write(root: &Path, path: &str, body: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, body).unwrap();
}

pub(crate) fn manifest(name: &str) -> String {
  format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n")
}

/// A Cargo workspace with these `(name, directory)` members, a tool `demo-tool` in a workspace of
/// its own, as the real tools are, and the directories the command reads. A git repository on
/// `main` without a commit.
pub(crate) fn create(root: &Path, members: &[(&str, &str)]) {
  for (name, directory) in members {
    write(root, &format!("{directory}/Cargo.toml"), &manifest(name));
    write(root, &format!("{directory}/src/lib.rs"), "");
  }
  write(root, "tools/demo-tool/Cargo.toml", &(manifest("demo-tool") + "\n[workspace]\n"));
  write(root, "tools/demo-tool/src/lib.rs", "");
  let listed: Vec<String> = members.iter().map(|(_, directory)| format!("\"{directory}\"")).collect();
  write(root, "Cargo.toml", &format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", listed.join(", ")));
  for directory in ["mbt-replays", "quint-verify", "docs/pekko-differences"] {
    fs::create_dir_all(root.join(directory)).unwrap();
  }
  git(root, &["init", "-q", "-b", "main"]);
}

pub(crate) fn git(root: &Path, args: &[&str]) {
  let output = Command::new("git")
    .arg("-C")
    .arg(root)
    .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
    .args(args)
    .env_remove("GIT_DIR")
    .env_remove("GIT_WORK_TREE")
    .env_remove("GIT_INDEX_FILE")
    .output()
    .unwrap();
  assert!(output.status.success(), "git {args:?} failed: {}", String::from_utf8_lossy(&output.stderr));
}

/// `xtask spec-kind <root>` as a developer starts it, also when the test itself runs in CI.
pub(crate) fn spec_kind(root: &Path) -> Command {
  let mut command = xtask_cli();
  command.arg("spec-kind").arg(root);
  for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"] {
    command.env_remove(name);
  }
  command
}

pub(crate) fn run_cli(root: &Path) -> Output {
  spec_kind(root).output().unwrap()
}
