// SPDX-License-Identifier: Apache-2.0
//! The small workspace as a git repository, because shard evidence names the commit it is of.

use std::{path::Path, process::Command};

pub fn commit(root: &Path, message: &str) {
  for args in [&["init", "-q"][..], &["add", "Cargo.toml"], &["commit", "-q", "--allow-empty", "-m", message]] {
    let status = Command::new("git")
      .current_dir(root)
      .env("GIT_CONFIG_GLOBAL", "/dev/null")
      .env("GIT_CONFIG_NOSYSTEM", "1")
      .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
      .args(args)
      .status()
      .unwrap();
    assert!(status.success(), "git {args:?}");
  }
}
