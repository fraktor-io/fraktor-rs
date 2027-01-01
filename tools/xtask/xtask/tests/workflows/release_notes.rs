// SPDX-License-Identifier: Apache-2.0
//! `xtask release-notes` in a real Git repository (#3295).
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use tempfile::{tempdir, TempDir};

const VERSIONED: &str = "[workspace.package]\nversion = \"0.1.0\"\n";

fn git(root: &Path, args: &[&str]) {
  let identity = ["-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false"];
  let out = Command::new("git").current_dir(root).args(identity).args(args).output().unwrap();
  assert!(out.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&out.stderr));
}

fn commit(root: &Path, message: &str) {
  git(root, &["commit", "-q", "--allow-empty", "-m", message]);
}

fn repository(manifest: &str) -> TempDir {
  let root = tempdir().unwrap();
  git(root.path(), &["init", "-q", "-b", "main"]);
  fs::write(root.path().join("Cargo.toml"), manifest).unwrap();
  git(root.path(), &["add", "Cargo.toml"]);
  commit(root.path(), "feat: start");
  root
}

fn notes(root: &Path, args: &[&str]) -> (Output, Option<String>) {
  let dir = tempdir().unwrap();
  let file = dir.path().join("notes.md");
  let out = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .current_dir(root)
    .arg("release-notes")
    .args(args)
    .arg("--notes-file")
    .arg(&file)
    .output()
    .unwrap();
  (out, fs::read_to_string(file).ok())
}

fn nightly(root: &Path, at: &str) -> (String, Option<String>) {
  let (out, notes) = notes(root, &["nightly", "HEAD", "--at", at, "--scheduled"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  (String::from_utf8(out.stdout).unwrap(), notes)
}

#[test]
fn a_nightly_releases_each_commit_once_and_leaves_the_tree_alone() {
  let root = repository(VERSIONED);
  let root = root.path();
  let (tag, notes) = nightly(root, "2026122700");
  assert_eq!(tag, "v0.1.0-nightly.20261227-00\n");
  assert!(notes.unwrap().starts_with("Commits up to this release: 1.\n\n## Features\n\n- start ("));

  git(root, &["tag", tag.trim()]);
  assert_eq!(nightly(root, "2026122712"), (String::new(), None), "HEAD is the newest nightly");

  commit(root, "fix: one more");
  let (tag, notes) = nightly(root, "2026122712");
  assert_eq!(tag, "v0.1.0-nightly.20261227-12\n");
  let notes = notes.unwrap();
  assert!(
    notes.starts_with("Commits since `v0.1.0-nightly.20261227-00`: 1.\n\n## Bug Fixes\n\n- one more ("),
    "{notes}"
  );

  git(root, &["tag", "-a", "v0.1.0", "-m", "release"]);
  assert_eq!(nightly(root, "2026122812"), (String::new(), None), "HEAD is a milestone with an annotated tag");
  let status = Command::new("git").current_dir(root).args(["status", "--porcelain"]).output().unwrap();
  assert!(status.stdout.is_empty());
}

/// itf-cache-publish.yml puts a prerelease on this tag (#4112). It is no release of the workspace.
#[test]
fn the_tag_of_the_trace_cache_is_no_release() {
  let root = repository(VERSIONED);
  let root = root.path();
  git(root, &["tag", "v0.1.0-nightly.20261227-00"]);
  commit(root, "fix: one more");
  let before = nightly(root, "2026122712");
  assert_eq!(before.0, "v0.1.0-nightly.20261227-12\n");
  git(root, &["tag", "itf-cache-v1"]);
  assert_eq!(nightly(root, "2026122712"), before);
}

#[test]
fn a_milestone_covers_every_commit_since_the_previous_milestone() {
  let root = repository(VERSIONED);
  let root = root.path();
  git(root, &["tag", "v0.1.0"]);
  commit(root, "perf: faster");
  git(root, &["tag", "v0.1.0-nightly.20261227-00"]);
  commit(root, "refactor(actor)!: rename");
  git(root, &["tag", "v0.2.0"]);
  commit(root, "docs: after the release");

  let (out, text) = notes(root, &["milestone", "v0.2.0"]);
  assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  let text = text.unwrap();
  assert!(text.starts_with("Commits since `v0.1.0`: 2.\n\n## Breaking Changes\n\n- **actor:** rename ("), "{text}");
  assert!(text.contains("## Performance\n\n- faster ("), "{text}");

  let (_, first) = notes(root, &["milestone", "v0.1.0"]);
  assert!(first.unwrap().starts_with("Commits up to this release: 1.\n"));
}

/// `--topo-order` lists one side of a merge before the other, so a place in that list says nothing
/// about distance. The tag of the long side comes first in the list for one order of the parents.
#[test]
fn the_nearest_tag_of_a_merged_history_wins_over_a_farther_one_on_a_side_branch() {
  for (base, merged) in [("short", "long"), ("long", "short")] {
    let root = repository(VERSIONED);
    let root = root.path();
    git(root, &["branch", "short"]);
    git(root, &["checkout", "-q", "-b", "long"]);
    commit(root, "docs: tagged on the long side");
    git(root, &["tag", "v0.9.0"]);
    for n in 0..3 {
      commit(root, &format!("docs: long {n}"));
    }
    git(root, &["checkout", "-q", "short"]);
    commit(root, "fix: tagged on the short side");
    git(root, &["tag", "v0.1.0"]);
    git(root, &["checkout", "-q", base]);
    git(root, &["merge", "-q", "--no-ff", "-m", "merge", merged]);

    let (_, text) = nightly(root, "2026122700");
    let text = text.unwrap();
    assert!(text.starts_with("Commits since `v0.1.0`: 4.\n"), "{merged} merged into {base}: {text}");
  }
}

#[test]
fn refused_requests_name_the_reason_and_write_no_notes() {
  let root = repository(VERSIONED);
  let root = root.path();
  git(root, &["tag", "v0.1.0-nightly.20261227-00"]);
  commit(root, "fix: later");
  for (args, reason) in [
    (&["milestone", "v0.1.0-nightly.20261227-00"][..], "is not a milestone tag"),
    (&["milestone", "v9.9.9"][..], "git rev-list"),
    (&["nightly", "HEAD", "--at", "2026122705", "--scheduled"][..], "already exists on an earlier commit"),
    (&["nightly", "HEAD", "--at", "today"][..], "YYYYMMDDHH"),
    (&["nightly", "HEAD"][..], "usage: xtask release-notes"),
  ] {
    let (out, text) = notes(root, args);
    let errors = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success() && errors.contains(reason), "{args:?}: {errors}");
    assert!(out.stdout.is_empty() && text.is_none(), "{args:?}");
  }
}

#[test]
fn a_workspace_without_a_version_has_no_nightly() {
  let root = repository("[workspace.package]\nedition = \"2021\"\n");
  let (out, text) = notes(root.path(), &["nightly", "HEAD", "--at", "2026122700", "--scheduled"]);
  assert!(out.status.success() && out.stdout.is_empty() && text.is_none());
  assert!(String::from_utf8_lossy(&out.stderr).contains("::warning::No nightly release: Cargo.toml has no version"));
}

#[test]
fn a_workspace_at_version_0_0_0_has_no_nightly() {
  let root = repository("[workspace.package]\nversion = \"0.0.0\"\n");
  for args in
    [&["nightly", "HEAD", "--at", "2026122700", "--scheduled"][..], &["nightly", "HEAD", "--at", "2026122709"][..]]
  {
    let (out, text) = notes(root.path(), args);
    assert!(out.status.success() && out.stdout.is_empty() && text.is_none(), "{args:?}: {out:?}");
    assert_eq!(
      String::from_utf8_lossy(&out.stderr),
      "::warning::No nightly release: Cargo.toml [workspace.package] version is uninitialized (0.0.0)\n"
    );
  }
}

#[test]
fn every_other_workspace_version_has_a_nightly() {
  for version in ["0.0.1", "0.1.0", "1.0.0", "0.0.10", "10.0.0"] {
    let root = repository(&format!("[workspace.package]\nversion = \"{version}\"\n"));
    let (tag, text) = nightly(root.path(), "2026122700");
    assert_eq!(tag, format!("v{version}-nightly.20261227-00\n"));
    assert!(text.unwrap().starts_with("Commits up to this release: 1.\n"), "{version}");
  }
}
