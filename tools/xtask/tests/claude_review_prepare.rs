// SPDX-License-Identifier: Apache-2.0
// `xtask claude-review prepare` runs in the pull request checkout before any step that holds a
// key. A pull request controls that tree, including symlinks, so the command must neither write
// through a symlink nor leave one for the model's file tools to follow out of the checkout.
#[cfg(unix)]
use std::os::unix::fs::{symlink, PermissionsExt};
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::id,
  sync::atomic::{AtomicUsize, Ordering},
};
use workflow_verify::xtask_cli;

const DIFF: &str = "diff --git a/crates/x.rs b/crates/x.rs\n";

fn scratch() -> PathBuf {
  static RUNS: AtomicUsize = AtomicUsize::new(0);
  let dir = env::temp_dir().join(format!("claude-review-prepare-{}-{}", id(), RUNS.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&dir).unwrap();
  dir
}

/// A stub `gh` that prints the diff, or fails when `$MOCK/fail` exists.
fn stub(dir: &Path) -> PathBuf {
  let bin = dir.join("bin");
  fs::create_dir(&bin).unwrap();
  let script = format!(
    "#!/bin/sh\n[ -e \"$MOCK/fail\" ] && exit 1\n[ \"$*\" = 'api -H Accept: application/vnd.github.diff repos/org/project/compare/{BASE}...{SHA}' ] || exit 2\nprintf '%s' '{DIFF}'\n",
    BASE = "b".repeat(40),
    SHA = "a".repeat(40),
  );
  fs::write(bin.join("gh"), script).unwrap();
  #[cfg(unix)]
  fs::set_permissions(bin.join("gh"), fs::Permissions::from_mode(0o755)).unwrap();
  bin
}

fn prepare(checkout: &Path, dir: &Path) -> (bool, String, String) {
  let out = xtask_cli()
    .args(["claude-review", "prepare"])
    .current_dir(checkout)
    .env_clear()
    .env("PATH", format!("{}:/usr/bin:/bin", dir.join("bin").display()))
    .env("MOCK", dir)
    .env("GITHUB_REPOSITORY", "org/project")
    .env("BASE", "b".repeat(40))
    .env("SHA", "a".repeat(40))
    .output()
    .unwrap();
  (out.status.success(), String::from_utf8_lossy(&out.stdout).into_owned(), String::from_utf8_lossy(&out.stderr).into_owned())
}

fn symlinks_outside_git(root: &Path) -> Vec<PathBuf> {
  let mut found = vec![];
  for entry in fs::read_dir(root).unwrap() {
    let path = entry.unwrap().path();
    if path.file_name().is_some_and(|name| name == ".git") {
      continue;
    }
    let meta = fs::symlink_metadata(&path).unwrap();
    if meta.file_type().is_symlink() {
      found.push(path);
    } else if meta.is_dir() {
      found.extend(symlinks_outside_git(&path));
    }
  }
  found
}

#[cfg(unix)]
#[test]
fn prepare_removes_every_symlink_and_writes_the_diff_inside_the_checkout() {
  let dir = scratch();
  stub(&dir);
  let outside = dir.join("outside");
  fs::create_dir(&outside).unwrap();
  fs::write(outside.join("target"), "precious").unwrap();
  fs::write(outside.join("environ"), "ANTHROPIC_API_KEY=sk-ant-secret").unwrap();
  let checkout = dir.join("checkout");
  fs::create_dir_all(checkout.join(".git")).unwrap();
  fs::create_dir_all(checkout.join("crates/deep")).unwrap();
  fs::write(checkout.join("crates/x.rs"), "fn main() {}").unwrap();
  // The pull request tracks the diff's name as a symlink out of the checkout.
  symlink(outside.join("target"), checkout.join("claude-review.diff")).unwrap();
  symlink(outside.join("environ"), checkout.join("notes")).unwrap();
  symlink(&outside, checkout.join("crates/deep/escape")).unwrap();
  symlink("x.rs", checkout.join("crates/relative")).unwrap();
  symlink(outside.join("target"), checkout.join(".git/kept")).unwrap();

  let (ok, stdout, stderr) = prepare(&checkout, &dir);
  assert!(ok, "{stderr}");
  assert_eq!(fs::read_to_string(outside.join("target")).unwrap(), "precious", "the write followed the symlink");
  let diff = fs::symlink_metadata(checkout.join("claude-review.diff")).unwrap();
  assert!(diff.is_file(), "claude-review.diff must be a regular file");
  assert_eq!(fs::read_to_string(checkout.join("claude-review.diff")).unwrap(), DIFF);
  assert_eq!(symlinks_outside_git(&checkout), Vec::<PathBuf>::new(), "a symlink is left for the model");
  assert!(fs::symlink_metadata(checkout.join(".git/kept")).unwrap().file_type().is_symlink(), ".git is not the PR's");
  assert_eq!(fs::read_to_string(checkout.join("crates/x.rs")).unwrap(), "fn main() {}");
  assert!(stdout.contains("removed 4 symlinks"), "{stdout}");
  fs::remove_dir_all(dir).unwrap();
}

#[cfg(unix)]
#[test]
fn prepare_replaces_a_tracked_diff_directory_and_fails_closed() {
  let dir = scratch();
  stub(&dir);
  let checkout = dir.join("checkout");
  fs::create_dir_all(checkout.join("claude-review.diff/inner")).unwrap();
  let (ok, _, stderr) = prepare(&checkout, &dir);
  assert!(ok, "{stderr}");
  assert_eq!(fs::read_to_string(checkout.join("claude-review.diff")).unwrap(), DIFF);
  // When the diff cannot be fetched, the step fails and leaves no diff for an attempt to read.
  fs::write(dir.join("fail"), "").unwrap();
  let (ok, _, stderr) = prepare(&checkout, &dir);
  assert!(!ok && stderr.contains("gh api compare failed"), "{stderr}");
  assert!(fs::symlink_metadata(checkout.join("claude-review.diff")).is_err(), "a stale diff was left behind");
  fs::remove_dir_all(dir).unwrap();
}
