// SPDX-License-Identifier: Apache-2.0
//! `xtask scope-select`: whether `scripts/check_pr.sh` may skip its Rust stages for a
//! documentation-only change (#1656).
//!
//! The CLI reads the changed paths the way `scripts/select_fast_gates_git.py` does
//! (working tree and index against the merge-base with `origin/main`, or local `main`,
//! plus untracked paths), then asks `selection_scope_domain::verdict` with the
//! documentation rule `xtask_domain::selection::docs_path`. It prints the verdict code
//! and exits 0. When git or the argument is unreadable it fails without printing, so
//! the caller keeps the regular scope selection.
use std::{
  env,
  path::Path,
  process::{Command, Stdio},
};

use selection_scope_domain::{verdict, Change, Verdict};
use xtask_domain::selection::docs_path;

/// The merge-base of `HEAD` and `origin/main`, falling back to local `main`, as the
/// fast-gate selector resolves it. `None` when neither is readable.
fn merge_base(root: &Path) -> Option<String> {
  ["refs/remotes/origin/main", "refs/heads/main"].into_iter().find_map(|reference| {
    let result = Command::new("git").current_dir(root).args(["merge-base", "HEAD", reference]).output().ok()?;
    if !result.status.success() {
      return None;
    }
    String::from_utf8(result.stdout).ok().map(|text| text.trim().to_owned()).filter(|text| !text.is_empty())
  })
}

fn git_z(root: &Path, args: &[&str]) -> Result<Vec<String>, String> {
  let output = Command::new("git")
    .current_dir(root)
    .args(args)
    .stdin(Stdio::null())
    .output()
    .map_err(|e| format!("git {args:?}: {e}"))?;
  if !output.status.success() {
    return Err(format!("git {args:?}: {}", String::from_utf8_lossy(&output.stderr)));
  }
  let bytes = output.stdout;
  let text = String::from_utf8(bytes).map_err(|e| format!("git {args:?}: {e}"))?;
  Ok(text.split('\0').filter(|path| !path.is_empty()).map(str::to_owned).collect())
}

/// The paths changed in the working tree, the index and the untracked files since
/// `base`, the same set `scripts/select_fast_gates_git.py` reads.
pub(crate) fn changed_paths(root: &Path) -> Result<Vec<String>, String> {
  let base = merge_base(root).ok_or("no merge-base with origin/main or main")?;
  let diff = |extra: &[&str]| {
    let mut args = vec!["diff", "--name-only", "-z", "--no-renames"];
    args.extend_from_slice(extra);
    args.push(base.as_str());
    args.push("--");
    git_z(root, &args)
  };
  let mut paths = diff(&[])?;
  paths.extend(diff(&["--cached"])?);
  paths.extend(git_z(root, &["ls-files", "-z", "--others", "--exclude-standard"])?);
  Ok(paths)
}

/// The paths of the commits since the same merge-base: what a pull request shows CI.
pub(crate) fn committed_paths(root: &Path) -> Result<Vec<String>, String> {
  let base = merge_base(root).ok_or("no merge-base with origin/main or main")?;
  git_z(root, &["diff", "--name-only", "-z", "--no-renames", &base, "HEAD", "--"])
}

/// Runs `scope-select [--root DIR]` and returns the verdict or a reason it could not decide.
pub fn decide(args: &[String]) -> Result<Verdict, String> {
  let root = match args {
    | [] => env::current_dir().map_err(|e| format!("current directory: {e}"))?,
    | [flag, dir] if flag == "--root" => Path::new(dir).to_path_buf(),
    | _ => return Err("expected scope-select [--root DIR]".into()),
  };
  let changed = changed_paths(&root)?;
  let change = Change { changed: !changed.is_empty(), docs: changed.iter().all(|path| docs_path(path)) };
  Ok(verdict(change))
}

/// Runs the command, printing the verdict code. Any failure prints nothing and returns 1.
pub fn execute(args: &[String]) -> u8 {
  match decide(args) {
    | Ok(verdict) => {
      println!("{}", verdict.code());
      0
    },
    | Err(error) => {
      eprintln!("scope-select: {error}");
      1
    },
  }
}
