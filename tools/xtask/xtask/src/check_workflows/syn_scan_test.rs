// SPDX-License-Identifier: Apache-2.0
use std::{
  fs::{self, Permissions},
  os::unix::fs::{symlink, MetadataExt, PermissionsExt},
  path::{Path, PathBuf},
  thread,
};

use tempfile::{tempdir, TempDir};

use super::{check_in, probe, stub_dir, Check, DIGEST, RUNS, SCRIPT, STUB_DIR};

pub fn repo_root() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..")
}

/// A checkout that shares the repository's `links` and owns a copy of `script`, which appends the
/// `PATH` it runs with to the returned log. The `PATH` names the directory the stand-ins run from.
pub fn path_logging_checkout(links: &[&str], script: &str) -> (TempDir, PathBuf) {
  let repo = fs::canonicalize(repo_root()).expect("canonicalize repo root");
  let root = tempdir().expect("tempdir");
  for link in links {
    symlink(repo.join(link), root.path().join(link)).expect("link into the checkout");
  }
  fs::create_dir(root.path().join("scripts")).expect("create scripts");
  for file in ["scripts/check_pr.sh", "scripts/syn_check.sh"] {
    fs::copy(repo.join(file), root.path().join(file)).expect("copy script");
  }
  let log = root.path().join("paths");
  let strict = "set -euo pipefail\n";
  let text = fs::read_to_string(repo.join(script)).expect("read script");
  assert!(text.contains(strict), "{script} must contain {strict:?}");
  let logging = format!("{strict}printf '%s\\n' \"$PATH\" >> '{}'\n", log.display());
  fs::write(root.path().join(script), text.replacen(strict, &logging, 1)).expect("write logging script");
  (root, log)
}

/// The `PATH` of a run that uses the committed stand-ins of `dir` themselves, not a copy.
pub fn committed_path(dir: &str) -> String {
  format!("{}:/usr/bin:/bin", fs::canonicalize(repo_root().join(dir)).expect("canonicalize stand-ins").display())
}

/// Path, inode, mtime and ctime of the committed stand-in directory `dir` and of each file in it.
/// Writing a file again changes its ctime even when the contents stay the same.
pub fn snapshot(dir: &str) -> Vec<(PathBuf, u64, [i64; 4])> {
  let dir = repo_root().join(dir);
  let mut paths: Vec<PathBuf> =
    fs::read_dir(&dir).expect("read stand-ins").map(|entry| entry.expect("read stand-in").path()).collect();
  paths.push(dir);
  paths.sort();
  paths
    .into_iter()
    .map(|path| {
      let meta = fs::symlink_metadata(&path).expect("stand-in metadata");
      let times = [meta.mtime(), meta.mtime_nsec(), meta.ctime(), meta.ctime_nsec()];
      (path, meta.ino(), times)
    })
    .collect()
}

/// Every change to the stand-ins of `dir` fails `check`, which must reject them before it reads
/// anything else of the checkout.
pub fn assert_stub_changes_rejected(dir: &str, names: &[&str], check: impl Fn(&Path) -> Check) {
  let rejects = |change: &str, reason: &str, edit: &dyn Fn(&Path)| {
    let root = tempdir().expect("tempdir");
    let copy = root.path().join(dir);
    fs::create_dir_all(&copy).expect("create stand-in copy");
    for name in names {
      fs::copy(repo_root().join(dir).join(name), copy.join(name)).expect("copy stand-in");
    }
    edit(&copy);
    let error = check(root.path()).expect_err("a changed stand-in must be rejected").to_string();
    assert!(error.starts_with(reason), "{change}: expected {reason:?}, got {error:?}");
  };
  for name in names {
    rejects("contents", &format!("{dir}/{name}: differs from the reviewed stand-in"), &|copy| {
      let file = copy.join(name);
      let text = fs::read_to_string(&file).expect("read stand-in");
      fs::write(&file, text + "\n").expect("change stand-in");
    });
    rejects("mode", &format!("{dir}/{name}: the stand-in is not executable"), &|copy| {
      fs::set_permissions(copy.join(name), Permissions::from_mode(0o644)).expect("clear executable bits");
    });
    rejects("missing", &format!("{dir}: expected the stand-ins"), &|copy| {
      fs::remove_file(copy.join(name)).expect("remove stand-in");
    });
  }
  rejects("extra", &format!("{dir}: expected the stand-ins"), &|copy| {
    fs::write(copy.join("tee"), "").expect("add stand-in");
  });
}

#[test]
fn check_runs_the_committed_stub_and_leaves_it_untouched() {
  let (root, log) = path_logging_checkout(&["Cargo.toml", "Cargo.lock", "crates", "examples", "tools"], SCRIPT);
  let before = snapshot(STUB_DIR);
  // The added line changes only the digest, which is judged after every run has passed.
  assert_eq!(
    check_in(root.path()).expect_err("the logging script is not reviewed").to_string(),
    format!("{SCRIPT}: {DIGEST}")
  );
  assert_eq!(snapshot(STUB_DIR), before, "check must not write the committed stand-in");
  let paths = fs::read_to_string(log).expect("read PATH log");
  assert_eq!(paths.lines().collect::<Vec<_>>(), vec![committed_path(STUB_DIR); RUNS.len()]);
}

#[test]
fn check_rejects_a_changed_stub() {
  assert_stub_changes_rejected(STUB_DIR, &["cargo"], check_in);
}

#[test]
fn parallel_probes_succeed_across_repeated_runs() {
  let root = repo_root();
  let script = root.join(SCRIPT);
  let stub_dir = stub_dir(&root).expect("resolve static cargo stub dir");
  let expected: Vec<String> = Vec::new();
  for _ in 0..10 {
    let outcomes: Vec<Result<Option<String>, String>> = thread::scope(|scope| {
      let handles: Vec<_> = RUNS
        .into_iter()
        .map(|(ci, failed)| {
          let script = script.as_path();
          let stub_dir = stub_dir.as_path();
          let expected = expected.as_slice();
          scope.spawn(move || probe(script, stub_dir, ci, failed, expected).map_err(|err| err.to_string()))
        })
        .collect();
      handles.into_iter().map(|h| h.join().expect("syn_scan probe thread panicked")).collect()
    });
    for outcome in outcomes {
      assert_eq!(outcome.expect("probe failed"), None);
    }
  }
}

#[test]
fn probe_executes_static_cargo_stub_without_writing_executable() {
  let root = repo_root();
  let canonical_root = fs::canonicalize(&root).expect("canonicalize repo root");
  let stub_dir = stub_dir(&root).expect("resolve static cargo stub dir");
  assert!(
    stub_dir.starts_with(&canonical_root),
    "stub_dir must point inside the repository checkout, not a temporary directory: {}",
    stub_dir.display()
  );
  let static_cargo = stub_dir.join("cargo");
  let meta = fs::metadata(&static_cargo).expect("static cargo stub must exist");
  assert!(meta.is_file(), "static cargo stub must be a regular file");
  assert_ne!(meta.permissions().mode() & 0o111, 0, "static cargo stub must be executable");

  // Run probe with a plain non-executable wrapper script passed to `bash` so we can observe the
  // exact `cargo` path `scripts/syn_check.sh` resolves via PATH.
  let tmp = tempdir().expect("tempdir");
  let resolved_log = tmp.path().join("resolved-cargo");
  let wrapper = tmp.path().join("wrapper.sh");
  let real_script = fs::canonicalize(root.join(SCRIPT)).expect("canonicalize scripts/syn_check.sh");
  fs::write(
    &wrapper,
    format!("command -v cargo > '{}'\nexec bash '{}'\n", resolved_log.display(), real_script.display()),
  )
  .expect("write wrapper script");

  let outcome = probe(&wrapper, &stub_dir, None, 1, &[]).expect("probe failed");
  assert_eq!(outcome, None);

  let resolved = PathBuf::from(fs::read_to_string(&resolved_log).expect("read resolved cargo").trim());
  assert_eq!(resolved, static_cargo, "probe must execute the pre-existing static cargo stub, not a temp file");
}
