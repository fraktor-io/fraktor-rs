// SPDX-License-Identifier: Apache-2.0
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::{
  fs,
  path::PathBuf,
  process::Command,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
  },
  thread,
};

use tempfile::tempdir;

use super::{probe, RUNS, SCRIPT, STUB_DIR};

fn repo_root() -> PathBuf {
  PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../..")
}

#[test]
fn probe_succeeds_under_concurrent_child_spawning() {
  let root = repo_root();
  let script = root.join(SCRIPT);
  let stub_dir = fs::canonicalize(root.join(STUB_DIR)).expect("canonicalize static cargo stub dir");
  let stop = Arc::new(AtomicBool::new(false));
  let mut spawners = Vec::new();
  for _ in 0..4 {
    let stop = Arc::clone(&stop);
    spawners.push(thread::spawn(move || {
      while !stop.load(Ordering::Relaxed) {
        let status = Command::new("/usr/bin/true").status().expect("spawn /usr/bin/true");
        assert!(status.success());
      }
    }));
  }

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

  stop.store(true, Ordering::Relaxed);
  for handle in spawners {
    handle.join().expect("spawner thread panicked");
  }
}

#[test]
fn probe_executes_static_cargo_stub_without_writing_executable() {
  let root = repo_root();
  let stub_dir = fs::canonicalize(root.join(STUB_DIR)).expect("canonicalize static cargo stub dir");
  let static_cargo = stub_dir.join("cargo");
  let meta = fs::metadata(&static_cargo).expect("static cargo stub must exist");
  assert!(meta.is_file(), "static cargo stub must be a regular file");
  #[cfg(unix)]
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
