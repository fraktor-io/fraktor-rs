// SPDX-License-Identifier: Apache-2.0
//! What `hand-over-order` rejects on the two sides of the lock-free hand-overs.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const ROOT: &str = "crates/actor/kernel/src/lib.rs";
const WAITING: &str = "crates/actor/kernel/src/kernel/dispatch/mailbox/waiting_run.rs";
const STATUS: &str = "crates/actor/kernel/src/kernel/dispatch/mailbox/status.rs";
const ATTENTION: &str = "crates/actor/kernel/src/kernel/executor/settle_attention.rs";
const TRACKER: &str = "crates/actor/kernel/src/kernel/dispatch/mailbox/reservation_tracker.rs";

const WAITING_OK: &str = "fn take(w: &AtomicU64) { w.fetch_and(1, Ordering::SeqCst); }\n";
const STATUS_OK: &str = "impl Status {\n  fn load(&self) -> u32 { self.0.load(Ordering::Acquire) }\n  fn is_closed_seq_cst(&self) -> bool { self.0.load(Ordering::SeqCst) == 1 }\n  fn become_closed(&self) -> bool { self.0.fetch_or(1, Ordering::SeqCst) == 0 }\n}\n";
const ATTENTION_OK: &str = "impl Attention {\n  fn raise_end(&self) { self.0.store(true, Ordering::SeqCst); }\n  fn is_end_raised(&self) -> bool { self.0.load(Ordering::SeqCst) }\n}\n";
const TRACKER_OK: &str = "impl Tracker {\n  fn try_acquire(&self) { self.0.fetch_add(1, Ordering::AcqRel); }\n  fn release(&self) { self.0.fetch_sub(1, Ordering::SeqCst); }\n  fn live(&self) -> usize { self.0.load(Ordering::SeqCst) }\n}\n";

/// The findings in a checkout that holds `files`, as `(file, line, message)`.
fn findings(files: &[(&str, &str)]) -> Vec<(String, usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("hand-over-order-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  for (path, source) in files {
    let path = root.join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, source).unwrap();
  }
  let options = Options { layout: Layout::Ng, rules: Some(vec!["hand-over-order".to_string()]) };
  let report = syn_check::run(&[root.join("crates")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  let name = |path: &Path| path.file_name().unwrap_or_default().to_string_lossy().into_owned();
  report.violations.iter().map(|v| (name(&v.path), v.position.line, v.message.clone())).collect()
}

/// The findings when `path` holds `source` and the rest of the hand-overs is as it should be.
fn with(path: &str, source: &str) -> Vec<(String, usize, String)> {
  let files =
    [(ROOT, ""), (WAITING, WAITING_OK), (STATUS, STATUS_OK), (ATTENTION, ATTENTION_OK), (TRACKER, TRACKER_OK)];
  findings(&files.map(|(at, kept)| (at, if at == path { source } else { kept })))
}

fn found(file: &str, line: usize, message: &str) -> (String, usize, String) {
  (file.to_string(), line, message.to_string())
}

#[test]
fn sequentially_consistent_sides_are_kept() {
  assert_eq!(with(ROOT, ""), []);
}

#[test]
fn a_weaker_access_to_the_waiting_run_is_rejected() {
  let source = "fn leave(w: &AtomicU64) {\n  w.fetch_add(4, Ordering::SeqCst);\n  w.load(Ordering::Acquire);\n  w.compare_exchange(1, 0, Ordering::SeqCst, Relaxed);\n}\n";
  assert_eq!(
    with(WAITING, source),
    [
      found("waiting_run.rs", 3, "the waiting run uses `Acquire`; the hand-over needs `SeqCst`"),
      found("waiting_run.rs", 4, "the waiting run uses `Relaxed`; the hand-over needs `SeqCst`"),
    ]
  );
}

#[test]
fn a_weaker_close_is_rejected_and_other_functions_are_not() {
  let source = STATUS_OK.replace("fetch_or(1, Ordering::SeqCst)", "fetch_or(1, Ordering::AcqRel)");
  assert_eq!(
    with(STATUS, &source),
    [found("status.rs", 4, "`become_closed` uses `AcqRel`; the hand-over needs `SeqCst`")]
  );
}

#[test]
fn a_weaker_count_of_the_live_work_is_rejected_and_other_functions_are_not() {
  let source = TRACKER_OK.replace("Ordering::SeqCst", "Ordering::Acquire");
  assert_eq!(
    with(TRACKER, &source),
    [
      found("reservation_tracker.rs", 3, "`release` uses `Acquire`; the hand-over needs `SeqCst`"),
      found("reservation_tracker.rs", 4, "`live` uses `Acquire`; the hand-over needs `SeqCst`"),
    ]
  );
}

#[test]
fn a_function_that_delegates_its_access_is_rejected() {
  let source = ATTENTION_OK.replace("self.0.load(Ordering::SeqCst)", "self.needs_settle()");
  assert_eq!(
    with(ATTENTION, &source),
    [found("settle_attention.rs", 3, "`is_end_raised` names no `SeqCst` access; the hand-over needs one")]
  );
}

#[test]
fn a_renamed_function_is_rejected() {
  let source = ATTENTION_OK.replace("fn raise_end", "fn announce_end");
  assert_eq!(
    with(ATTENTION, &source),
    [found("settle_attention.rs", 1, "`raise_end` is gone, so nothing checks the hand-over there")]
  );
}

#[test]
fn a_moved_file_is_rejected_at_the_crate_root() {
  let files = [(ROOT, ""), (STATUS, STATUS_OK), (ATTENTION, ATTENTION_OK), (TRACKER, TRACKER_OK)];
  let message = format!("`{WAITING}` is gone, so nothing checks the hand-over there");
  assert_eq!(findings(&files), [found("lib.rs", 1, &message)]);
}

#[test]
fn other_crates_choose_their_own_orderings() {
  let source = "fn close(w: &AtomicU64) { w.store(1, Ordering::Release); }\n";
  assert_eq!(findings(&[("crates/demo/src/waiting_run.rs", source)]), []);
}
