// SPDX-License-Identifier: Apache-2.0
//! The `fsm-timer-scan-coverage` command replayed against the decisions of
//! `fsm-timer-scan-domain` on recorded counters (#1163). Every scenario runs on
//! the fixture sources below, so moving or editing the kernel's
//! `fsm_timers.rs` changes none of them; only
//! `the_real_tree_resolves_both_methods` reads the kernel crate.

use std::{
  fs,
  path::{Path, PathBuf},
  process::{id, Output},
};

use fsm_timer_scan_domain::{
  compare, entered, expected_rows, extra, grown, scan, scanned, Extra, Finding, Growth, MeasuredTest, Method, Rows,
  Site,
};
use serde_json::{json, Value};
use workflow_verify::xtask_cli;

/// `fsm_timers.rs` after its move to `executor/timing/`, where `pub(super)`
/// no longer reaches `executor`. `EXTRA` marks where a scenario adds a read.
const TIMERS: &str = "impl ExecutorState {
  pub(in super::super) fn remove_fsm_timer(&mut self, key: ActorKey, slot: &FsmTimerSlot) -> Option<FsmScheduledTimer> {
    let old = self.fsm_timers.remove(&(key, slot.clone()));
    if let Some(ref removed) = old {
      self.fsm_timer_index.remove(&(removed.deadline, removed.seq));
    }
    old
  }
}

impl SharedTables {
  pub(crate) fn cancel_fsm_state_timer(&self, key: ActorKey) {
    let removed = self.inner.with(|s| {
      EXTRA
      let latest = s.fsm_timers.get(&(key, FsmTimerSlot::State));
      latest.and_then(|_| s.remove_fsm_timer(key, &FsmTimerSlot::State))
    });
    cancel_fsm_scheduled(removed);
  }
}
";

/// `ActorContext` delegates under the same method name.
const CONTEXT: &str = "impl ActorContext {
  pub(crate) fn cancel_fsm_state_timer(&mut self) {
    let key = self.self_ref.key();
    self.shared.cancel_fsm_state_timer(key);
  }
}
";

const COUNTED_ITERATOR: &str = "let seen = s.fsm_timers.iter().filter(|(k, _)| k.0 == key).count();";
const BARE_ITERATOR: &str = "let seen = s.fsm_timers.iter().count();";
const MACRO_READ: &str = "debug_assert!(s.fsm_timers.iter().count() < usize::MAX);";

const GROUPS: [&str; 3] = ["peer-state", "own-named", "peer-named"];
const SAMPLES: [(&str, u64); 7] = [
  ("none", 0),
  ("peer-state", 1000),
  ("peer-state", 2000),
  ("own-named", 1000),
  ("own-named", 2000),
  ("peer-named", 1000),
  ("peer-named", 2000),
];
const SETUP: u64 = 10;
/// A count the command must never read: a gap segment, an uncounted segment
/// or another file's counter.
const DECOY: u64 = 999_999;

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").canonicalize().unwrap()
}

fn added(count: u64) -> Extra {
  extra(SETUP, SETUP + count).unwrap()
}

/// What one sample's cancellation executed at the recorded counters.
#[derive(Clone, Copy)]
struct Executed {
  cancel_entries: u64,
  cancel_rows:    u64,
  remove_entries: u64,
  remove_body:    u64,
  iter_entries:   u64,
  iter_rows:      u64,
}

fn healthy(test: MeasuredTest, _group: &str, _size: u64) -> Executed {
  Executed {
    cancel_entries: 1,
    cancel_rows:    expected_rows(test, Method::CancelFsmStateTimer),
    remove_entries: 1,
    remove_body:    1,
    iter_entries:   0,
    iter_rows:      0,
  }
}

type Point = (u64, u64);

/// A scratch tree with the fixture sources and a directory of records.
struct Tree {
  root:    PathBuf,
  timers:  PathBuf,
  context: PathBuf,
  text:    String,
}

impl Tree {
  fn new(name: &str, timers: &str) -> Self {
    let root = std::env::temp_dir().join(format!("fsm-timer-scan-{name}-{}", id()));
    if root.exists() {
      fs::remove_dir_all(&root).unwrap();
    }
    let write = |relative: &str, text: &str| {
      let path = root.join(relative);
      fs::create_dir_all(path.parent().unwrap()).unwrap();
      fs::write(&path, text).unwrap();
      path.canonicalize().unwrap()
    };
    let timers_path = write("src/kernel/executor/timing/fsm_timers.rs", timers);
    let context = write("src/kernel/actor/actor_context.rs", CONTEXT);
    fs::create_dir_all(root.join("records")).unwrap();
    Self { root, timers: timers_path, context, text: timers.to_string() }
  }

  fn with(name: &str, extra_read: &str) -> Self {
    Self::new(name, &TIMERS.replace("EXTRA", extra_read))
  }

  fn line_of(&self, needle: &str) -> u64 {
    let index = self.text.lines().position(|line| line.contains(needle)).unwrap_or_else(|| panic!("{needle}"));
    u64::try_from(index + 1).unwrap()
  }

  /// The 1-based byte position of `needle` plus `offset` bytes.
  fn point(&self, needle: &str, offset: usize) -> Option<Point> {
    self.text.lines().enumerate().find_map(|(index, line)| {
      line.find(needle).map(|column| (u64::try_from(index + 1).unwrap(), u64::try_from(column + offset + 1).unwrap()))
    })
  }

  fn lookup(&self) -> Point {
    self.point("s.fsm_timers.get(", "s.fsm_timers.".len()).unwrap()
  }

  fn remove_body(&self) -> u64 {
    self.line_of("if let Some(ref removed) = old {")
  }

  fn iteration(&self) -> Option<(Point, Option<Point>)> {
    let entry = self.point("s.fsm_timers.iter()", "s.fsm_timers.".len())?;
    Some((entry, self.point("k.0 == key", 0)))
  }

  /// The counters of one run: `(point, count, has_count, is_gap)`.
  fn counters(&self, run: Executed) -> Vec<(Point, u64, bool, bool)> {
    let remove = self.line_of("fn remove_fsm_timer(");
    let cancel = self.line_of("fn cancel_fsm_state_timer(&self");
    let lookup = self.lookup();
    let mut counters = vec![
      ((1, 1), 0, true, false),
      ((remove, 3), run.remove_entries, true, false),
      ((remove + 1, 1), DECOY, true, true),
      ((self.remove_body(), 5), run.remove_body, true, false),
      ((cancel, 3), run.cancel_entries, true, false),
      ((cancel + 1, 1), DECOY, false, false),
      (lookup, run.cancel_rows, true, false),
      ((lookup.0 + 1, 1), run.cancel_entries, true, false),
    ];
    if let Some((entry, body)) = self.iteration() {
      counters.push((entry, run.iter_entries, true, false));
      counters.extend(body.map(|body| (body, run.iter_rows, true, false)));
      counters.push(((entry.0 + 1, 1), run.cancel_entries, true, false));
    }
    counters.sort_by_key(|(point, ..)| *point);
    counters
  }

  fn record(&self, name: &str, counters: &[(Point, u64, bool, bool)]) {
    let segments: Vec<Value> = counters
      .iter()
      .map(|((line, column), count, has_count, is_gap)| json!([line, column, count, has_count, true, is_gap]))
      .collect();
    let decoy = json!({ "filename": self.context, "segments": [[1, 1, DECOY, true, true, false]] });
    let timers = json!({ "filename": self.timers, "segments": segments });
    let export = json!({ "data": [{ "files": [decoy, timers] }] });
    fs::write(self.root.join("records").join(format!("{name}.json")), export.to_string()).unwrap();
  }

  fn record_all(&self, executed: impl Fn(MeasuredTest, &str, u64) -> Executed) {
    for test in MeasuredTest::ALL {
      for (group, size) in SAMPLES {
        let name = format!("{}-{group}-{size}", test.name());
        let run = self.counters(executed(test, group, size));
        let shifted = |cancelling: bool| -> Vec<_> {
          run
            .iter()
            .map(|&(point, count, has, gap)| {
              let value = if count == DECOY {
                DECOY
              } else if cancelling {
                SETUP + count
              } else {
                SETUP
              };
              (point, value, has, gap)
            })
            .collect()
        };
        self.record(&format!("{name}-setup"), &shifted(false));
        self.record(&format!("{name}-cancel"), &shifted(true));
      }
    }
  }

  fn judge(&self) -> Output {
    xtask_cli()
      .current_dir(&self.root)
      .args(["fsm-timer-scan-coverage", "--judge", "records", "--source", "src"])
      .output()
      .unwrap()
  }
}

impl Drop for Tree {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.root).unwrap();
  }
}

fn message(label: &str, finding: Finding) -> String {
  match finding {
    | Finding::Entered { method, times } => format!("{label}: {} executed {times} times, expected 1", method.name()),
    | Finding::Unmeasured { method, line } => {
      format!("{label}: {} has no row count for the iterator at line {line}", method.name())
    },
    | Finding::Scanned { method, rows, expected } => {
      format!("{label}: {} row processing {rows}, expected {expected}", method.name())
    },
    | Finding::Grew { method, line, low, high } => format!(
      "{label}: {} line {line} changed from {low} to {high} as unrelated timers grew from 1000 to 2000",
      method.name()
    ),
  }
}

/// The failures the domain decides for the recorded counters, in the order the command reports
/// them.
fn decided(tree: &Tree, executed: &impl Fn(MeasuredTest, &str, u64) -> Executed) -> Vec<String> {
  let iteration = tree.iteration();
  let sample = |test: MeasuredTest, group: &str, size: u64| -> Vec<String> {
    let run = executed(test, group, size);
    let label = if size == 0 { format!("{}/none", test.name()) } else { format!("{}/{group}/{size}", test.name()) };
    let mut rows = scan(Rows::Counted { rows: 0 }, Site::Lookup { executions: added(run.cancel_rows) });
    if let Some(((line, _), body)) = iteration {
      let body = body.map(|_| added(run.iter_rows));
      rows = scan(rows, Site::Iteration { line: u32::try_from(line).unwrap(), entries: added(run.iter_entries), body });
    }
    [
      entered(Method::CancelFsmStateTimer, added(run.cancel_entries)),
      scanned(test, Method::CancelFsmStateTimer, rows),
      entered(Method::RemoveFsmTimer, added(run.remove_entries)),
      scanned(test, Method::RemoveFsmTimer, Rows::Counted { rows: 0 }),
    ]
    .into_iter()
    .flatten()
    .map(|finding| message(&label, finding))
    .collect()
  };
  let (lookup, _) = tree.lookup();
  let mut failures = vec![];
  for test in MeasuredTest::ALL {
    failures.extend(sample(test, "none", 0));
    for group in GROUPS {
      failures.extend(sample(test, group, 1000));
      failures.extend(sample(test, group, 2000));
      let (low, high) = (executed(test, group, 1000), executed(test, group, 2000));
      let mut cancel = vec![(lookup, low.cancel_rows, high.cancel_rows)];
      if let Some(((line, _), body)) = iteration {
        cancel.push((line, low.iter_entries, high.iter_entries));
        cancel.extend(body.map(|(body_line, _)| (body_line, low.iter_rows, high.iter_rows)));
      }
      cancel.sort_by_key(|(line, ..)| *line);
      let remove = vec![(tree.remove_body(), low.remove_body, high.remove_body)];
      for (method, counters) in [(Method::CancelFsmStateTimer, cancel), (Method::RemoveFsmTimer, remove)] {
        let widest = counters.iter().fold(Growth::Steady, |acc, (line, before, after)| {
          compare(acc, u32::try_from(*line).unwrap(), added(*before), added(*after))
        });
        failures.extend(grown(method, widest).map(|finding| message(&format!("{}/{group}", test.name()), finding)));
      }
    }
  }
  failures
}

fn errors(output: &Output) -> Vec<String> {
  String::from_utf8_lossy(&output.stdout)
    .lines()
    .filter_map(|line| line.strip_prefix("::error::"))
    .map(str::to_string)
    .collect()
}

fn replay(tree: &Tree, executed: impl Fn(MeasuredTest, &str, u64) -> Executed) -> (Output, Vec<String>) {
  tree.record_all(&executed);
  let output = tree.judge();
  let expected = decided(tree, &executed);
  assert_eq!(errors(&output), expected, "{}", String::from_utf8_lossy(&output.stderr));
  assert_eq!(output.status.code(), Some(if expected.is_empty() { 0 } else { 1 }));
  (output, expected)
}

fn stderr_of(output: &Output) -> String {
  String::from_utf8(output.stderr.clone()).unwrap()
}

#[test]
fn healthy_counters_report_what_the_python_check_reported_on_main() {
  let tree = Tree::with("healthy", "");
  let (output, _) = replay(&tree, healthy);
  assert_eq!(String::from_utf8(output.stdout).unwrap(), include_str!("data/fsm_timer_scan_main.txt"));
}

#[test]
fn a_moved_file_with_wider_visibility_still_resolves_both_methods() {
  let tree = Tree::with("moved", "");
  assert!(tree.timers.ends_with("src/kernel/executor/timing/fsm_timers.rs"));
  assert!(tree.text.contains("pub(in super::super) fn remove_fsm_timer("));
  tree.record_all(healthy);
  let output = tree.judge();
  assert_eq!(output.status.code(), Some(0), "{}", stderr_of(&output));
}

#[test]
fn a_removal_that_scans_unrelated_timers_names_the_method_and_the_counter() {
  let tree = Tree::with("remove-scans", "");
  let scanning = |test, group: &str, size| Executed { remove_body: 1 + size, ..healthy(test, group, size) };
  let (_, failures) = replay(&tree, scanning);
  assert_eq!(failures.len(), 9);
  assert_eq!(
    failures[0],
    format!(
      "cancelling_an_absent_state_timer_needs_no_scan/peer-state: remove_fsm_timer line {} changed from 1001 to 2001 \
       as unrelated timers grew from 1000 to 2000",
      tree.remove_body()
    )
  );
}

#[test]
fn a_cancellation_that_scans_unrelated_timers_names_the_method_and_the_counter() {
  let tree = Tree::with("cancel-scans", "");
  let scanning = |test, group: &str, size| Executed {
    cancel_rows: expected_rows(test, Method::CancelFsmStateTimer) + size,
    ..healthy(test, group, size)
  };
  let (_, failures) = replay(&tree, scanning);
  assert_eq!(failures.len(), 27);
  assert_eq!(failures[..3], [
    "cancelling_an_absent_state_timer_needs_no_scan/peer-state/1000: cancel_fsm_state_timer row processing 1000, \
     expected 0"
      .to_string(),
    "cancelling_an_absent_state_timer_needs_no_scan/peer-state/2000: cancel_fsm_state_timer row processing 2000, \
     expected 0"
      .to_string(),
    format!(
      "cancelling_an_absent_state_timer_needs_no_scan/peer-state: cancel_fsm_state_timer line {} changed from 1000 \
       to 2000 as unrelated timers grew from 1000 to 2000",
      tree.lookup().0
    ),
  ]);
}

#[test]
fn a_method_that_runs_twice_is_reported() {
  let tree = Tree::with("twice", "");
  let twice = |test, group: &str, size| Executed { cancel_entries: 2, ..healthy(test, group, size) };
  let (_, failures) = replay(&tree, twice);
  assert_eq!(failures.len(), 21);
  assert_eq!(
    failures[0],
    "cancelling_an_absent_state_timer_needs_no_scan/none: cancel_fsm_state_timer executed 2 times, expected 1"
  );
}

#[test]
fn an_iterator_counts_the_rows_its_callback_reads() {
  let tree = Tree::with("counted-iterator", COUNTED_ITERATOR);
  let reading = |test, group: &str, size| Executed { iter_entries: 1, iter_rows: 2, ..healthy(test, group, size) };
  let (_, failures) = replay(&tree, reading);
  assert_eq!(failures.len(), 21);
  assert_eq!(
    failures[0],
    "cancelling_an_absent_state_timer_needs_no_scan/none: cancel_fsm_state_timer row processing 2, expected 0"
  );
  assert_eq!(
    failures[20],
    "cancelling_the_latest_extra_state_timer_only_considers_local_state_reservations/peer-named/2000: \
     cancel_fsm_state_timer row processing 5, expected 3"
  );
}

#[test]
fn an_iterator_without_a_callback_that_runs_is_unmeasured() {
  let tree = Tree::with("bare-iterator", BARE_ITERATOR);
  let line = tree.iteration().unwrap().0 .0;
  let running = |test, group: &str, size| Executed { iter_entries: 1, ..healthy(test, group, size) };
  let (_, failures) = replay(&tree, running);
  assert_eq!(failures.len(), 21);
  assert_eq!(
    failures[0],
    format!(
      "cancelling_an_absent_state_timer_needs_no_scan/none: cancel_fsm_state_timer has no row count for the iterator \
       at line {line}"
    )
  );
  let idle = Tree::with("bare-iterator-idle", BARE_ITERATOR);
  replay(&idle, healthy);
}

#[test]
fn a_table_read_inside_a_macro_fails_closed_naming_the_method_and_the_macro() {
  let tree = Tree::with("macro", MACRO_READ);
  let output = tree.judge();
  assert_eq!(output.status.code(), Some(2));
  assert_eq!(
    stderr_of(&output),
    format!(
      "fsm-timer-scan-coverage: SharedTables::cancel_fsm_state_timer names fsm_timers inside debug_assert! at {}:{}, \
       where its rows cannot be counted; read the table outside the macro\n",
      tree.timers.display(),
      tree.line_of("debug_assert!")
    )
  );
}

#[test]
fn runs_with_different_counter_mappings_fail_closed() {
  let tree = Tree::with("mapping", "");
  tree.record_all(healthy);
  let name = format!("{}-none-0-cancel", MeasuredTest::AbsentStateTimer.name());
  let mut counters = tree.counters(healthy(MeasuredTest::AbsentStateTimer, "none", 0));
  counters.push(((tree.line_of("cancel_fsm_scheduled(removed);"), 5), 1, true, false));
  tree.record(&name, &counters);
  let output = tree.judge();
  assert_eq!(output.status.code(), Some(2));
  assert_eq!(
    stderr_of(&output),
    "fsm-timer-scan-coverage: cancelling_an_absent_state_timer_needs_no_scan-none-0: coverage mappings differ between \
     setup and cancellation\n"
  );
}

#[test]
fn a_missing_or_repeated_method_fails_closed_and_names_it() {
  let missing =
    Tree::new("missing", &TIMERS.replace("fn remove_fsm_timer(", "fn drop_fsm_timer(").replace("EXTRA", ""));
  let output = missing.judge();
  assert_eq!(output.status.code(), Some(2));
  assert_eq!(
    stderr_of(&output),
    "fsm-timer-scan-coverage: ExecutorState::remove_fsm_timer is defined 0 times under src, expected once\n"
  );
  let twice = TIMERS.replace("EXTRA", "");
  let repeated = Tree::new("repeated", &format!("{twice}\nmod again {{\n{twice}\n}}\n"));
  let output = repeated.judge();
  assert_eq!(output.status.code(), Some(2));
  assert_eq!(
    stderr_of(&output),
    "fsm-timer-scan-coverage: SharedTables::cancel_fsm_state_timer is defined 2 times under src, expected once\n"
  );
}

/// The kernel crate itself, looked up by name only: no path, file name or
/// visibility spelling of `fsm_timers.rs` is assumed.
#[test]
fn the_real_tree_resolves_both_methods() {
  let output = xtask_cli()
    .current_dir(repo_root())
    .args(["fsm-timer-scan-coverage", "--judge", "target/fsm-timer-scan-no-records"])
    .output()
    .unwrap();
  assert_eq!(output.status.code(), Some(2));
  assert_eq!(
    stderr_of(&output),
    "fsm-timer-scan-coverage: target/fsm-timer-scan-no-records/cancelling_an_absent_state_timer_needs_no_scan-none-0-\
     setup.json: No such file or directory (os error 2)\n"
  );
}

#[test]
fn the_domain_decides_each_check() {
  assert_eq!(MeasuredTest::ALL.map(|test| expected_rows(test, Method::CancelFsmStateTimer)), [0, 0, 3]);
  assert_eq!(MeasuredTest::ALL.map(|test| expected_rows(test, Method::RemoveFsmTimer)), [0, 0, 0]);
  assert_eq!(extra(5, 4), None);
  assert_eq!(extra(4, 4).map(Extra::count), Some(0));
  let iteration = |entries, body| Site::Iteration { line: 7, entries: added(entries), body };
  assert_eq!(scan(Rows::Counted { rows: 2 }, iteration(1, Some(added(3)))), Rows::Counted { rows: 5 });
  assert_eq!(scan(Rows::Counted { rows: 2 }, iteration(0, None)), Rows::Counted { rows: 2 });
  assert_eq!(scan(Rows::Counted { rows: 2 }, iteration(1, None)), Rows::Unmeasured { line: 7 });
  assert_eq!(scan(Rows::Unmeasured { line: 7 }, Site::Lookup { executions: added(1) }), Rows::Unmeasured { line: 7 });
  assert_eq!(scan(Rows::Counted { rows: u64::MAX }, Site::Lookup { executions: added(1) }), Rows::Counted {
    rows: u64::MAX,
  });
  let widest = [(3, 1, 1), (4, 1, 5), (5, 9, 5), (6, 2, 6)]
    .into_iter()
    .fold(Growth::Steady, |acc, (line, low, high)| compare(acc, line, added(low), added(high)));
  assert_eq!(
    grown(Method::RemoveFsmTimer, widest),
    Some(Finding::Grew { method: Method::RemoveFsmTimer, line: 4, low: 1, high: 5 })
  );
}
