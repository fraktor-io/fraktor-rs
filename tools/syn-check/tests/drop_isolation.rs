// SPDX-License-Identifier: Apache-2.0
//! The ratchet of `drop-isolation.lock`, run with the real binary on a base and a candidate checkout (#4009).
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{self, Command},
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;

const LOCK: &str = "tools/syn-check/drop-isolation.lock";
const OWN_LOCK: &str = include_str!("../drop-isolation.lock");
const FILE: &str = "crates/demo/kernel/src/queue.rs";
const ROW: &str = "drop-isolated-field crates/demo/kernel/src/queue.rs";
const KIT: &str = "crates/demo-testkit/bundle/src/inbox.rs";
const KIT_ROW: &str = "testkit-assertion-drop crates/demo-testkit/bundle/src/inbox.rs";
const STAGE: &str = "crates/demo/kernel/src/stage.rs";
const STAGE_ROW: &str = "drop-isolated-local crates/demo/kernel/src/stage.rs";

const OPERATOR: &str = "crates/stream/kernel/src/kernel/operators/stage.rs";
const PAIR: &str = "crates/demo/kernel/src/pair.rs";

/// The rules whose rows name one issue, whatever the crate group is.
const ONE_ISSUE: [&str; 3] = ["drop-isolated-local", "drop-isolated-functions", "drop-isolated-unwind"];
const BURN_DOWN: &str = "#4157";

struct Sandbox(PathBuf);

/// The exit code, the messages of the errors and of the warnings, and the annotations on stderr.
type Outcome = (Option<i32>, Vec<String>, Vec<String>, String);

impl Sandbox {
  /// A base and a candidate checkout with these locks. `None` leaves the file out.
  fn new(base: Option<&str>, candidate: Option<&str>) -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let root =
      env::temp_dir().join(format!("drop-isolation-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    for (checkout, lock) in [("base", base), ("candidate", candidate)] {
      fs::create_dir_all(root.join(checkout).join("tools/syn-check")).unwrap();
      fs::create_dir_all(root.join(checkout).join("crates")).unwrap();
      if let Some(lock) = lock {
        fs::write(root.join(checkout).join(LOCK), lock).unwrap();
      }
    }
    Self(root)
  }

  /// Gives the candidate a file with `count` findings.
  fn file(self, path: &str, count: usize) -> Self {
    let path = self.0.join("candidate").join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let fields: String = (0..count).map(|index| format!("  f{index}: Vec<T>,\n")).collect();
    fs::write(path, format!("struct Queue<T> {{\n{fields}}}\n")).unwrap();
    self
  }

  /// Gives the candidate a test kit with `count` takers, each of which is a finding.
  fn kit(self, count: usize) -> Self {
    let path = self.0.join("candidate").join(KIT);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let takers: String = (0..count).map(|index| format!("  fn take{index}(&self) -> Option<T> {{ None }}\n")).collect();
    fs::write(path, format!("impl<T> Inbox<T> {{\n{takers}}}\n")).unwrap();
    self
  }

  /// Gives the candidate a function with `count` unguarded parameters, each of which is a finding.
  fn stage(self, count: usize) -> Self {
    let path = self.0.join("candidate").join(STAGE);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let params: String = (0..count).map(|index| format!("  p{index}: T,\n")).collect();
    fs::write(path, format!("fn new<T>(\n{params}) {{\n  assert!(ok);\n}}\n")).unwrap();
    self
  }

  /// Gives the candidate a file with this text.
  fn text(self, path: &str, text: &str) -> Self {
    let path = self.0.join("candidate").join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, text).unwrap();
    self
  }

  fn run(&self, args: &[&str], github: Option<&str>) -> process::Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_syn-check"));
    command
      .current_dir(self.0.join("candidate"))
      .args([
        "--rules",
        "drop-isolated-field,testkit-assertion-drop,drop-isolated-local,drop-isolated-functions,drop-isolated-unwind",
      ])
      .args(args);
    command.env_remove("GITHUB_ACTIONS");
    if let Some(value) = github {
      command.env("GITHUB_ACTIONS", value);
    }
    command.output().unwrap()
  }

  /// The outcome of the checker with these arguments before the paths.
  fn outcome(&self, args: &[&str]) -> Outcome {
    let output = self.run(args, None);
    let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_default();
    let messages = |kind: &str| {
      let found = report[kind].as_array().into_iter().flatten();
      found
        .map(|found| format!("{}: {}", found["path"].as_str().unwrap(), found["message"].as_str().unwrap()))
        .collect()
    };
    (output.status.code(), messages("violations"), messages("warnings"), String::from_utf8(output.stderr).unwrap())
  }

  /// The outcome when the checker of the base judges all crates of the candidate.
  fn judged(&self) -> Outcome {
    self.outcome(&["--cohesion-base-lock", "../base/tools/syn-check/cohesion.lock", "crates"])
  }
}

impl Drop for Sandbox {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).unwrap()
  }
}

fn row(count: u32) -> String {
  format!("# header\n\n{ROW} {count} #4089\n")
}

/// The findings of [`Sandbox::file`], each with `note` behind it.
fn found(count: usize, note: &str) -> Vec<String> {
  let message = "holds a collection of user values outside `DropOneByOne`";
  (0..count).map(|index| format!("{FILE}: field `f{index}` of `Queue` {message}{note}")).collect()
}

/// The findings of [`Sandbox::kit`], each with `note` behind it.
fn taken(count: usize, note: &str) -> Vec<String> {
  let message = "hands out user values outside `DropOneByOne`";
  (0..count).map(|index| format!("{KIT}: `take{index}` {message}{note}")).collect()
}

/// The findings of [`Sandbox::stage`], each with `note` behind it.
fn held(count: usize, note: &str) -> Vec<String> {
  let message = "does not go into `UserValue::new` or `DropOneByOne` first, and `assert!` can panic";
  (0..count).map(|index| format!("{STAGE}: `p{index}` of `new` {message}{note}")).collect()
}

fn at_lock(problem: &str) -> Vec<String> {
  vec![format!("{LOCK}: {problem}")]
}

#[test]
fn findings_without_a_row_overflow() {
  let none = (Some(1), found(2, ""), vec![], String::new());
  // A lock that is gone has no rows, and does not ask to be deleted.
  assert_eq!(Sandbox::new(None, None).file(FILE, 2).judged(), none);
  assert_eq!(Sandbox::new(Some(&row(2)), None).file(FILE, 2).judged(), none);
}

#[test]
fn findings_that_match_their_row_are_warnings() {
  let sandbox = Sandbox::new(Some(&row(2)), Some(&row(2))).file(FILE, 2);
  assert_eq!(sandbox.judged(), (Some(0), vec![], found(2, " (tracked in #4089)"), String::new()));
  // A lower row was tightened in the candidate.
  let tightened = Sandbox::new(Some(&row(2)), Some(&row(1))).file(FILE, 1);
  assert_eq!(tightened.judged(), (Some(0), vec![], found(1, " (tracked in #4089)"), String::new()));
}

#[test]
fn github_actions_gets_one_annotation_for_each_rule() {
  let sandbox = Sandbox::new(Some(&row(2)), Some(&row(2))).file(FILE, 2);
  let args = ["--format", "text", "--cohesion-base-lock", "../base/tools/syn-check/cohesion.lock", "crates"];
  for (github, annotation) in [
    (None, ""),
    (Some("false"), ""),
    (Some("true"), "::warning title=drop-isolated-field::tools/syn-check/drop-isolation.lock: 2 findings are left\n"),
  ] {
    let output = sandbox.run(&args, github);
    let text = String::from_utf8(output.stdout).unwrap();
    assert_eq!(output.status.code(), Some(0), "{text}");
    assert_eq!(text.matches("warning[drop-isolated-field]: field `f").count(), 2, "{text}");
    assert!(text.contains("warnings by rule: drop-isolated-field=2\n"), "{text}");
    assert_eq!(String::from_utf8(output.stderr).unwrap(), annotation);
  }
  // No finding is left, so there is nothing to annotate.
  let clean = Sandbox::new(None, None).file(FILE, 0);
  assert_eq!(clean.run(&["crates"], Some("true")).stderr, b"");
}

#[test]
fn more_findings_than_the_row_are_growth() {
  let sandbox = Sandbox::new(Some(&row(2)), Some(&row(2))).file(FILE, 3);
  assert_eq!(sandbox.judged(), (Some(1), found(3, " (3 findings, the lock has 2)"), vec![], String::new()));
}

#[test]
fn fewer_findings_than_the_row_tighten_it() {
  let sandbox = Sandbox::new(Some(&row(2)), Some(&row(2))).file(FILE, 1);
  let errors = at_lock(&format!("row `{FILE} 2` has 1 findings left"));
  assert_eq!(sandbox.judged(), (Some(1), errors, found(1, " (tracked in #4089)"), String::new()));
}

#[test]
fn a_row_without_a_finding_is_stale() {
  let errors = at_lock(&format!("row `{FILE} 2` has no finding left"));
  let stale = (Some(1), errors, vec![], String::new());
  let sandbox = Sandbox::new(Some(&row(2)), Some(&row(2)));
  assert_eq!(sandbox.judged(), stale, "the file is gone");
  assert_eq!(sandbox.file(FILE, 0).judged(), stale, "the file is clean");
}

#[test]
fn a_row_that_the_base_does_not_have_is_new() {
  let errors = at_lock(&format!("row `{FILE} 2` is absent from the base lock"));
  let new = (Some(1), errors, found(2, " (tracked in #4089)"), String::new());
  assert_eq!(Sandbox::new(None, Some(&row(2))).file(FILE, 2).judged(), new);
  assert_eq!(Sandbox::new(Some("# header\n"), Some(&row(2))).file(FILE, 2).judged(), new);
}

#[test]
fn a_row_above_the_base_is_raised() {
  let sandbox = Sandbox::new(Some(&row(1)), Some(&row(2))).file(FILE, 2);
  let errors = at_lock(&format!("row `{FILE} 2` is above the 1 of the base lock"));
  assert_eq!(sandbox.judged(), (Some(1), errors, found(2, " (tracked in #4089)"), String::new()));
}

#[test]
fn a_lock_without_rows_asks_to_be_deleted() {
  let sandbox = Sandbox::new(Some(&row(1)), Some("# header\n")).file(FILE, 0);
  assert_eq!(sandbox.judged(), (Some(0), vec![], at_lock("no row is left"), String::new()));
  let output = sandbox.run(&["--format", "text", "crates"], Some("true"));
  let text = String::from_utf8(output.stdout).unwrap();
  assert!(text.contains(&format!("{LOCK}:1:1: warning[empty-drop-isolation-lock]: no row is left\n")), "{text}");
  let annotation = format!("::warning title=empty-drop-isolation-lock::{LOCK}: no row is left, delete it\n");
  assert_eq!(String::from_utf8(output.stderr).unwrap(), annotation);
}

#[test]
fn a_scan_of_one_crate_leaves_the_rows_of_the_others_alone() {
  let other = "drop-isolated-field crates/other/kernel/src/a.rs 1 #4091\n";
  let lock = format!("{}{other}", row(2));
  let sandbox = Sandbox::new(Some(&lock), Some(&lock)).file(FILE, 2).file("crates/other/kernel/src/a.rs", 0);
  let args = ["--cohesion-base-lock", "../base/tools/syn-check/cohesion.lock", "crates/demo"];
  assert_eq!(sandbox.outcome(&args).0, Some(0));
  let errors = at_lock("row `crates/other/kernel/src/a.rs 1` has no finding left");
  assert_eq!(sandbox.judged(), (Some(1), errors.clone(), found(2, " (tracked in #4089)"), String::new()));
  // No scan visits a crate that was deleted, so every scan reports its rows.
  fs::remove_dir_all(sandbox.0.join("candidate/crates/other")).unwrap();
  assert_eq!(sandbox.outcome(&args), (Some(1), errors, found(2, " (tracked in #4089)"), String::new()));
}

#[test]
fn the_checker_of_the_base_skips_the_rows_of_a_later_rule() {
  let lock = format!("later-rule crates/demo/kernel/src/other.rs 1 #1\n{}", row(1));
  let sandbox = Sandbox::new(Some(&row(1)), Some(&lock)).file(FILE, 1);
  assert_eq!(sandbox.judged(), (Some(0), vec![], found(1, " (tracked in #4089)"), String::new()));
  // A lock with such rows only is not empty.
  let later = Sandbox::new(None, Some("later-rule crates/demo/kernel/src/other.rs 1 #1\n")).file(FILE, 0);
  assert_eq!(later.judged(), (Some(0), vec![], vec![], String::new()));
}

/// Each verdict for `testkit-assertion-drop`, whose rows stand next to those of the other rule.
#[test]
fn the_rows_of_the_test_kit_rule_follow_the_same_ratchet() {
  let lock = |count: u32| format!("{}{KIT_ROW} {count} #4091\n", row(1));
  let judged = |base: &str, candidate: &str, count| {
    let (code, errors, warnings, stderr) = Sandbox::new(Some(base), Some(candidate)).file(FILE, 1).kit(count).judged();
    assert_eq!(stderr, "");
    (code, errors, warnings)
  };
  let tracked = |count| [found(1, " (tracked in #4089)"), taken(count, " (tracked in #4091)")].concat();
  assert_eq!(judged(&lock(2), &lock(2), 2), (Some(0), vec![], tracked(2)), "clean");
  assert_eq!(judged(&row(1), &row(1), 2), (Some(1), taken(2, ""), tracked(0)), "overflow");
  let growth = taken(3, " (3 findings, the lock has 2)");
  assert_eq!(judged(&lock(2), &lock(2), 3), (Some(1), growth, tracked(0)), "growth");
  let left = at_lock(&format!("row `{KIT} 2` has 1 findings left"));
  assert_eq!(judged(&lock(2), &lock(2), 1), (Some(1), left, tracked(1)), "tighten");
  let stale = at_lock(&format!("row `{KIT} 2` has no finding left"));
  assert_eq!(judged(&lock(2), &lock(2), 0), (Some(1), stale, tracked(0)), "stale");
  let new = at_lock(&format!("row `{KIT} 2` is absent from the base lock"));
  assert_eq!(judged(&row(1), &lock(2), 2), (Some(1), new, tracked(2)), "new");
  let raised = at_lock(&format!("row `{KIT} 2` is above the 1 of the base lock"));
  assert_eq!(judged(&lock(1), &lock(2), 2), (Some(1), raised, tracked(2)), "raised");

  let annotated = Sandbox::new(Some(&lock(2)), Some(&lock(2))).file(FILE, 1).kit(2);
  let args = ["--cohesion-base-lock", "../base/tools/syn-check/cohesion.lock", "crates"];
  let annotation = |rule: &str, count| format!("::warning title={rule}::{LOCK}: {count} findings are left\n");
  assert_eq!(
    String::from_utf8(annotated.run(&args, Some("true")).stderr).unwrap(),
    annotation("drop-isolated-field", 1) + &annotation("testkit-assertion-drop", 2)
  );
}

/// Each verdict for `drop-isolated-local`, whose rows stand behind those of the other two rules.
#[test]
fn the_rows_of_the_local_rule_follow_the_same_ratchet() {
  let lock = |count: u32| format!("{}{STAGE_ROW} {count} #4157\n", row(1));
  let judged = |base: &str, candidate: &str, count| {
    let sandbox = Sandbox::new(Some(base), Some(candidate)).file(FILE, 1).stage(count);
    let (code, errors, warnings, stderr) = sandbox.judged();
    assert_eq!(stderr, "");
    (code, errors, warnings)
  };
  let tracked = |count| [found(1, " (tracked in #4089)"), held(count, " (tracked in #4157)")].concat();
  assert_eq!(judged(&lock(2), &lock(2), 2), (Some(0), vec![], tracked(2)), "clean");
  assert_eq!(judged(&row(1), &row(1), 2), (Some(1), held(2, ""), tracked(0)), "overflow");
  let growth = held(3, " (3 findings, the lock has 2)");
  assert_eq!(judged(&lock(2), &lock(2), 3), (Some(1), growth, tracked(0)), "growth");
  let left = at_lock(&format!("row `{STAGE} 2` has 1 findings left"));
  assert_eq!(judged(&lock(2), &lock(2), 1), (Some(1), left, tracked(1)), "tighten");
  let stale = at_lock(&format!("row `{STAGE} 2` has no finding left"));
  assert_eq!(judged(&lock(2), &lock(2), 0), (Some(1), stale, tracked(0)), "stale");
  let new = at_lock(&format!("row `{STAGE} 2` is absent from the base lock"));
  assert_eq!(judged(&row(1), &lock(2), 2), (Some(1), new, tracked(2)), "new");
  let raised = at_lock(&format!("row `{STAGE} 2` is above the 1 of the base lock"));
  assert_eq!(judged(&lock(1), &lock(2), 2), (Some(1), raised, tracked(2)), "raised");

  let annotated = Sandbox::new(Some(&lock(2)), Some(&lock(2))).file(FILE, 1).stage(2);
  let args = ["--cohesion-base-lock", "../base/tools/syn-check/cohesion.lock", "crates"];
  let annotation = |rule: &str, count| format!("::warning title={rule}::{LOCK}: {count} findings are left\n");
  assert_eq!(
    String::from_utf8(annotated.run(&args, Some("true")).stderr).unwrap(),
    annotation("drop-isolated-field", 1) + &annotation("drop-isolated-local", 2)
  );
}

/// The row of a comparison whose caller has the catcher does not cover the same file without that catcher (#4178).
#[test]
fn a_row_does_not_hide_a_caller_that_loses_its_catcher() {
  let with_catcher = "impl<K: PartialEq> Stage<K> {\n  fn is_new(&self, key: &K) -> bool { *key != self.current }\n  fn on_push(&self) { StreamError::catching(|| self.is_new(&key)); }\n}\n";
  let without_catcher = with_catcher.replace("StreamError::catching(|| self.is_new(&key))", "self.is_new(&key)");
  let lock = format!("drop-isolated-local {OPERATOR} 1 #4157\n");
  let judged = |text: &str| Sandbox::new(Some(&lock), Some(&lock)).text(OPERATOR, text).judged();
  let compares = "`!=` of `is_new` is not written inside a catcher, and the `PartialEq` of the user can panic";
  let calls = "`is_new` of `on_push` is not called inside a catcher, and the `PartialEq` of the user in it can panic";
  let covered = vec![format!("{OPERATOR}: {compares} (tracked in #4157)")];
  assert_eq!(judged(with_catcher), (Some(0), vec![], covered, String::new()));
  let note = "(2 findings, the lock has 1)";
  let growth = vec![format!("{OPERATOR}: {compares} {note}"), format!("{OPERATOR}: {calls} {note}")];
  assert_eq!(judged(&without_catcher), (Some(1), growth, vec![], String::new()));
}

/// The rows of `drop-isolated-functions` and `drop-isolated-unwind` stand behind the others.
#[test]
fn the_rows_of_the_side_by_side_and_the_unwind_rule_follow_the_same_ratchet() {
  let functions = "struct Pair {\n  f: Box<dyn Fn()>,\n  g: Box<dyn Fn()>,\n}\n";
  let unwinds = "fn run(f: impl FnOnce(), g: impl FnOnce()) {\n  resume_unwind(failure);\n}\n";
  for (rule, two) in [("drop-isolated-functions", functions), ("drop-isolated-unwind", unwinds)] {
    let row = |count: u32| format!("{rule} {PAIR} {count} {BURN_DOWN}\n");
    let judged = |base: &str, candidate: &str, text: &str| {
      let (code, errors, warnings, _) = Sandbox::new(Some(base), Some(candidate)).text(PAIR, text).judged();
      (code, errors.len(), warnings.len(), errors.into_iter().find(|error| error.starts_with(LOCK)))
    };
    let at_lock = |problem: &str| Some(format!("{LOCK}: row `{PAIR} {problem}"));
    assert_eq!(judged(&row(2), &row(2), two), (Some(0), 0, 2, None), "{rule}: clean");
    assert_eq!(judged("# header\n", "# header\n", two), (Some(1), 2, 1, None), "{rule}: overflow");
    assert_eq!(judged(&row(1), &row(1), two), (Some(1), 2, 0, None), "{rule}: growth");
    let stale = at_lock("2` has no finding left");
    assert_eq!(judged(&row(2), &row(2), "struct Pair;\n"), (Some(1), 1, 0, stale), "{rule}: stale");
    let raised = at_lock("2` is above the 1 of the base lock");
    assert_eq!(judged(&row(1), &row(2), two), (Some(1), 1, 2, raised), "{rule}: raised");
    let annotated = Sandbox::new(Some(&row(2)), Some(&row(2))).text(PAIR, two);
    let args = ["--cohesion-base-lock", "../base/tools/syn-check/cohesion.lock", "crates"];
    let annotation = format!("::warning title={rule}::{LOCK}: 2 findings are left\n");
    assert_eq!(String::from_utf8(annotated.run(&args, Some("true")).stderr).unwrap(), annotation);
  }
}

#[test]
fn a_malformed_row_stops_the_run() {
  for bad in [
    format!("{ROW} 2"),
    format!("{ROW} 0 #4089"),
    format!("{ROW} 2 4089"),
    format!("{ROW} 2 #0"),
    format!("{ROW} 2 #4089 more"),
    "drop-isolated-field tools/a.rs 1 #4089".to_string(),
    "drop-isolated-field crates/../a.rs 1 #4089".to_string(),
    format!("{ROW} 1 #4089\n{ROW} 1 #4089"),
  ] {
    let (code, _, _, stderr) = Sandbox::new(None, Some(&bad)).file(FILE, 1).judged();
    let line = bad.lines().count();
    assert_eq!(code, Some(2), "{bad}");
    assert!(stderr.starts_with(&format!("syn-check: {LOCK}: line {line}: expected one row")), "{stderr}");
  }
}

/// CI runs the binary of the base commit without an option, so the rows inside the binary are the base.
#[test]
fn the_rows_inside_the_binary_are_the_base() {
  let sandbox = Sandbox::new(None, Some(&row(2))).file(FILE, 2);
  let errors = at_lock(&format!("row `{FILE} 2` is absent from the base lock"));
  assert_eq!(sandbox.outcome(&["crates"]), (Some(1), errors, found(2, " (tracked in #4089)"), String::new()));
  let Some(own) = OWN_LOCK.lines().find(|line| line.starts_with("drop-isolated-field ")) else { return };
  let fields: Vec<&str> = own.split(' ').collect();
  let count: usize = fields[2].parse().unwrap();
  let known = Sandbox::new(None, Some(own)).file(fields[1], count);
  let (code, errors, warnings, _) = known.outcome(&["crates"]);
  assert_eq!((code, errors, warnings.len()), (Some(0), vec![], count));
  let raised = own.replace(&format!(" {count} #"), &format!(" {} #", count + 1));
  let (code, errors, ..) = Sandbox::new(None, Some(&raised)).file(fields[1], count + 1).outcome(&["crates"]);
  assert_eq!(code, Some(1));
  assert!(errors[0].ends_with(&format!("is above the {count} of the base lock")), "{errors:?}");
}

#[test]
fn each_row_names_the_burn_down_issue_of_its_crate_group() {
  for own in OWN_LOCK.lines().filter(|line| !line.starts_with('#')) {
    let fields: Vec<&str> = own.split(' ').collect();
    let group = Path::new(fields[1]).iter().nth(1).unwrap().to_str().unwrap();
    if ONE_ISSUE.contains(&fields[0]) {
      assert_eq!(fields[3], BURN_DOWN, "{own}");
      continue;
    }
    let issue = match group.split('-').next().unwrap() {
      | "actor" | "coordination" => "#4089",
      | "remote" | "cluster" | "discovery" | "edge" => "#4090",
      | "stream" => "#4091",
      | "persistence" => "#4092",
      | _ => panic!("no burn-down issue for {own}"),
    };
    assert_eq!(fields[3], issue, "{own}");
  }
}
