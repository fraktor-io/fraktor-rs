// SPDX-License-Identifier: Apache-2.0
//! What `drop-isolated-local` finds in the fixtures, in the bugs of #4148 and outside its scope.
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const FORBIDDEN: &str = include_str!("ui/synthetic/drop-isolated-local/forbidden.rs");
const ALLOWED: &str = include_str!("ui/synthetic/drop-isolated-local/allowed.rs");
const FILE: &str = "crates/demo/kernel/src/stage.rs";
const OPERATOR: &str = "crates/stream/kernel/src/kernel/operators/stage.rs";

/// The findings in a checkout with `source` at `path`, as `(line, message)`.
fn findings(path: &str, source: &str) -> Vec<(usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("drop-isolated-local-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let options = Options { layout: Layout::Ng, rules: Some(vec!["drop-isolated-local".to_string()]) };
  let report = syn_check::run(&[root.join("crates")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty() && report.warnings.is_empty(), "{report:?}");
  report.violations.into_iter().map(|found| (found.position.line, found.message)).collect()
}

/// The findings in `source` as `<name> <operation>`, and as `<operator or callee> in <function>` for a comparison.
fn named(path: &str, source: &str) -> Vec<String> {
  let short = |message: &str| {
    let quoted: Vec<&str> = message.split('`').skip(1).step_by(2).collect();
    if quoted.contains(&"PartialEq") { quoted[..2].join(" in ") } else { format!("{} {}", quoted[0], quoted[4]) }
  };
  findings(path, source).iter().map(|(_, message)| short(message)).collect()
}

const NOTHING: [&str; 0] = [];

#[test]
fn each_marked_line_is_a_finding_and_no_other() {
  // `//~ a b` marks one finding each for `a` and `b`.
  let marked: Vec<(usize, &str)> = (1..)
    .zip(FORBIDDEN.lines())
    .filter_map(|(line, text)| Some((line, text.split_once("//~ ")?.1)))
    .flat_map(|(line, names)| names.split(' ').map(move |name| (line, name)))
    .collect();
  let found = findings(FILE, FORBIDDEN);
  let named: Vec<(usize, &str)> =
    found.iter().map(|(line, message)| (*line, message.split('`').nth(1).unwrap())).collect();
  assert_eq!(named, marked);
}

#[test]
fn guarded_and_harmless_functions_are_no_finding() {
  assert_eq!(findings(FILE, ALLOWED), []);
}

#[test]
fn the_messages_name_the_place_and_the_operation() {
  let source = "fn fail(error: ActorError) {\n  report(error.text());\n}\n";
  let message = "`error` of `fail` does not go into `UserValue::new` or `DropOneByOne` first, and `.text()` can panic";
  assert_eq!(findings(FILE, source), [(1, message.to_string())]);
  let source = "fn is_new<K: PartialEq>(key: &K, current: &K) -> bool {\n  key != current\n}\n";
  let message = "`!=` of `is_new` is not written inside a catcher, and the `PartialEq` of the user can panic";
  assert_eq!(findings(OPERATOR, source), [(2, message.to_string())]);
}

#[test]
fn only_production_code_that_can_reach_the_guards_is_in_scope() {
  for path in ["crates/demo/adaptor-std/src/a.rs", "crates/demo-testkit/bundle/src/testkit/a.rs", OPERATOR] {
    assert!(!findings(path, FORBIDDEN).is_empty(), "{path}");
  }
  for path in [
    "crates/demo/domain/src/a.rs",
    "crates/demo/port/src/a.rs",
    "crates/demo/kernel/src/a_test.rs",
    "crates/demo/kernel/src/tests/a.rs",
    "crates/demo/kernel/tests/a.rs",
    "crates/demo/kernel/benches/a.rs",
    "crates/demo/kernel/examples/a.rs",
    "crates/stream/kernel/src/kernel/operators/stage_test.rs",
  ] {
    assert_eq!(findings(path, FORBIDDEN), [], "{path}");
  }
}

/// The first site of #4148: the listener of a circuit breaker fails, and the text of its error panics.
#[test]
fn the_error_of_a_failed_listener_is_rejected_until_it_is_guarded() {
  let before = r#"
fn fail_task(executor: &dyn TaskExecutor, error: ActorError) {
  TaskReportPanic::of(move || {
    let message = error.text();
    let cause_type = error.cause_type();
    executor.report_task_failure(message.as_deref(), cause_type, Some(Box::new(error)));
  });
}
"#;
  assert_eq!(named(FILE, before), ["error .text()"]);
  // The fix of #4151.
  let after = r#"
fn fail_task(executor: &dyn TaskExecutor, error: ActorError) {
  TaskReportPanic::of(move || {
    let (message, cause_type, cause) = error.into_parts();
    executor.report_task_failure(message.as_deref(), cause_type, Some(cause));
  });
}
"#;
  assert_eq!(named(FILE, after), NOTHING);
  for guard in ["UserValue::new(error)", "DropOneByOne(Some(error))"] {
    let guarded = before
      .replace("    let message", &format!("    let error = {guard};\n    let message"))
      .replace("Box::new(error)", "cause");
    assert_eq!(named(FILE, &guarded), NOTHING, "{guard}");
  }
}

/// The second site of #4148: `settle_judged` fails with the error of `define_failure`, and `describe` shows it.
#[test]
fn the_error_of_a_failed_settlement_is_rejected_until_it_is_guarded() {
  let before = r#"
fn describe(failure: Result<ActorError, PanicPayload>) -> (Option<String>, &'static str, PanicPayload) {
  match failure {
    | Ok(error) => (error.text(), error.cause_type(), Box::new(error)),
    | Err(payload) => {
      let (cause_type, message) = describe_panic_payload(payload.as_ref());
      (message, cause_type, payload)
    },
  }
}
"#;
  assert_eq!(named(FILE, before), ["failure .text()"]);
  // The fix of #4151, and a guard in the arm.
  for after in [
    "error.into_parts()",
    "{\n      let error = UserValue::new(error);\n      (error.text(), error.cause_type(), Box::new(error.into_inner()))\n    }",
  ] {
    let after = before.replace("(error.text(), error.cause_type(), Box::new(error))", after);
    assert_eq!(named(FILE, &after), NOTHING);
  }
}

/// The third site of #4148: `require(maxWeight > 0)` fails while the function owns two functions of the user.
#[test]
fn the_functions_of_a_stage_are_rejected_until_each_has_a_guard() {
  let before = r#"
impl<T: Send + 'static, K: PartialEq + Send + 'static> GroupedAdjacentByWeightedStage<T, K> {
  fn from_functions(key: Box<KeyFn<T, K>>, max_weight: u64, cost: Box<CostFn<T>>) -> Self {
    assert!(max_weight > 0, "maxWeight must be greater than 0");
    Self { key: Arc::from(key), max_weight, cost: Arc::from(cost) }
  }
}
"#;
  assert_eq!(named(OPERATOR, before), ["key assert!", "cost assert!"]);
  let one_guard = before.replace("    assert!", "    let key = UserValue::new(key);\n    assert!");
  assert_eq!(named(OPERATOR, &one_guard), ["cost assert!"]);
  // The fix of #4152.
  let after = r#"
impl<T: Send + 'static, K: PartialEq + Send + 'static> GroupedAdjacentByWeightedStage<T, K> {
  fn from_functions(key: Box<KeyFn<T, K>>, max_weight: u64, cost: Box<CostFn<T>>) -> Self {
    let (key, cost) = (UserValue::new(Arc::from(key)), UserValue::new(Arc::from(cost)));
    assert!(max_weight > 0, "maxWeight must be greater than 0");
    Self { key, max_weight, cost }
  }
}
"#;
  assert_eq!(named(OPERATOR, after), NOTHING);
}

/// The fourth site of #4148: `K::ne` panics while `on_push` owns the key and the element.
#[test]
fn the_comparison_of_two_keys_is_rejected_until_it_is_written_in_a_catcher() {
  let before = r#"
impl<T: Send + 'static, K: PartialEq + Send + 'static> GroupedAdjacentInHandler<T, K> {
  fn starts_new_group(&self, key: &K, cost: u64) -> bool {
    match &self.current {
      | Some(current) => current != key || self.weight.saturating_add(cost) > self.stage.max_weight,
      | None => cost > self.stage.max_weight,
    }
  }
}
impl<T: Send + 'static, K: PartialEq + Send + 'static> InHandler for GroupedAdjacentInHandler<T, K> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.starts_new_group(&key, cost) {
      self.flush(cx)?;
    }
    pull_if_needed(cx)
  }
}
"#;
  assert_eq!(named(OPERATOR, before), ["!= in starts_new_group", "starts_new_group in on_push"]);
  let after = before
    .replace("-> bool", "-> Result<bool, StreamError>")
    .replace("current != key ||", "StreamError::catching(|| current != key)? ||")
    .replace("self.starts_new_group(&key, cost) {", "self.starts_new_group(&key, cost)? {");
  assert_eq!(named(OPERATOR, &after), NOTHING);
  // #4152 catches the panic around the call. That ends the finding at the call, and the comparison stays one.
  let around_the_call = before
    .replace("self.starts_new_group(&key, cost) {", "StreamError::catching(|| self.starts_new_group(&key, cost))? {");
  assert_eq!(named(OPERATOR, &around_the_call), ["!= in starts_new_group"]);
  // Without that catcher the call is a finding again, so the two forms never look the same.
  let without_the_catcher = around_the_call
    .replace("StreamError::catching(|| self.starts_new_group(&key, cost))? {", "self.starts_new_group(&key, cost) {");
  assert_eq!(named(OPERATOR, &without_the_catcher), ["!= in starts_new_group", "starts_new_group in on_push"]);
}

#[test]
fn a_call_counts_when_the_function_of_the_same_file_compares_outside_a_catcher() {
  let call = |callee: &str, body: &str| {
    named(OPERATOR, &format!("{callee}\nimpl<K: PartialEq> Stage<K> {{ fn run(&self) {{ {body}; }} }}\n"))
  };
  let compares = "fn is_new<K: PartialEq>(a: &K, b: &K) -> bool { a != b }";
  for body in ["is_new(a, b)", "self.is_new(a)", "Self::is_new(a, b)", "debug_assert!(is_new(a, b))"] {
    assert_eq!(call(compares, body), ["!= in is_new", "is_new in run"], "{body}");
  }
  for body in ["StreamError::catching(|| is_new(a, b))", "catch_unwind(|| self.is_new(a))", "other(a, b)", "f(is_new)"]
  {
    assert_eq!(call(compares, body), ["!= in is_new"], "{body}");
  }
  let catches = "fn is_new<K: PartialEq>(a: &K, b: &K) -> bool { StreamError::catching(|| a != b) }";
  let plain = "fn is_new(a: u64, b: u64) -> bool { a != b }";
  for callee in [catches, plain, ""] {
    assert_eq!(call(callee, "is_new(a, b)"), NOTHING, "{callee}");
  }
}

#[test]
fn a_comparison_counts_next_to_a_comparable_type_parameter_outside_a_catcher() {
  let compare = |bound: &str, body: &str| named(OPERATOR, &format!("fn run<K{bound}>(a: &K, b: &K) {{ {body}; }}\n"));
  for bound in [": PartialEq", ": Clone + Eq", ": cmp::PartialEq<K>"] {
    assert_eq!(compare(bound, "a == b"), ["== in run"], "{bound}");
  }
  assert_eq!(compare(": Ord", "a == b"), NOTHING);
  assert_eq!(named(OPERATOR, "fn run<K>(a: &K, b: &K) -> bool where K: PartialEq { a != b }\n"), ["!= in run"]);
  assert_eq!(compare(": PartialEq", "debug_assert!(a == b)"), ["== in run"]);
  assert_eq!(compare(": PartialEq", "a == b && a != b"), ["== in run", "!= in run"]);
  for catcher in [
    "catch_unwind(|| a == b)",
    "catch_unwind(AssertUnwindSafe(|| a == b))",
    "execution_host::ignore_unwind(|| a == b)",
    "run_user_code(|| a == b)",
    "StreamError::catching(|| { let is_same = a == b; is_same })",
    "TaskReportPanic::of(|| a == b)",
  ] {
    assert_eq!(compare(": PartialEq", catcher), NOTHING, "{catcher}");
  }
  for other in ["Report::of(|| a == b)", "catch_unwind(f)?; a == b", "a < b || a == b"] {
    assert_eq!(compare(": PartialEq", other), ["== in run"], "{other}");
  }
  // Another path, where most such comparisons are of plain values.
  assert_eq!(named(FILE, "fn run<K: PartialEq>(a: &K, b: &K) -> bool { a == b }\n"), NOTHING);
}

/// Each operation counts for a parameter without a guard, and its harmless neighbour does not.
#[test]
fn each_operation_that_can_panic_counts() {
  let run = |parameter: &str, body: &str| named(FILE, &format!("fn run<T>({parameter}) {{ {body}; }}\n"));
  for (operation, name) in [
    ("panic!()", "panic!"),
    ("core::panic!()", "panic!"),
    ("assert!(ok)", "assert!"),
    ("assert_eq!(a, b)", "assert_eq!"),
    ("assert_ne!(a, b)", "assert_ne!"),
    ("held.text()", ".text()"),
    ("(&held).to_string()", ".to_string()"),
    ("format!(\"{held}\")", "format!"),
    ("format!(\"{}\", held)", "format!"),
    ("format!(\"{x}\", x = held)", "format!"),
    ("format_args!(\"{held}\")", "format_args!"),
    ("write!(out, \"{}\", &held)", "write!"),
    ("writeln!(out, \"{held:?}\")", "writeln!"),
  ] {
    assert_eq!(run("held: T", operation), [format!("held {name}")], "{operation}");
    assert_eq!(run("held: T", &format!("let held = UserValue::new(held); {operation}")), NOTHING, "{operation}");
  }
  for operation in
    ["debug!(ok)", "debug_assert!(ok)", "text()", "other.text()", "other.to_string()", "format!(\"{other}\")", "f(1)"]
  {
    assert_eq!(run("held: T", operation), NOTHING, "{operation}");
  }
  // The text of any name counts where the parameter holds an `ActorError`, which a pattern may have renamed.
  assert_eq!(run("held: Option<ActorError>", "other.text()"), ["held .text()"]);
  assert_eq!(run("held: UserValue<ActorError>", "other.text()"), NOTHING);
}
