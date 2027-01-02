// SPDX-License-Identifier: Apache-2.0
//! What `drop-isolated-unwind` finds in the fixtures, in the functions of #4178 and outside its scope.
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const FORBIDDEN: &str = include_str!("ui/synthetic/drop-isolated-unwind/forbidden.rs");
const ALLOWED: &str = include_str!("ui/synthetic/drop-isolated-unwind/allowed.rs");
const FILE: &str = "crates/demo/kernel/src/stage.rs";

/// The findings in a checkout with `source` at `path`, as `(line, message)`.
fn findings(path: &str, source: &str) -> Vec<(usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("drop-isolated-unwind-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let options = Options { layout: Layout::Ng, rules: Some(vec!["drop-isolated-unwind".to_string()]) };
  let report = syn_check::run(&[root.join("crates")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty() && report.warnings.is_empty(), "{report:?}");
  report.violations.into_iter().map(|found| (found.position.line, found.message)).collect()
}

/// The findings in `source` as `<name> <operation>`.
fn named(source: &str) -> Vec<String> {
  let short = |message: &str| {
    let quoted: Vec<&str> = message.split('`').skip(1).step_by(2).collect();
    format!("{} {}", quoted[0], quoted[4])
  };
  findings(FILE, source).iter().map(|(_, message)| short(message)).collect()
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
fn the_messages_name_the_first_operation() {
  let source = "fn run(f: impl FnOnce()) {\n  a.catch_send(b, c);\n  resume_unwind(failure);\n}\n";
  let message = "`f` of `run` does not go into `UserValue::new` or `DropOneByOne` first, and `.catch_send()` can panic";
  assert_eq!(findings(FILE, source), [(1, message.to_string())]);
}

#[test]
fn only_production_code_that_can_reach_the_guards_is_in_scope() {
  for path in ["crates/demo/adaptor-std/src/a.rs", "crates/demo-testkit/bundle/src/testkit/a.rs"] {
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
  ] {
    assert_eq!(findings(path, FORBIDDEN), [], "{path}");
  }
}

/// `lent_message.rs` of #4178: the `Clone` of a shared message panics while `f` was not called yet.
#[test]
fn the_reader_of_a_lent_message_is_rejected_until_it_is_guarded() {
  let before = r#"
impl<'a, T: 'static> LentMessage<'a, T> {
  pub(crate) fn read<U: 'static, R>(&self, f: impl FnOnce(&U) -> R) -> Option<R> {
    if let Some(message) = self.view::<U>() {
      return Some(f(message));
    }
    let boxed = UserValue::new(shared.cast.copy(&shared.message)?);
    let boxed: &dyn Any = &*boxed;
    boxed.downcast_ref::<U>().map(f)
  }
}
"#;
  assert_eq!(named(before), ["f .copy()"]);
  let after = before
    .replace("    if let Some(message)", "    let f = UserValue::new(f);\n    if let Some(message)")
    .replace("f(message)", "(f.into_inner())(message)")
    .replace(".map(f)", ".map(f.into_inner())");
  assert_eq!(named(&after), NOTHING);
}

/// `routed_endpoint.rs` of #4178: a closure owns the message, and the sender may end without a call of it.
#[test]
fn the_message_of_a_routed_send_is_rejected_until_it_is_guarded() {
  let before = r#"
impl RoutedEndpoint {
  fn send_started(&self, recipient: &ActorRef, message: Message, sender: ActorRef) -> Result<(), ActorError> {
    let message = message.without_routing_head();
    recipient.catch_send(&self.head_mailbox, || {
      self.head_mailbox.addressed(Envelope::without_recipient(message, sender), recipient)
    });
    Ok(())
  }
}
"#;
  assert_eq!(named(before), ["message .catch_send()"]);
  let after = before
    .replace("= message.without_routing_head()", "= UserValue::new(message.without_routing_head())")
    .replace("(message, sender)", "(message.into_inner(), sender)");
  assert_eq!(named(&after), NOTHING);
}

/// `routed_endpoint.rs` of #4224: the send is a helper that gets the message in a guard, takes it out to verify it, and has
/// to wrap it again. Without that line the closure owns the raw message, and no parameter does.
#[test]
fn the_message_of_a_split_routed_send_is_rejected_until_it_is_wrapped_again() {
  let after = r#"
impl RoutedEndpoint {
  pub(crate) fn send_message(&self, recipient: &ActorRef, message: Message, sender: ActorRef) {
    let message = UserValue::new(message);
    if let Err(error) = self.send_started(recipient, message, sender) {
      resume_panic(Box::new(error));
    }
  }
  fn send_started(&self, recipient: &ActorRef, message: UserValue<Message>, sender: ActorRef) -> Result<(), ActorError> {
    let message = if Self::is_of_management_type(&message) {
      match recipient.verified(&self.head_mailbox, message.into_inner()) {
        | Some(message) if Self::is_of_management_type(&message) => message,
        | Some(message) => message.for_routing_head(),
        | None => return Ok(()),
      }
    } else {
      message.into_inner().without_routing_head()
    };
    let message = UserValue::new(message);
    recipient.catch_send(&self.head_mailbox, || {
      self.head_mailbox.addressed(Envelope::without_recipient(message.into_inner(), sender), recipient)
    });
    Ok(())
  }
}
"#;
  assert_eq!(named(after), NOTHING);
  // The wrapper goes, or it comes behind what can panic.
  let wrapper = "    let message = UserValue::new(message);\n    recipient";
  assert_eq!(named(&after.replace(wrapper, "    recipient")), ["message .catch_send()"]);
  let late = after
    .replace(wrapper, "    recipient")
    .replace("    Ok(())", "    let message = UserValue::new(message);\n    Ok(())");
  assert_eq!(named(&late), ["message .catch_send()"]);
  // The helper takes the raw message, and the guard of its caller ends at the call.
  let split = after
    .replace(
      "self.send_started(recipient, message, sender)",
      "self.send_started(recipient, message.into_inner(), sender)",
    )
    .replace("message: UserValue<Message>", "message: Message")
    .replace("message.into_inner().without", "message.without")
    .replace("mailbox, message.into_inner())", "mailbox, message)");
  assert_eq!(named(&split), ["message .catch_send()"]);
}

/// `fraktor_spec.rs` of #4178: the time has run out while the body was not called, and the guard takes its result only.
#[test]
fn the_body_of_a_timed_block_is_rejected_until_it_is_guarded() {
  let before = r#"
impl FraktorSpec {
  pub fn within_range<T>(&mut self, min: Duration, body: impl FnOnce(&mut Self) -> T) -> T {
    assert!(self.remaining() >= min, "required min time {min:?} not possible");
    let mut value = DropOneByOne(Some(body(self)));
    value.take().expect("nobody else takes the value")
  }
}
"#;
  assert_eq!(named(before), ["body assert!"]);
  let after = before
    .replace("    assert!", "    let body = UserValue::new(body);\n    assert!")
    .replace("body(self)", "(body.into_inner())(self)");
  assert_eq!(named(&after), NOTHING);
}

/// `test_probe_impl.rs` of #4178: the failure of the closure is thrown again while the closure is still there.
#[test]
fn the_closures_of_a_probe_are_rejected_until_each_is_guarded() {
  let before = r#"
impl<M> TestProbeImpl<M> {
  fn within_for<T>(&self, min: Duration, max: Duration, f: impl FnOnce() -> T) -> T {
    let result = catch_unwind(AssertUnwindSafe(f));
    DropOneByOne(Some(result.unwrap_or_else(|failure| resume_unwind(failure)))).take()
  }
  fn await_assert_for<T>(&self, stop: Instant, mut assertion: impl FnMut() -> T) -> T {
    loop {
      match catch_unwind(AssertUnwindSafe(&mut assertion)) {
        | Ok(value) => return value,
        | Err(failure) => {
          if stop <= Instant::now() {
            resume_unwind(failure);
          }
        },
      }
    }
  }
}
"#;
  assert_eq!(named(before), ["f resume_unwind()", "assertion resume_unwind()"]);
  let after = before
    .replace("    let result = ", "    let f = UserValue::new(f);\n    let result = ")
    .replace("AssertUnwindSafe(f)", "AssertUnwindSafe(f.into_inner())")
    .replace("    loop {", "    let mut assertion = UserValue::new(assertion);\n    loop {");
  assert_eq!(named(&after), NOTHING);
}

/// Nobody has called the closure when the `Clone` panics, so its guard does not exist yet.
#[test]
fn a_guard_in_an_uncalled_closure_is_rejected_until_it_is_in_front() {
  let before = r#"
fn run<T: Clone>(value: &T, f: impl FnOnce()) {
  let task = move || { let f = UserValue::new(f); (f.into_inner())() };
  value.clone();
  drop(task);
}
"#;
  assert_eq!(named(before), ["f .clone()"]);
  let after = before.replace("move || { let f = UserValue::new(f);", "{ let f = UserValue::new(f); move ||");
  assert_eq!(named(&after), NOTHING);
}

/// The same for a future that nobody has polled when the `Clone` panics.
#[test]
fn a_guard_in_an_unpolled_future_is_rejected_until_it_is_in_front() {
  let before = r#"
fn run<T: Clone>(value: &T, f: impl FnOnce()) {
  let task = async move { let f = UserValue::new(f); (f.into_inner())() };
  value.clone();
  drop(task);
}
"#;
  assert_eq!(named(before), ["f .clone()"]);
  let after = before
    .replace("async move { let f = UserValue::new(f);", "{ let f = UserValue::new(f); async move {")
    .replace("() };", "() } };");
  assert_eq!(named(&after), NOTHING);
}

/// The `Clone` runs before the guard gets its result, and the original has none.
#[test]
fn a_guard_around_a_clone_does_not_count_for_the_original() {
  let before = "fn run<T: Clone>(value: T) { let copy = UserValue::new(value.clone()); keep(copy, value); }";
  assert_eq!(named(before), ["value .clone()"]);
  let after = before.replace("{ let copy", "{ let value = UserValue::new(value); let copy");
  assert_eq!(named(&after), NOTHING);
}

/// `trigger` may panic before anybody calls `task`, so the guard in `task` says nothing about it.
#[test]
fn a_guard_counts_only_for_the_closure_that_it_is_in() {
  let run = |task: &str, trigger: &str| {
    named(&format!(
      "fn run<T: Clone>(value: &T, f: impl FnOnce()) {{ let task = move || {{ let f = UserValue::new(f); {task} }}; {trigger} drop(task); }}"
    ))
  };
  assert_eq!(run("", "let trigger = move || value.clone(); trigger();"), ["f .clone()"]);
  assert_eq!(run("", "let trigger = async move { value.clone() }; poll(trigger);"), ["f .clone()"]);
  assert_eq!(run("value.clone();", ""), NOTHING);
  assert_eq!(run("let trigger = move || value.clone(); trigger();", ""), NOTHING);
}

/// The `Clone` panics while `f` has no guard yet.
#[test]
fn a_guard_counts_only_for_what_comes_behind_it() {
  let run = |body: &str| named(&format!("fn run<T: Clone>(value: &T, f: impl FnOnce()) {{ {body} }}"));
  let (clone, guard) = ("let copy = value.clone();", "let f = UserValue::new(f);");
  assert_eq!(run(&format!("{clone} {guard}")), ["f .clone()"]);
  assert_eq!(run(&format!("{guard} {clone}")), NOTHING);
  assert_eq!(run(&format!("{clone} {guard} resume_unwind(failure);")), ["f .clone()"]);
  assert_eq!(run(&format!("{guard} {clone} resume_unwind(failure);")), NOTHING);
}

/// A closure in the argument of a guard runs behind the guard only when the guard gets the closure itself.
#[test]
fn a_closure_that_runs_in_the_argument_of_a_guard_has_no_guard_yet() {
  let run = |argument: &str| {
    named(&format!("fn run<T: Clone>(value: &T, f: impl FnOnce()) {{ let held = UserValue::new({argument}); }}"))
  };
  let closure = "move || { value.clone(); f }";
  let future = "async move { value.clone(); f }";
  for called in [
    format!("({closure})()"),
    format!("(({closure}))()"),
    format!("Some(({closure})())"),
    format!("build({closure})"),
    format!("Some(1).map({closure})"),
    format!("{future}.await"),
    format!("block_on({future})"),
  ] {
    assert_eq!(run(&called), ["f .clone()"], "{called}");
  }
  for held in [
    closure.to_string(),
    format!("({closure})"),
    format!("Some({closure})"),
    format!("Arc::new({closure})"),
    format!("Box::new({closure}) as Box<dyn FnOnce()>"),
    format!("(1, {closure})"),
    format!("DropOneByOne(Some(Box::pin({future})))"),
    format!("move || ({closure})()"),
  ] {
    assert_eq!(run(&held), NOTHING, "{held}");
  }
}
