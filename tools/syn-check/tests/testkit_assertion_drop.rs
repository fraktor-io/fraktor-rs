// SPDX-License-Identifier: Apache-2.0
//! What `testkit-assertion-drop` finds in the fixtures, in past bugs and outside its scope (#4009).
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const FORBIDDEN: &str = include_str!("ui/synthetic/testkit-assertion-drop/forbidden.rs");
const ALLOWED: &str = include_str!("ui/synthetic/testkit-assertion-drop/allowed.rs");
const KIT: &str = "crates/demo-testkit/bundle/src/probe.rs";

/// The findings in a checkout with `source` at `path`, as `(line, message)`.
fn findings(path: &str, source: &str) -> Vec<(usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("testkit-assertion-drop-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, source).unwrap();
  let options = Options { layout: Layout::Ng, rules: Some(vec!["testkit-assertion-drop".to_string()]) };
  let report = syn_check::run(&[root.join("crates")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty() && report.warnings.is_empty(), "{report:?}");
  report.violations.into_iter().map(|found| (found.position.line, found.message)).collect()
}

/// The functions or parameters that the findings in `source` name first.
fn named(source: &str) -> Vec<String> {
  findings(KIT, source).iter().map(|(_, message)| message.split('`').nth(1).unwrap().to_string()).collect()
}

#[test]
fn each_marked_line_is_a_finding_and_no_other() {
  // `//~ a b` marks one finding each for `a` and `b`.
  let marked: Vec<(usize, &str)> = (1..)
    .zip(FORBIDDEN.lines())
    .filter_map(|(line, text)| Some((line, text.split_once("//~ ")?.1)))
    .flat_map(|(line, names)| names.split(' ').map(move |name| (line, name)))
    .collect();
  let found = findings(KIT, FORBIDDEN);
  let named: Vec<(usize, &str)> =
    found.iter().map(|(line, message)| (*line, message.split('`').nth(1).unwrap())).collect();
  assert_eq!(named, marked);
}

#[test]
fn each_check_has_its_own_message() {
  let found: Vec<String> = findings(KIT, FORBIDDEN).into_iter().map(|(_, message)| message).collect();
  for expected in [
    "`next_signal` hands out user values outside `DropOneByOne`",
    "`expected` of `expect_next` does not go into `UserValue::new` or `DropOneByOne` first, and the body can panic",
    "`fish_for_message` collects user values outside `DropOneByOne` and can panic",
  ] {
    assert!(found.iter().any(|message| message == expected), "{expected}: {found:?}");
  }
}

#[test]
fn guarded_and_harmless_functions_are_no_finding() {
  assert_eq!(findings(KIT, ALLOWED), []);
}

#[test]
fn only_production_code_of_the_kits_is_in_scope() {
  for path in [
    "crates/stream-testkit/bundle/src/testkit/probe.rs",
    "crates/actor-testkit-typed/bundle/src/lib.rs",
    "crates/persistence-tck/bundle/src/journal_tck.rs",
    "crates/demo-testkit/adaptor-std/src/a.rs",
  ] {
    assert!(!findings(path, FORBIDDEN).is_empty(), "{path}");
  }
  for path in [
    "crates/stream/kernel/src/testkit/probe.rs",
    "crates/testkit/bundle/src/a.rs",
    "crates/demo-testkit-extra/bundle/src/a.rs",
    "crates/demo-testkit/bundle/src/a_test.rs",
    "crates/demo-testkit/bundle/src/tests/a.rs",
    "crates/demo-testkit/bundle/tests/a.rs",
    "crates/demo-testkit/bundle/benches/a.rs",
    "crates/demo-testkit/bundle/examples/a.rs",
  ] {
    assert_eq!(findings(path, FORBIDDEN), [], "{path}");
  }
}

/// Every token of the list makes a function panic, alone and inside the input of another macro.
#[test]
fn each_panicking_token_counts() {
  for token in [
    "panic!()",
    "assert!(ok)",
    "assert_eq!(a, b)",
    "assert_ne!(a, b)",
    "unreachable!()",
    "a.expect(\"b\")",
    "a.unwrap()",
    "core::panic!()",
    "log!(a.unwrap())",
    "matches!(a, Some(b) if b.unwrap())",
    "matches!(a, Some(b) if panic!())",
  ] {
    let source = format!("fn expect_it<T>(expected: T) {{ {token}; }}\n");
    assert_eq!(named(&source), ["expected"], "{token}");
  }
  for token in ["a.unwrap_or(b)", "a.expect_err(b)", "debug!(a)", "expect(a)", "matches!(a, Some(unwrap))"] {
    assert_eq!(named(&format!("fn expect_it<T>(expected: T) {{ {token}; }}\n")), [""; 0], "{token}");
  }
}

/// #3993: an effect of `expect_effect` was dropped while the assertion unwound.
#[test]
fn the_effect_that_expect_effect_took_is_rejected_until_its_taker_returns_a_guard() {
  let before = r#"
impl<T: 'static> StubbedActorContext<T> {
  pub(crate) fn poll_effect(&mut self) -> Option<Effect<T>> {
    self.effects.poll()
  }
}
impl<T: Send + 'static> BehaviorTestKit<T> {
  pub fn expect_effect(&mut self, expected: &Effect<T>) {
    match self.context.poll_effect() {
      | Some(effect) => assert!(*expected == effect, "expected: {expected:?} but found {effect:?}"),
      | None => assert!(*expected == Effect::NoEffects, "expected: {expected:?} but no effects were recorded"),
    }
  }
}
"#;
  assert_eq!(named(before), ["poll_effect"]);
  // The first fix guarded this one call. The next caller of `poll_effect` could still forget it.
  let at_the_call = before
    .replace("match self.context.poll_effect() {", "match &*DropOneByOne(self.context.poll_effect()) {")
    .replace("*expected == effect", "expected == effect");
  assert_eq!(named(&at_the_call), ["poll_effect"]);
  let after = before
    .replace("-> Option<Effect<T>>", "-> DropOneByOne<Option<Effect<T>>>")
    .replace("match self.context.poll_effect() {", "match &*self.context.poll_effect() {")
    .replace("*expected == effect", "expected == effect");
  assert_eq!(named(&after), [""; 0]);
}

/// #4002: a probe dropped the messages it had taken, collected and expected while a call failed.
#[test]
fn the_messages_of_a_probe_are_rejected_until_they_are_guarded() {
  let before = r#"
impl<M: Debug + Send + 'static> TestProbe<M> {
  fn expect_message_for(&self, max: Duration, expected: M) -> M {
    match self.receive_one(max) {
      | Some(message) if message == expected => message,
      | Some(message) => panic!("expected {expected:?}, found {message:?}"),
      | None => panic!("timeout ({max:?}) during expectMessage while waiting for {expected:?}"),
    }
  }
  fn receive_messages_for(&self, n: usize, max: Duration) -> Vec<M> {
    (1..=n).map(|x| self.receive_one(max).unwrap_or_else(|| panic!("timeout ({max:?}), got {}", x - 1))).collect()
  }
  fn receive_one(&self, max: Duration) -> Option<M> {
    lock(&self.queue).pop_front()
  }
}
"#;
  assert_eq!(named(before), ["expected", "receive_messages_for", "receive_one"]);
  let after = r#"
impl<M: Debug + Send + 'static> TestProbe<M> {
  fn expect_message_for(&self, max: Duration, expected: M) -> M {
    let expected = UserValue::new(expected);
    let mut received = self.receive_one(max);
    if let Some(message) = received.take_if(|message| *message == *expected) {
      return message;
    }
    match received.as_ref() {
      | Some(message) => panic!("expected {:?}, found {message:?}", *expected),
      | None => panic!("timeout ({max:?}) during expectMessage while waiting for {:?}", *expected),
    }
  }
  fn receive_messages_for(&self, n: usize, max: Duration) -> DropOneByOne<Vec<M>> {
    let mut received = DropOneByOne(Vec::new());
    for got in 0..n {
      let Some(message) = self.receive_one(max).into_inner() else { panic!("timeout ({max:?}), got {got}") };
      received.push(message);
    }
    received
  }
  fn receive_one(&self, max: Duration) -> DropOneByOne<Option<M>> {
    DropOneByOne(lock(&self.queue).pop_front())
  }
}
"#;
  assert_eq!(named(after), [""; 0]);
}

/// #4003: an inbox dropped the expected and the received message while `expect_message` failed.
#[test]
fn the_messages_of_an_inbox_are_rejected_until_they_are_guarded() {
  let before = r#"
impl<T: 'static> TestInbox<T> {
  pub fn expect_message(&self, expected: T) -> &Self {
    match self.poll() {
      | Some(message) => assert!(message == expected, "expected: {expected:?} but received {message:?}"),
      | None => panic!("expected message: {expected:?} but no messages were received"),
    }
    self
  }
  fn poll(&self) -> Option<T> {
    self.queue.pop().map(Self::unbox)
  }
}
impl<R: 'static> ReplyInbox<R> {
  pub fn expect_reply(&mut self, expected: R) {
    let reply = self.receive_reply();
    assert!(reply == expected, "Expected {expected:?} but received {reply:?}");
  }
}
"#;
  assert_eq!(named(before), ["expected", "poll", "expected"]);
  let after = r#"
impl<T: 'static> TestInbox<T> {
  pub fn expect_message(&self, expected: T) -> &Self {
    let expected = UserValue::new(expected);
    let received = self.poll();
    match received.as_ref() {
      | Some(message) => assert!(*message == *expected, "expected: {:?} but received {message:?}", *expected),
      | None => panic!("expected message: {:?} but no messages were received", *expected),
    }
    self
  }
  fn poll(&self) -> DropOneByOne<Option<T>> {
    DropOneByOne(self.queue.pop().into_inner().map(Self::unbox))
  }
}
impl<R: 'static> ReplyInbox<R> {
  pub fn expect_reply(&mut self, expected: R) {
    let expected = UserValue::new(expected);
    let reply = self.take_reply();
    assert!(*reply == *expected, "Expected {:?} but received {:?}", *expected, *reply);
  }
  fn take_reply(&mut self) -> UserValue<R> {
    UserValue::new(self.inbox().receive_message())
  }
}
"#;
  assert_eq!(named(after), [""; 0]);
}

/// #4011: the queues of `BehaviorTestKit` handed out what a failing test then dropped in one go.
#[test]
fn the_takers_of_the_behavior_test_kit_are_rejected_until_they_return_guards() {
  let before = r#"
impl MessageQueue {
  pub(crate) fn pop(&self) -> Option<Box<dyn Any + Send>> {
    self.lock().pop_front()
  }
  pub(crate) fn take_all(&self) -> Vec<Box<dyn Any + Send>> {
    self.lock().drain(..).collect()
  }
}
impl<T: 'static> EffectQueue<T> {
  pub(crate) fn poll(&self) -> Option<Effect<T>> {
    self.lock().pop_front()
  }
}
"#;
  assert_eq!(named(before), ["pop", "take_all", "poll"]);
  let after = r#"
impl MessageQueue {
  pub(crate) fn pop(&self) -> DropOneByOne<Option<Box<dyn Any + Send>>> {
    DropOneByOne(self.lock().pop_front())
  }
  pub(crate) fn take_all(&self) -> DropOneByOne<VecDeque<Box<dyn Any + Send>>> {
    mem::take(&mut *self.lock())
  }
}
impl<T: 'static> EffectQueue<T> {
  pub(crate) fn poll(&self) -> DropOneByOne<Option<Effect<T>>> {
    DropOneByOne(self.lock().pop_front())
  }
}
"#;
  assert_eq!(named(after), [""; 0]);
}
