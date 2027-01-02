// SPDX-License-Identifier: Apache-2.0
//! What `drop-isolated-functions` finds in the fixtures, in the stages of #4178 and outside its scope.
use std::{
  env, fs,
  path::PathBuf,
  process,
  sync::atomic::{AtomicUsize, Ordering},
};

use syn_check::{layout::Layout, options::Options};

const FORBIDDEN: &str = include_str!("ui/synthetic/drop-isolated-functions/forbidden.rs");
const ALLOWED: &str = include_str!("ui/synthetic/drop-isolated-functions/allowed.rs");
const FILE: &str = "crates/demo/kernel/src/stage.rs";

/// The findings in a checkout with `source` at `path`, as `(line, message)`.
fn findings(path: &str, source: &str) -> Vec<(usize, String)> {
  findings_in(&[(path, source)])
}

/// The findings in a checkout that holds `files`, as `(line, message)`.
fn findings_in(files: &[(&str, &str)]) -> Vec<(usize, String)> {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root: PathBuf =
    env::temp_dir().join(format!("drop-isolated-functions-{}-{}", process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  for (path, source) in files {
    let file = root.join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, source).unwrap();
  }
  let options = Options { layout: Layout::Ng, rules: Some(vec!["drop-isolated-functions".to_string()]) };
  let report = syn_check::run(&[root.join("crates")], &options).expect("run the checker");
  fs::remove_dir_all(&root).unwrap();
  assert!(report.parse_failures.is_empty() && report.warnings.is_empty(), "{report:?}");
  report.violations.into_iter().map(|found| (found.position.line, found.message)).collect()
}

/// The field or the parameter that each finding in `source` names.
fn named(source: &str) -> Vec<String> {
  findings(FILE, source).iter().map(|(_, message)| message.split('`').nth(1).unwrap().to_string()).collect()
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
fn guarded_and_lone_values_are_no_finding() {
  assert_eq!(findings(FILE, ALLOWED), []);
}

#[test]
fn the_messages_name_the_place() {
  let problem = "is, or lies next to, a function of the user, and has no `UserValue` or `DropOneByOne`";
  let source = "struct Stage<T> {\n  f: Box<dyn Fn()>,\n  value: T,\n}\n";
  let at = |line, field: &str| (line, format!("field `{field}` of `Stage` {problem}"));
  assert_eq!(findings(FILE, source), [at(2, "f"), at(3, "value")]);
  let source = "fn run<T>(f: impl Fn(T), value: T) {\n  spawn(move || f(value));\n}\n";
  let at = |name: &str| (2, format!("`{name}` in a `move` closure of `run` {problem}"));
  assert_eq!(findings(FILE, source), [at("f"), at("value")]);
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

/// `actor_ref_source.rs` and `actor_ref_backpressure_source.rs` of #4178: the drops of two matchers both panic.
#[test]
fn the_matchers_of_a_source_are_rejected_until_each_has_a_guard() {
  let before = r#"
pub struct ActorRefBackpressureSource<T> {
  ack_to: Option<StageTarget>,
  ack_message: Message,
  completion_matcher: CompletionMatcher,
  failure_matcher: FailureMatcher,
  attributes: Attributes,
  _element: PhantomData<fn() -> T>,
}
"#;
  assert_eq!(named(before), ["ack_to", "ack_message", "completion_matcher", "failure_matcher"]);
  let plain = before.replace("  ack_to: Option<StageTarget>,\n  ack_message: Message,\n", "  buffer_size: u32,\n");
  assert_eq!(named(&plain), ["completion_matcher", "failure_matcher"]);
  let after = before
    .replace("Option<StageTarget>", "DropOneByOne<Option<StageTarget>>")
    .replace(": Message", ": UserValue<Message>")
    .replace(": CompletionMatcher", ": UserValue<CompletionMatcher>")
    .replace(": FailureMatcher", ": UserValue<FailureMatcher>");
  assert_eq!(named(&after), NOTHING);
}

/// A guard inside the type ends the finding for every owner, without a guard at the field.
#[test]
fn a_holder_counts_until_its_own_file_guards_the_function() {
  let owner = "struct Stage {\n  matcher: CompletionMatcher,\n  reply: Message,\n}\n";
  let count = |home: &str, source: &str, owner: &str| {
    let home = format!("crates/stream/kernel/src/kernel/actor_interop/{home}.rs");
    findings_in(&[(&home, source), (FILE, owner)]).len()
  };
  let open = "type MatchFn = Arc<dyn Fn(&Message) -> bool>;\npub struct CompletionMatcher {\n  matcher: MatchFn,\n}\n";
  assert_eq!(count("completion_matcher", open, owner), 2);
  assert_eq!(count("completion_matcher", &open.replace(": MatchFn", ": UserValue<MatchFn>"), owner), 0);
  // The file of another holder says nothing about this one.
  assert_eq!(count("failure_matcher", "struct FailureMatcher;\n", owner), 2);

  let owner = owner.replace("CompletionMatcher", "Option<StageTarget>");
  let open = "type Resolve = dyn Fn();\nstruct StageTarget {\n  kind: Kind,\n}\nenum Kind {\n  Shared(ActorRef),\n  Each(Arc<Resolve>),\n}\n";
  assert_eq!(count("stage_target", open, &owner), 2);
  assert_eq!(count("stage_target", &open.replace("Arc<Resolve>", "UserValue<Arc<Resolve>>"), &owner), 0);

  let owner = owner.replace("Option<StageTarget>", "SinkDelivery<u64>");
  let open = "type SinkDelivery<T> = Arc<dyn Fn(T)>;\n";
  assert_eq!(count("plain_sink_core", open, &owner), 2);
  assert_eq!(count("plain_sink_core", "type SinkDelivery<T> = UserValue<Arc<dyn Fn(T)>>;\n", &owner), 0);
}

/// `actor_ref_sink.rs` of #4178: one closure owns the completion value and the function that makes the failure value.
#[test]
fn the_values_in_the_closure_of_a_sink_are_rejected_until_each_has_a_guard() {
  let before = r#"
impl<T: Any + Send + Sync> ActorRefSink<T> {
  pub fn with_delivery(
    target: impl Into<StageTarget>,
    tell: impl Fn(T) + Send + Sync + 'static,
    on_complete_message: T,
    on_failure_message: impl Fn(StreamError) -> T + Send + Sync + 'static,
  ) -> Self {
    Self::from_delivery(target.into(), move |signal| {
      tell(match signal {
        | PlainSinkSignal::Element(element) => element,
        | PlainSinkSignal::Complete => on_complete_message.clone(),
        | PlainSinkSignal::Failure(error) => on_failure_message(error),
      });
    })
  }
}
"#;
  assert_eq!(named(before), ["tell", "on_complete_message", "on_failure_message"]);
  let guards = "    let (tell, on_complete_message) = (UserValue::new(tell), UserValue::new(on_complete_message));\n    let on_failure_message = UserValue::new(on_failure_message);\n";
  let after = before.replace("    Self::from_delivery", &format!("{guards}    Self::from_delivery"));
  assert_eq!(named(&after), NOTHING);
}

/// `actor_ref_backpressure_sink.rs` of #4178: four functions behind aliases of the same file, and a message.
#[test]
fn the_functions_of_an_acknowledged_sink_are_rejected_until_each_has_a_guard() {
  let before = r#"
type MessageAdapterFn<T> = Arc<dyn Fn(&ActorRef, T) -> Message + Send + Sync>;
type AckMatcherFn = Arc<dyn Fn(&Message) -> bool + Send + Sync>;
pub struct ActorRefBackpressureSink<T> {
  message_adapter: MessageAdapterFn<T>,
  is_ack: AckMatcherFn,
  on_complete_message: Message,
}
"#;
  assert_eq!(named(before), ["message_adapter", "is_ack", "on_complete_message"]);
  let after = before
    .replace(": MessageAdapterFn<T>", ": UserValue<MessageAdapterFn<T>>")
    .replace(": AckMatcherFn", ": UserValue<AckMatcherFn>")
    .replace(": Message,", ": UserValue<Message>,");
  assert_eq!(named(&after), NOTHING);
}

/// The bound of one function says nothing about a type parameter of the same name elsewhere.
#[test]
fn the_bound_of_a_function_stays_in_that_function() {
  let bounded = "fn run<F: Fn(), M>(f: Box<F>, m: M) {\n  spawn(move || send(f, m));\n}\n";
  let others = "struct Pair<F, M> {\n  first: F,\n  second: M,\n}\nfn keep<F, M>(f: Box<F>, m: M) {\n  spawn(move || send(f, m));\n}\n";
  assert_eq!(named(bounded), ["f", "m"]);
  let found = findings(FILE, &format!("{bounded}{others}"));
  assert_eq!(found.iter().map(|(line, _)| *line).collect::<Vec<_>>(), [2, 2]);
}

/// A guard that the closure makes does not exist until somebody calls the closure.
#[test]
fn a_guard_counts_only_outside_the_closure_that_takes_the_value() {
  let guards = "let f = UserValue::new(f); let g = UserValue::new(g);";
  let run = |outside: &str, inside: &str| {
    named(&format!("fn run(f: impl Fn(), g: impl Fn()) {{ {outside} spawn(move || {{ {inside} f(); g(); }}) }}"))
  };
  assert_eq!(run("", guards), ["f", "g"]);
  assert_eq!(run(guards, ""), NOTHING);
  assert_eq!(run(guards, guards), NOTHING);
}

/// Nobody has polled the future yet, so it holds what it took as it is.
#[test]
fn the_values_in_an_async_move_block_are_rejected_until_each_has_a_guard() {
  let guards = "let f = UserValue::new(f); let g = UserValue::new(g);";
  let run = |outside: &str, inside: &str| {
    let source =
      format!("fn run(f: impl Fn(), g: impl Fn()) {{ {outside} spawn(async move {{ {inside} f(); g(); }}) }}");
    findings(FILE, &source).into_iter().map(|(_, message)| message).collect::<Vec<_>>()
  };
  let problem = "is, or lies next to, a function of the user, and has no `UserValue` or `DropOneByOne`";
  let both = ["f", "g"].map(|name| format!("`{name}` in an `async move` block of `run` {problem}"));
  assert_eq!(run("", ""), both);
  assert_eq!(run("", guards), both);
  assert_eq!(run(guards, ""), NOTHING);
}

/// The guard owns the clone. The closure still owns both functions.
#[test]
fn a_guard_around_a_clone_does_not_count_for_the_original() {
  let run = |guard: &str| {
    named(&format!("fn run<F: Fn() + Clone>(f: F, g: impl Fn()) -> impl Fn() {{ {guard} move || {{ f(); g(); }} }}"))
  };
  assert_eq!(run("let copy = UserValue::new(f.clone());"), ["f", "g"]);
  assert_eq!(run("let f = UserValue::new(f);"), NOTHING);
}

/// `after` of the pattern module in #4178: the future drops both functions when nobody polls it.
#[test]
fn the_functions_of_an_async_fn_are_rejected_until_a_plain_fn_guards_them() {
  let before = r#"
pub async fn after<F: Future, W: Future>(wait_for: impl FnOnce() -> W, value: impl FnOnce() -> F) -> F::Output {
  wait_for().await;
  value().await
}
"#;
  let problem = "is, or lies next to, a function of the user, and has no `UserValue` or `DropOneByOne`";
  let at = |name: &str| (2, format!("`{name}` in the future of `async fn after` {problem}"));
  assert_eq!(findings(FILE, before), [at("wait_for"), at("value")]);
  let guards = "let (wait_for, value) = (UserValue::new(wait_for), UserValue::new(value));";
  let inside = before.replace("  wait_for().await", &format!("  {guards}\n  wait_for().await"));
  assert_eq!(named(&inside), ["wait_for", "value"]);
  let after = before
    .replace("async fn", "fn")
    .replace("-> F::Output {", &format!("-> impl Future<Output = F::Output> {{\n  {guards}\n  async move {{"))
    .replace("value().await\n}", "value().await\n}}");
  assert_eq!(named(&after), NOTHING);
}

/// What is `Copy` has no `Drop`, whether its type has a name or not.
#[test]
fn a_function_that_is_copy_does_not_count() {
  let run = |f: &str, g: &str| {
    let closure = format!("fn run(f: {f}, g: {g}) -> impl Fn() {{ move || {{ f(); g(); }} }}");
    let future = format!("async fn run(f: {f}, g: {g}) {{ f(); g(); }}");
    let found = named(&closure);
    assert_eq!(named(&future), found);
    found
  };
  assert_eq!(run("impl Fn() + Copy", "impl Fn() + Copy"), NOTHING);
  assert_eq!(run("impl Fn() + Copy", "impl Fn()"), NOTHING);
  assert_eq!(run("impl Copy + Fn()", "Message"), NOTHING);
  assert_eq!(run("impl Fn() + Clone", "impl Fn()"), ["f", "g"]);
  let fields = |f: &str| named(&format!("struct Pair<F: {f}, G: Fn()> {{\n  f: F,\n  g: G,\n}}"));
  assert_eq!(fields("Fn() + Copy"), NOTHING);
  assert_eq!(fields("Fn() + Clone"), ["f", "g"]);
}

/// A tuple and an array drop their values in one go, as the fields of a struct do (#4207).
#[test]
fn the_values_in_a_tuple_or_an_array_are_rejected_until_each_has_a_guard() {
  let run = |ty: &str| named(&format!("struct Stage<F: Fn(), T, U> {{ held: {ty} }}"));
  for open in [
    "(F, T)",
    "(T, F)",
    "((F, T))",
    "((F, T), U)",
    "((F, usize), U)",
    "(F, UserValue<T>, U)",
    "[F; 2]",
    "[F; LEN]",
    "[[F; 2]; 1]",
    "[(F, T); 1]",
    "(usize, [F; 2])",
    "Option<(F, T)>",
    "Arc<[F; 2]>",
    "Result<usize, (F, T)>",
  ] {
    assert_eq!(run(open), ["held"], "{open}");
  }
  for guarded in [
    "(UserValue<F>, UserValue<T>)",
    "(UserValue<F>, T)",
    "UserValue<(F, T)>",
    "((UserValue<F>, UserValue<T>), UserValue<U>)",
    "[UserValue<F>; 2]",
    "UserValue<[F; 2]>",
    "DropOneByOne<[F; 2]>",
    "DropOneByOne<Option<(F, T)>>",
    "Option<(UserValue<F>, UserValue<T>)>",
  ] {
    assert_eq!(run(guarded), NOTHING, "{guarded}");
  }
  for lone in
    ["(F, usize)", "(T, U)", "[T; 2]", "[F; 1]", "[(F, T); 0]", "&'static (F, T)", "Weak<(F, T)>", "Result<F, T>"]
  {
    assert_eq!(run(lone), NOTHING, "{lone}");
  }
}
