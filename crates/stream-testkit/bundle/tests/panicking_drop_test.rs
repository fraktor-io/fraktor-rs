// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Calls of the stream probes that fail while they hold an element or an error whose drop panics (#4009).
//!
//! The panic of such a drop meets the unwind of the failed call and aborts the process, so each case runs
//! in a child process of this binary. Pekko throws an `AssertionError` and leaves the values to the garbage
//! collector (`StreamTestKit.scala:324-350,433-774,800-820,919-942`, `TestKit.scala:467-491`).

use std::{
  env,
  error::Error,
  fmt::{Debug, Display, Formatter, Result as FmtResult},
  panic::{self, AssertUnwindSafe},
  process::Command,
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  boundary::{Publisher, Subscriber},
  dsl::Flow,
  error::StreamError,
  graph_ops::GraphDsl,
  interpreter::{Connection, GraphInterpreter},
  operators::{sink::ForeachSink, FlowStage, TypedFlowStage},
  shape::InletId,
  stage::{CreateContext, MaterializationEnv, StageLogic},
  sync::Arc,
  traversal::NotUsed,
};
use fraktor_stream_testkit::testkit::{
  async_time::{AsyncTimeChain, AsyncTimeProbe},
  graph::{harness::GraphSeqResult, GraphInterpreterSpecKit, GraphSeqSink, GraphVecSource},
  LinearStreamProbe, Script, ScriptRunner, TestPromise, TestPublisher, TestSubscriber,
};

const IN_CHILD: &str = "FRAKTOR_STREAM_PANICKING_DROP_CHILD";

/// Whether the drops of the hostile values panic. They do so only during the call under test.
static ARMED: AtomicBool = AtomicBool::new(false);

/// An element or an error of the user.
#[derive(Clone)]
struct Held {
  id: i32,
  is_hostile: bool,
}

impl Debug for Held {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    Debug::fmt(&self.id, formatter)
  }
}

impl Display for Held {
  fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
    Debug::fmt(self, formatter)
  }
}

impl Error for Held {}

impl PartialEq for Held {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    assert!(!(self.is_hostile && ARMED.load(Ordering::SeqCst)), "the drop of a value panics (expected)");
  }
}

const fn calm(id: i32) -> Held {
  Held { id, is_hostile: false }
}

const fn hostile(id: i32) -> Held {
  Held { id, is_hostile: true }
}

/// Expected elements that hold a hostile value themselves, and of which a probe may pull only the first.
struct LastPull {
  first: Option<Held>,
  _own: Held,
}

impl LastPull {
  const fn of(first: Held) -> Self {
    Self { first: Some(first), _own: hostile(9) }
  }
}

impl Iterator for LastPull {
  type Item = Held;

  fn next(&mut self) -> Option<Held> {
    Some(self.first.take().expect("the probe pulls no element behind the one that fails"))
  }
}

fn error(held: Held) -> StreamError {
  StreamError::from_error(held)
}

/// Runs `call`, in which the drops of the hostile values panic, and returns the message that it fails with.
fn failure_of<R>(call: impl FnOnce() -> R) -> String {
  ARMED.store(true, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(call));
  ARMED.store(false, Ordering::SeqCst);
  let failure = outcome.err().expect("the call fails");
  let failure = match failure.downcast::<(String, StreamError)>() {
    | Ok(failure) => return failure.0,
    | Err(failure) => failure,
  };
  failure.downcast::<String>().map_or_else(|text| (*text.downcast::<&str>().expect("a text")).to_owned(), |text| *text)
}

/// Operators that hold a value of the user.
fn operators_with(held: Held) -> impl FnOnce(AsyncTimeChain) -> AsyncTimeChain {
  move |operators| {
    drop(held);
    operators
  }
}

/// A stage whose materialization fails with a hostile error.
struct RefusedStage;

impl FlowStage for RefusedStage {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    _in_conn: usize,
    _out_conn: usize,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    Err(error(hostile(1)))
  }
}

impl TypedFlowStage for RefusedStage {
  type In = Held;
  type Out = Held;
}

/// A hostile error that has no text either.
#[derive(Debug)]
struct Mute(Held);

impl Display for Mute {
  fn fmt(&self, _formatter: &mut Formatter<'_>) -> FmtResult {
    panic!("the text of {:?} panics (expected)", self.0)
  }
}

impl Error for Mute {}

fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    // One line for each panic. Without this, each panic during an unwind prints a full backtrace.
    panic::set_hook(Box::new(|panic| eprintln!("{panic}")));
    return body();
  }
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", name, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// Declares tests in which a call on a probe fails with a message, although it holds a hostile value. What
/// the probe itself still has is dropped after the call, when no drop panics any more.
macro_rules! failing_calls {
  ($($name:ident: $state:expr, |$probe:ident| $call:expr => $message:literal;)*) => {$(
    #[test]
    fn $name() {
      in_a_child_process(concat!("panicking_drop_test::", stringify!($name)), || {
        let $probe = &mut $state;
        let failure = failure_of(|| $call);
        assert!(failure.starts_with($message), "{failure}");
      });
    }
  )*};
}

/// A subscriber that has got `elements`, and then the end: an error, or the completion.
fn subscriber(elements: impl IntoIterator<Item = Held>, end: Option<StreamError>) -> Arc<TestSubscriber<Held>> {
  let probe = TestSubscriber::manual_probe();
  TestPublisher::manual_probe().subscribe(probe.clone()).expect("subscribe");
  elements.into_iter().for_each(|element| probe.on_next(element).expect("on_next"));
  end.map_or_else(|| probe.on_complete(), |error| probe.on_error(error)).expect("the end");
  probe
}

/// The same with a probe of one interpreter.
fn linear(elements: impl IntoIterator<Item = Held>, end: Option<StreamError>) -> LinearStreamProbe<Held, Held> {
  let items = elements.into_iter().map(Ok).chain(end.map(Err)).collect();
  let mut probe = LinearStreamProbe::scripted(items, Vec::new(), &Attributes::none());
  probe.request(10);
  probe
}

/// The same with a probe of timed operators.
fn timed(elements: impl IntoIterator<Item = Held>, end: Option<StreamError>) -> AsyncTimeProbe<Held, Held> {
  let items = elements.into_iter().map(Ok).chain(end.map(Err)).collect();
  let mut probe = AsyncTimeProbe::from_elements(items, |operators| operators);
  probe.request(10);
  probe
}

/// The elements that a sink of a graph has collected.
fn collected(elements: impl IntoIterator<Item = Held>) -> GraphSeqResult<Held> {
  let mut graph = GraphDsl::new();
  let source = graph.add(GraphVecSource::new(elements));
  let (inlet, mat) = graph.add_mat(GraphSeqSink::new());
  graph.connect(source, inlet).expect("the ports are open");
  let graph = graph.build(mat).expect("every port is wired");
  let (interpreter, result) = graph.materialize(&MaterializationEnv::empty()).expect("one island");
  GraphInterpreterSpecKit::from_interpreter(interpreter, Arc::default()).step_all();
  result
}

/// A probe of one interpreter whose upstream has seen a cancellation with a hostile cause.
fn cancelled() -> LinearStreamProbe<Held, Held> {
  let mut probe = LinearStreamProbe::manual(Vec::new(), &Attributes::none());
  probe.cancel(Some(error(hostile(1))));
  probe
}

/// A kit whose log alone still holds the hostile errors of `failures` and of `causes`. The probes of other
/// kits have recorded them: each failure as `OnError`, and each cause as `Cancel`.
fn recorded(failures: &[i32], causes: &[i32]) -> GraphInterpreterSpecKit {
  let empty = GraphInterpreterSpecKit::from_interpreter(GraphInterpreter::new(Vec::new(), Vec::new()), Arc::default());
  let connected = || {
    let stages = vec![
      GraphInterpreterSpecKit::upstream_probe("upstream", 0, empty.event_log()),
      GraphInterpreterSpecKit::downstream_probe::<Held>("downstream", 0, empty.event_log()),
    ];
    GraphInterpreterSpecKit::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))], empty.event_log())
  };
  failures.iter().for_each(|id| connected().fail_upstream(0, error(hostile(*id)), 10));
  causes.iter().for_each(|id| connected().cancel_downstream(1, Some(error(hostile(*id))), 10));
  assert_eq!(empty.event_log().lock().unwrap().len(), failures.len() + causes.len());
  empty
}

/// Runs `release` on a kit that has recorded four hostile errors. Without a failed assertion, it takes two
/// panicking drops to abort the process.
fn releases_the_recorded_errors(name: &str, release: fn(GraphInterpreterSpecKit)) {
  let kit = recorded(&[1, 2], &[3, 4]);
  ARMED.store(true, Ordering::SeqCst);
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| release(kit)));
  ARMED.store(false, Ordering::SeqCst);
  assert!(outcome.is_ok(), "{name}: the panic of a drop leaves the event log");
}

#[test]
fn graph_log_dropped_with_hostile_errors() {
  in_a_child_process("panicking_drop_test::graph_log_dropped_with_hostile_errors", || {
    releases_the_recorded_errors("drop", drop);
  });
}

#[test]
fn graph_log_cleared_with_hostile_errors() {
  in_a_child_process("panicking_drop_test::graph_log_cleared_with_hostile_errors", || {
    releases_the_recorded_errors("clear_events", |mut kit| kit.clear_events());
  });
}

#[test]
fn graph_last_events_dropped_with_hostile_errors() {
  in_a_child_process("panicking_drop_test::graph_last_events_dropped_with_hostile_errors", || {
    releases_the_recorded_errors("last_events", |mut kit| drop(kit.last_events()));
  });
}

// The interpreter takes the panic of the text, as of any handler, and fails the upstream end.
#[test]
fn timed_cancellation_with_a_mute_cause() {
  in_a_child_process("panicking_drop_test::timed_cancellation_with_a_mute_cause", || {
    let mut probe = AsyncTimeProbe::<Held, Held>::manual(|operators| operators);
    ARMED.store(true, Ordering::SeqCst);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
      probe.invoke(1, |cx| {
        cx.cancel(InletId::new(0), Some(StreamError::from_error(Mute(hostile(1)))));
        Ok(())
      });
    }));
    ARMED.store(false, Ordering::SeqCst);
    assert!(outcome.is_ok(), "the panic of a drop leaves the probe");
  });
}

failing_calls! {
  subscriber_next_expected: subscriber([calm(1)], None), |probe| probe.expect_next(hostile(2))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)\n  left: 1\n right: 2";
  subscriber_next_received: subscriber([hostile(1)], None), |probe| probe.expect_next(calm(2))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)\n  left: 1\n right: 2";
  subscriber_next_without_element: subscriber([], None), |probe| probe.expect_next(hostile(1))
    => "expected OnNext(1), got OnComplete";
  subscriber_next_received_error: subscriber([], Some(error(hostile(7)))), |probe| probe.expect_next(calm(1))
    => "expected OnNext(1), got OnError(7)";
  subscriber_next_n_collected: subscriber([hostile(1)], None), |probe| probe.expect_next_n(2)
    => "expected 2 elements, got OnComplete after 1";
  subscriber_next_n_received_error: subscriber([], Some(error(hostile(7)))), |probe| probe.expect_next_n(1)
    => "expected 1 elements, got OnError(7)";
  subscriber_next_n_elements_rest: subscriber([calm(1)], None),
    |probe| probe.expect_next_n_elements([calm(2), hostile(3)])
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_n_lazy: subscriber([calm(1)], None), |probe| probe.expect_next_n_elements(LastPull::of(hostile(2)))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_n_guarded_rest: subscriber([calm(1)], None),
    |probe| probe.expect_next_n_elements(DropOneByOne(vec![calm(2), hostile(3), hostile(4)]))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_or_error_expected: subscriber([calm(1)], None),
    |probe| probe.expect_next_or_error(hostile(2), &error(calm(7)))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_or_error_received: subscriber([hostile(1)], None),
    |probe| probe.expect_next_or_error(calm(2), &error(calm(7)))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_or_error_other_error: subscriber([], Some(error(hostile(8)))),
    |probe| probe.expect_next_or_error(calm(2), &error(calm(7)))
    => "expected OnError(7), got OnError(8)";
  subscriber_next_or_complete_expected: subscriber([calm(1)], None),
    |probe| probe.expect_next_or_complete(hostile(2))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_or_complete_received: subscriber([hostile(1)], None),
    |probe| probe.expect_next_or_complete(calm(2))
    => "assertion `left == right` failed: expected OnNext(2), got OnNext(1)";
  subscriber_next_pf_received: subscriber([hostile(1)], None), |probe| probe.expect_next_pf(|_| None::<()>)
    => "expected: message matching partial function but got unexpected message OnNext";
  subscriber_complete_received: subscriber([hostile(1)], None), |probe| probe.expect_complete()
    => "expected OnComplete, got OnNext";
  subscriber_error_received: subscriber([hostile(1)], None), |probe| probe.expect_error()
    => "expected OnError, got OnNext";
  subscriber_subscription_received: subscriber([hostile(1)], None),
    |probe| (probe.expect_subscription(), probe.expect_subscription())
    => "expected OnSubscribe event";
  subscriber_to_strict_collected: subscriber([hostile(1)], Some(error(calm(7)))),
    |probe| probe.to_strict(Duration::from_secs(3))
    => "toStrict received OnError while draining stream! Accumulated elements: [1], cause: 7";

  linear_next_expected: linear([calm(1)], None), |probe| probe.expect_next(hostile(2))
    => "assertion `left == right` failed\n  left: 1\n right: 2";
  linear_next_received: linear([hostile(1)], None), |probe| probe.expect_next(calm(2))
    => "assertion `left == right` failed\n  left: 1\n right: 2";
  linear_next_without_element: linear([], None), |probe| probe.expect_next(hostile(1))
    => "expected onNext(1), got Some(Complete)";
  linear_next_n_rest: linear([calm(1)], None), |probe| probe.expect_next_n([calm(2), hostile(3)])
    => "assertion `left == right` failed\n  left: 1\n right: 2";
  linear_next_n_lazy: linear([calm(1)], None), |probe| probe.expect_next_n(LastPull::of(hostile(2)))
    => "assertion `left == right` failed\n  left: 1\n right: 2";
  linear_next_n_guarded_rest: linear([calm(1)], None),
    |probe| probe.expect_next_n(DropOneByOne(vec![calm(2), hostile(3), hostile(4)]))
    => "assertion `left == right` failed\n  left: 1\n right: 2";
  linear_request_next_expected:
    LinearStreamProbe::<Held, Held>::manual_to_sink(Vec::new(), &ForeachSink::<Held>::new(drop), &Attributes::none()).0,
    |probe| probe.request_next(hostile(1))
    => "this probe ends in a sink stage, not a downstream probe";
  linear_complete_received: linear([hostile(1)], None), |probe| probe.expect_complete()
    => "expected onComplete, got Some(Next(1))";
  linear_error_received: linear([hostile(1)], None), |probe| probe.expect_error()
    => "expected onError, got Some(Next(1))";
  linear_no_message_received: linear([hostile(1)], None), |probe| probe.expect_no_message()
    => "expected no message, got Some(Next(1))";
  linear_run_to_seq_collected: {
      let mut probe = LinearStreamProbe::<Held, Held>::manual(Vec::new(), &Attributes::none());
      probe.request(1).send_next(hostile(1));
      probe
    }, |probe| probe.run_to_seq()
    => "stream neither completed nor failed after 1 elements";
  linear_send_after_the_end: linear([], None), |probe| probe.send_next(hostile(1))
    => "upstream stage is still running";
  linear_request_received_cause: cancelled(), |probe| probe.expect_request()
    => "expected upstream request, got Some(Cancel(Some(StreamError(1))))";
  linear_no_upstream_message_received_cause: cancelled(), |probe| probe.expect_no_upstream_message()
    => "expected no upstream message, got Some(Cancel(Some(StreamError(1))))";

  timed_next_expected: timed([calm(1)], None), |probe| probe.expect_next(hostile(2))
    => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 2";
  timed_next_received: timed([hostile(1)], None), |probe| probe.expect_next(calm(2))
    => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 2";
  timed_next_n_rest: timed([calm(1)], None), |probe| probe.expect_next_n([calm(2), hostile(3)])
    => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 2";
  timed_next_n_lazy: timed([calm(1)], None), |probe| probe.expect_next_n(LastPull::of(hostile(2)))
    => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 2";
  timed_next_n_guarded_rest: timed([calm(1)], None),
    |probe| probe.expect_next_n(DropOneByOne(vec![calm(2), hostile(3), hostile(4)]))
    => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 2";
  timed_complete_received: timed([hostile(1)], None), |probe| probe.expect_complete()
    => "expected completion, got Some(Next(1))";
  timed_error_received: timed([hostile(1)], None), |probe| probe.expect_error()
    => "expected failure, got Some(Next(1))";
  timed_no_message_received: timed([hostile(1)], None), |probe| probe.expect_no_message(Duration::ZERO)
    => "expected no signal within 0ns, got Some(Next(1))";
  timed_send_without_room: AsyncTimeProbe::<Held, Held>::manual_with_input_buffer(1, |operators| operators),
    |probe| probe.send_next(calm(1)).send_next(hostile(2))
    => "timeout (3s) during expectMsg: expecting request() signal";
  timed_send_without_publisher: timed([calm(1)], None), |probe| probe.send_next(hostile(2))
    => "timeout (3s) during expectMsg: expecting request() signal";
  timed_error_without_publisher: timed([calm(1)], None), |probe| probe.send_error(error(hostile(2)))
    => "the upstream end is a list and has no publisher probe";
  timed_error_of_a_flow_without_publisher:
    AsyncTimeProbe::from_elements_via(vec![Ok(calm(1))], &Flow::from_function(|element: Held| element)),
    |probe| probe.send_error(error(hostile(2)))
    => "the upstream end is a list and has no publisher probe";
  timed_request_next_expected: timed([calm(1)], None), |probe| probe.request_next(hostile(2))
    => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 2";
  timed_operators_behind_a_refused_buffer: (),
    |_state| AsyncTimeProbe::<Held, Held>::manual_with_input_buffer(3, operators_with(hostile(1)))
    => "the input buffer size must be a power of two, got 3";
  timed_operators_behind_a_refused_buffer_with_a_delay: (),
    |_state| AsyncTimeProbe::<Held, Held>::manual_with_start_delay(3, Duration::ZERO, operators_with(hostile(1)))
    => "the input buffer size must be a power of two, got 3";
  timed_elements_and_operators_behind_a_refused_buffer: (), |_state| {
      let elements = vec![hostile(1), hostile(2)];
      AsyncTimeProbe::<Held, Held>::from_elements_then_manual(elements, 3, operators_with(hostile(3)))
    } => "the input buffer size must be a power of two, got 3";
  timed_action_of_an_unknown_stage: timed([calm(1)], None), |probe| {
      let held = hostile(2);
      probe.invoke(9, move |_cx| Err(error(held)))
    } => "index out of bounds: the len is 2 but the index is 9";
  timed_flow_that_is_not_materialized: (),
    |_state| AsyncTimeProbe::manual_via(1, &Flow::from_function(|element: Held| element).via_stage(RefusedStage))
    => "the flow runs in one island: StreamError(1)";

  graph_push_after_the_end: {
      let mut kit = GraphInterpreterSpecKit::one_bounded::<Held>(Vec::new());
      kit.complete_upstream(0, 10);
      kit
    }, |kit| kit.push_upstream(0, hostile(1), 10)
    => "upstream active";
  publisher_next_without_subscriber: TestPublisher::manual_probe(), |probe| probe.send_next(hostile(1))
    => "no subscriber attached to TestPublisher";
  publisher_error_without_subscriber: TestPublisher::<Held>::manual_probe(),
    |probe| probe.send_error(error(hostile(1)))
    => "no subscriber attached to TestPublisher";
  promise_completed_twice: {
      let promise = TestPromise::new();
      promise.success(calm(1));
      promise
    }, |promise| promise.success(hostile(2))
    => "promise already completed";

  script_output_too_early: Script::new([(vec![calm(1)], vec![calm(1)])]), |script| script.consume_output(hostile(1))
    => "Tried to produce element 1 but no elements should be produced right now.";
  script_other_output: Script::new([(vec![calm(1)], vec![calm(1)])]).provide_input().1,
    |script| script.consume_output(hostile(2))
    => "assertion `left == right` failed: unexpected output\n  left: 2\n right: 1";
  script_phase_without_input: (), |_state| Script::<Held, _>::new([(vec![calm(1)], vec![hostile(1)]), (vec![], vec![])])
    => "every script phase needs at least one input";
  script_runner_input: (), |_state| {
      ScriptRunner::run_script(Script::new([(vec![hostile(1)], vec![calm(2)])]), Vec::new());
    } => "assertion `left == right` failed: unexpected output\n  left: 1\n right: 2\nSteps leading to failure:";
  script_runner_output: (), |_state| {
      ScriptRunner::run_script(Script::new([(vec![calm(1)], vec![hostile(2)])]), Vec::new());
    } => "assertion `left == right` failed: unexpected output\n  left: 1\n right: 2\nSteps leading to failure:";
}

// The test drops the probe or the fixture as it fails, with what it still holds.
failing_calls! {
  subscriber_queue: (), |_state| {
      let probe = subscriber([calm(1), hostile(2)], None);
      probe.expect_next(calm(3));
    } => "assertion `left == right` failed: expected OnNext(3), got OnNext(1)";
  linear_queue: (), |_state| {
      let mut probe = linear([calm(1), hostile(2)], None);
      probe.expect_next(calm(3));
    } => "assertion `left == right` failed\n  left: 1\n right: 3";
  linear_script: (), |_state| {
      let mut probe = LinearStreamProbe::<Held, Held>::from_elements(vec![hostile(1), hostile(2)], Vec::new());
      probe.expect_next(calm(3));
    } => "expected onNext(3), got None";
  linear_upstream_log: (), |_state| {
      let mut probe = cancelled();
      probe.expect_next(calm(3));
    } => "expected onNext(3), got None";
  timed_queue: (), |_state| {
      let mut probe = timed([calm(1), hostile(2)], None);
      probe.expect_next(calm(3));
    } => "assertion `left == right` failed: unexpected element\n  left: 1\n right: 3";
  timed_script: (), |_state| {
      let mut probe = AsyncTimeProbe::<Held, Held>::from_elements(vec![Ok(hostile(1))], |operators| operators);
      probe.expect_next(calm(3));
    } => "expected element 3, got None";
  timed_buffer: (), |_state| {
      let mut probe = AsyncTimeProbe::<Held, Held>::manual(|operators| operators);
      probe.send_next(hostile(1)).expect_next(calm(3));
    } => "expected element 3, got None";
  graph_elements_of_a_source: (), |_state| {
      let _source = GraphVecSource::new([hostile(1)]);
      panic!("the test fails")
    } => "the test fails";
  graph_elements_of_a_sink: Some(collected([hostile(1)])), |result| {
      let _result = result.take();
      panic!("the test fails")
    } => "the test fails";
  graph_recorded_failure: Some(recorded(&[1], &[])), |kit| {
      let _kit = kit.take();
      panic!("the test fails")
    } => "the test fails";
  graph_last_events_with_a_failure: recorded(&[1], &[]), |kit| {
      let events = kit.last_events();
      assert!(events.is_empty(), "expected no event, got {events:?}");
    } => "expected no event, got ";
  graph_last_events_with_a_cause: recorded(&[], &[1]), |kit| {
      let events = kit.last_events();
      assert!(events.is_empty(), "expected no event, got {events:?}");
    } => "expected no event, got ";
  graph_last_events_of_a_running_kit: (), |_state| {
      let mut kit = GraphInterpreterSpecKit::one_bounded::<Held>(Vec::new());
      kit.fail_upstream(0, error(hostile(1)), 10);
      let events = kit.last_events();
      assert!(events.is_empty(), "expected no event, got {events:?}");
    } => "expected no event, got ";
}
