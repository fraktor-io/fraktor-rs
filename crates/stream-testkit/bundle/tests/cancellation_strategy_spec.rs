// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../scaladsl/CancellationStrategySpec.scala` (#1889).
//!
//! `AfterDelay` runs on virtual time in the cases of a single strategy: the test fires the elapsed timers
//! explicitly where the original waits 500 ms. The races with `BidiStacks` depend on which of two delays
//! ends first, so they run on the actors of a materializer and in real time, as in the original.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  marker::PhantomData,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc::{channel, Receiver},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  async_time::{StageTimers, TimerHandler, TimerKey},
  attributes::Attributes,
  dsl::{Flow, Source},
  error::{NoMoreElementsNeededError, StreamError},
  flow_control::{KillSwitch, KillSwitches, SharedKillSwitch},
  graph_ops::{BidiFlow, GraphFlow, GraphStage},
  interpreter::Connection,
  operators::{DoOnCancelStage, FlowStage, MapStage, TypedFlowStage},
  shape::{BidiShape, FlowShape, Inlet, InletId, Outlet, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{
  graph::{GraphInterpreterSpecKit, InterpreterTestEvent},
  TestPublisher, TestSink, TestSubscriber,
};

use crate::{stream_system::StreamSystem, stream_test_kit_spec::dilated};

#[derive(Debug)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for TestError {}

const LIMIT: usize = 1_000;
const IN: usize = 0;
const OUT1: usize = 2;
const OUT2: usize = 3;

struct FanOutIn;

impl InHandler for FanOutIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(InletId::new(0))?;
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
    cx.push(OutletId::new(1), element).map_err(StreamError::from_protocol)
  }
}

struct FanOutOut {
  waiting_for_pulls: Arc<AtomicUsize>,
}

impl OutHandler for FanOutOut {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.waiting_for_pulls.fetch_sub(1, Ordering::SeqCst) == 1 {
      self.waiting_for_pulls.store(2, Ordering::SeqCst);
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

/// `TestSetup`: `inProbe ~> TestFanOut ~> (out1Probe, out2Probe)` with the graph-level strategy.
fn setup(strategy: CancellationStrategy) -> GraphInterpreterSpecKit {
  let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let waiting = Arc::new(AtomicUsize::new(2));
  let mut upstream = GraphInterpreterSpecKit::upstream_probe("in", 0, events.clone());
  let mut fan_out = StageLogic::new(vec![0], vec![1, 2]);
  fan_out.set_label("fanOut");
  fan_out.set_in_handler(0, Box::new(FanOutIn));
  fan_out.set_out_handler(0, Box::new(FanOutOut { waiting_for_pulls: waiting.clone() }));
  fan_out.set_out_handler(1, Box::new(FanOutOut { waiting_for_pulls: waiting }));
  let mut out1 = GraphInterpreterSpecKit::downstream_probe::<i32>("out1", 1, events.clone());
  let mut out2 = GraphInterpreterSpecKit::downstream_probe::<i32>("out2", 2, events.clone());
  for stage in [&mut upstream, &mut fan_out, &mut out1, &mut out2] {
    stage.set_attributes(&Attributes::cancellation_strategy(strategy));
  }
  let connections = vec![
    Connection::new(Some((0, 0)), Some((1, 0))),
    Connection::new(Some((1, 0)), Some((2, 0))),
    Connection::new(Some((1, 1)), Some((3, 0))),
  ];
  let mut kit = GraphInterpreterSpecKit::new(vec![upstream, fan_out, out1, out2], connections, events);
  // Some basic testing that data flows.
  kit.request_downstream(OUT1, LIMIT);
  kit.request_downstream(OUT2, LIMIT);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("in"))]);
  kit.push_upstream(IN, 42, LIMIT);
  assert_eq!(
    *kit.last_events(),
    vec![
      InterpreterTestEvent::OnNext(String::from("out1"), String::from("42")),
      InterpreterTestEvent::OnNext(String::from("out2"), String::from("42")),
    ]
  );
  kit
}

fn cancel_out1(kit: &mut GraphInterpreterSpecKit, cause: Option<StreamError>) {
  kit.cancel_downstream(OUT1, cause, LIMIT);
}

/// Fires every elapsed `AfterDelay` timer until none is left (virtual time passes the delay).
fn elapse_delays(kit: &mut GraphInterpreterSpecKit) {
  loop {
    let pending = kit.interpreter().pending_cancellation_timers();
    if pending.is_empty() {
      break;
    }
    for (stage, inlet) in pending {
      kit.interpreter_mut().fire_cancellation_timer(stage, inlet);
    }
    kit.step_all();
  }
}

fn cancel(cause: Option<&StreamError>) -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel(String::from("in"), cause.cloned())
}

fn out2_complete() -> InterpreterTestEvent {
  InterpreterTestEvent::OnComplete(String::from("out2"))
}

fn out2_error(error: &StreamError) -> InterpreterTestEvent {
  InterpreterTestEvent::OnError(String::from("out2"), error.clone())
}

/// `expectCancellationWithCause(NoMoreElementsNeeded)` and `expectError(NoMoreElementsNeeded)`, in any order. The stage
/// makes this cause itself, so only its type is known here.
#[track_caller]
fn expect_no_more_elements_needed(events: &[InterpreterTestEvent]) {
  let ([InterpreterTestEvent::Cancel(inlet, Some(cause)), InterpreterTestEvent::OnError(outlet, error)]
  | [InterpreterTestEvent::OnError(outlet, error), InterpreterTestEvent::Cancel(inlet, Some(cause))]) = events
  else {
    panic!("expected a cancellation with a cause and a failure, got {events:?}");
  };
  assert_eq!((inlet.as_str(), outlet.as_str()), ("in", "out2"));
  assert!(cause.downcast_ref::<NoMoreElementsNeededError>().is_some(), "{events:?}");
  assert!(error.downcast_ref::<NoMoreElementsNeededError>().is_some(), "{events:?}");
}

fn te() -> StreamError {
  StreamError::from_error(TestError("This is a TestException"))
}

#[test]
fn complete_stage_completes_if_no_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::CompleteStage);
  cancel_out1(&mut kit, None);
  assert_eq!(*kit.last_events(), vec![cancel(None), out2_complete()]);
}

#[test]
fn complete_stage_completes_and_propagates_cause_if_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::CompleteStage);
  let error = te();
  cancel_out1(&mut kit, Some(error.clone()));
  assert_eq!(*kit.last_events(), vec![cancel(Some(&error)), out2_complete()]);
}

#[test]
fn fail_stage_fails_if_no_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::FailStage);
  cancel_out1(&mut kit, None);
  let events = kit.last_events();
  expect_no_more_elements_needed(&events);
  assert!(matches!(events[0], InterpreterTestEvent::Cancel(..)), "the cancellation comes first, got {events:?}");
}

#[test]
fn fail_stage_fails_if_failure_cancellation() {
  let mut kit = setup(CancellationStrategy::FailStage);
  let error = te();
  cancel_out1(&mut kit, Some(error.clone()));
  assert_eq!(*kit.last_events(), vec![cancel(Some(&error)), out2_error(&error)]);
}

#[test]
fn propagate_failure_completes_if_no_failure() {
  let mut kit = setup(CancellationStrategy::PropagateFailure);
  cancel_out1(&mut kit, None);
  assert_eq!(*kit.last_events(), vec![cancel(None), out2_complete()]);
}

#[test]
fn propagate_failure_propagates_failure() {
  let mut kit = setup(CancellationStrategy::PropagateFailure);
  let error = te();
  cancel_out1(&mut kit, Some(error.clone()));
  assert_eq!(*kit.last_events(), vec![cancel(Some(&error)), out2_error(&error)]);
}

fn after_delay_fail_stage() -> CancellationStrategy {
  CancellationStrategy::after_delay(Duration::from_millis(500), CancellationStrategy::FailStage)
}

#[test]
fn after_delay_applies_given_strategy_after_delay() {
  let mut kit = setup(after_delay_fail_stage());
  cancel_out1(&mut kit, None);
  assert!(kit.last_events().is_empty(), "nothing propagates before the delay elapses");
  elapse_delays(&mut kit);
  expect_no_more_elements_needed(&kit.last_events());
}

#[test]
fn after_delay_prevents_further_elements_from_coming_through() {
  let mut kit = setup(after_delay_fail_stage());
  kit.request_downstream(OUT1, LIMIT);
  kit.request_downstream(OUT2, LIMIT);
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("in"))]);
  cancel_out1(&mut kit, None);
  kit.push_upstream(IN, 123, LIMIT);
  // Cancellation has not propagated yet, so the element still reaches out2 but not out1.
  assert_eq!(*kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("out2"), String::from("123"))]);
  elapse_delays(&mut kit);
  expect_no_more_elements_needed(&kit.last_events());
}

/// Asks for one element and counts the pushes that reach it.
struct CountPushes(Arc<AtomicUsize>);

impl InHandler for CountPushes {
  fn on_push(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A sink that cancelled its inlet under `AfterDelay` before the requested element arrived. The
/// element is a clone of `element`, so its count tells whether the stream still holds it.
fn element_arrives_during_the_delay(element: &Arc<i32>) -> (GraphInterpreterSpecKit, Arc<AtomicUsize>) {
  let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
  let pushes = Arc::new(AtomicUsize::new(0));
  let upstream = GraphInterpreterSpecKit::upstream_probe("in", 0, events.clone());
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(CountPushes(pushes.clone())));
  sink.set_attributes(&Attributes::cancellation_strategy(after_delay_fail_stage()));
  sink.set_pre_start(|cx| {
    cx.set_keep_going(true);
    cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)
  });
  let connections = vec![Connection::new(Some((0, 0)), Some((1, 0)))];
  let mut kit = GraphInterpreterSpecKit::new(vec![upstream, sink], connections, events);
  kit.step_all();
  kit.last_events();
  kit.interpreter_mut().with_stage_context(SINK, |cx| cx.cancel(InletId::new(0), None)).unwrap();
  kit.push_upstream(IN, element.clone(), LIMIT);
  (kit, pushes)
}

const SINK: usize = 1;

fn sink_has_element(kit: &mut GraphInterpreterSpecKit) -> bool {
  kit.interpreter_mut().with_stage_context(SINK, |cx| cx.is_available_in(InletId::new(0))).unwrap()
}

/// `EagerTerminateInput` ignores the push and leaves the element in the slot
/// (`GraphStage.scala:142-145,775-788`). No upstream case looks at the inlet during the delay; the
/// published `pekko-stream` artifact shows the same values.
#[test]
fn after_delay_keeps_an_element_that_arrives_during_the_delay() {
  let element = Arc::new(7);
  let (mut kit, pushes) = element_arrives_during_the_delay(&element);
  assert_eq!(pushes.load(Ordering::SeqCst), 0, "the stage does not see the push");
  assert!(sink_has_element(&mut kit));
  let grabbed = kit.interpreter_mut().with_stage_context(SINK, |cx| cx.grab::<Arc<i32>>(InletId::new(0))).unwrap();
  assert_eq!(grabbed.unwrap(), element);
  assert!(!sink_has_element(&mut kit));
}

/// The timer cancels as usual, which discards the element of an open upstream
/// (`GraphInterpreter.scala:920-935`).
#[test]
fn after_delay_discards_the_element_when_the_timer_fires() {
  let element = Arc::new(7);
  let (mut kit, _) = element_arrives_during_the_delay(&element);
  assert_eq!(Arc::strong_count(&element), 2, "the inlet holds the element");
  elapse_delays(&mut kit);
  assert_eq!(*kit.last_events(), vec![cancel(None)]);
  assert!(!sink_has_element(&mut kit));
  assert_eq!(Arc::strong_count(&element), 1);
}

/// `EagerTerminateInput` ends the stage with its upstream. The element stays on the connection until
/// the interpreter finishes (`GraphInterpreter.scala:398-409`).
#[test]
fn after_delay_releases_the_element_when_the_upstream_ends_during_the_delay() {
  let element = Arc::new(7);
  let (mut kit, _) = element_arrives_during_the_delay(&element);
  assert_eq!(Arc::strong_count(&element), 2, "the inlet holds the element");
  kit.interpreter_mut().with_stage_context(IN, |cx| cx.complete(OutletId::new(0))).unwrap();
  kit.step_all();
  assert!(kit.interpreter().is_completed(), "the end of the upstream ended the sink");
  assert!(kit.interpreter().pending_cancellation_timers().is_empty());
  kit.interpreter_mut().finish();
  assert_eq!(Arc::strong_count(&element), 1);
}

#[derive(Clone, Debug, PartialEq)]
struct A(String);

#[derive(Clone, Debug, PartialEq)]
struct B(i32);

/// One direction of `NaiveBidiStage`. The handlers that it leaves alone end the whole stage.
struct Direction<T>(usize, PhantomData<fn() -> T>);

impl<T> Direction<T> {
  fn boxed(index: usize) -> Box<Self> {
    Box::new(Self(index, PhantomData))
  }
}

impl<T: Send + 'static> InHandler for Direction<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(self.0))?;
    cx.push(OutletId::new(self.0), element).map_err(StreamError::from_protocol)
  }
}

impl<T: Send + 'static> OutHandler for Direction<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(InletId::new(self.0)).map_err(StreamError::from_protocol)
  }
}

/// `CancellationStrategySpec.scala:237-258`.
struct NaiveBidiStage;

impl GraphStage for NaiveBidiStage {
  type Shape = BidiShape<A, A, B, B>;
  type Mat = NotUsed;

  fn inlet_count(&self) -> usize {
    2
  }

  fn outlet_count(&self) -> usize {
    2
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    BidiShape::new(
      FlowShape::new(Inlet::new(stage, 0), Outlet::new(stage, 0)),
      FlowShape::new(Inlet::new(stage, 1), Outlet::new(stage, 1)),
    )
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    outs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_attributes(cx.inherited());
    logic.set_in_handler(0, Direction::<A>::boxed(0));
    logic.set_out_handler(0, Direction::<A>::boxed(0));
    logic.set_in_handler(1, Direction::<B>::boxed(1));
    logic.set_out_handler(1, Direction::<B>::boxed(1));
    Ok((logic, NotUsed))
  }
}

/// `CancellationStrategySpec.scala:260-286`: delays the end that comes from upstream.
struct DelayCompletionSignal<T>(Duration, PhantomData<fn() -> T>);

struct DelayedEnd<T> {
  timers: StageTimers,
  delay: Duration,
  end: Arc<Mutex<Option<StreamError>>>,
  element: PhantomData<fn() -> T>,
}

impl<T: Send + 'static> InHandler for DelayedEnd<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.timers.schedule_once(TimerKey::STAGE, self.delay).map_err(StreamError::from_error)
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    *self.end.lock().unwrap() = Some(error);
    self.timers.schedule_once(TimerKey::STAGE, self.delay).map_err(StreamError::from_error)
  }
}

struct EndNow(Arc<Mutex<Option<StreamError>>>);

impl TimerHandler for EndNow {
  fn on_timer(&mut self, cx: &mut StageContext<'_>, _: TimerKey) -> Result<(), StreamError> {
    let end = self.0.lock().unwrap().take();
    match end {
      | Some(error) => cx.fail_stage(error),
      | None => cx.complete_stage(),
    }
    Ok(())
  }
}

impl<T: Send + 'static> FlowStage for DelayCompletionSignal<T> {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (registry, id) = cx.env().timers().zip(cx.stage_id()).expect("the timers of a running stream");
    let end = Arc::new(Mutex::new(None));
    let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
    logic.set_attributes(cx.inherited());
    let delayed =
      DelayedEnd::<T> { timers: registry.stage_timers(id), delay: self.0, end: end.clone(), element: PhantomData };
    logic.set_in_handler(0, Box::new(delayed));
    logic.set_out_handler(0, Direction::<T>::boxed(0));
    registry.install(&mut logic, id, Box::new(EndNow(end)));
    Ok((logic, NotUsed))
  }
}

impl<T: Send + 'static> TypedFlowStage for DelayCompletionSignal<T> {
  type In = T;
  type Out = T;
}

fn delay_completion<T: Send + 'static>(delay: Duration) -> GraphFlow<T, T, NotUsed> {
  GraphFlow::from_flow_stage(DelayCompletionSignal::<T>(delay, PhantomData))
}

/// `doOnCancel` as a flow of [`A`].
struct RecordCancellation(DoOnCancelStage<A>);

impl FlowStage for RecordCancellation {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    self.0.create_logic_and_materialized_value(in_conn, out_conn, cx)
  }
}

impl TypedFlowStage for RecordCancellation {
  type In = A;
  type Out = A;
}

/// `RaceTestSetup` (`CancellationStrategySpec.scala:139-163`).
///
/// A `Subscription` of fraktor cancels without a cause, so `doOnCancel` right behind `toStream` records the
/// cause that `toStream` would get.
struct RaceTestSetup {
  kill_switch: SharedKillSwitch,
  from_stream: Arc<TestSubscriber<B>>,
  cancellation: Receiver<Option<StreamError>>,
  _to_stream: Arc<TestPublisher<A>>,
  _system: StreamSystem,
}

impl RaceTestSetup {
  fn new(strategy: CancellationStrategy) -> Self {
    let system = StreamSystem::start();
    let to_stream = TestPublisher::probe();
    let kill_switch = KillSwitches::shared("test");
    let delay = dilated(Duration::from_millis(200));
    let (causes, cancellation) = channel();
    let record = DoOnCancelStage::new(move |cause, _| causes.send(cause.cloned()).expect("the test is running"));
    let killable = Flow::from_graph(GraphFlow::from_flow_stage(kill_switch.flow::<A>()))
      .via_stage(MapStage::new(|a: A| B(a.0.parse().expect("a number"))));
    let stack = BidiFlow::from_stage(NaiveBidiStage)
      .atop(BidiFlow::from_flows(delay_completion::<A>(delay), delay_completion::<B>(delay)))
      .join(killable.graph().clone());
    let from_stream = Source::from_publisher(to_stream.clone())
      .via_stage(RecordCancellation(record))
      .via(Flow::from_graph(stack))
      .to_mat(TestSink::probe(), Keep::right)
      .add_attributes(Attributes::cancellation_strategy(strategy))
      .run(&system)
      .expect("materialized");
    from_stream.request(1);
    to_stream.send_next(A(String::from("125")));
    from_stream.expect_next(B(125));
    Self { kill_switch, from_stream, cancellation, _to_stream: to_stream, _system: system }
  }

  /// `killSwitch.abort(theError)` and `toStream.expectCancellationWithCause(theError)`.
  fn abort(&self) {
    self.kill_switch.abort(StreamError::from_error(TestError(DUCK)));
    let cause = self.cancellation.recv_timeout(dilated(Duration::from_secs(3))).expect("a cancellation");
    expect_duck(&cause.expect("a cause"));
  }
}

const DUCK: &str = "Duck meowed";

fn expect_duck(error: &StreamError) {
  assert_eq!(error.downcast_ref::<TestError>().map(|error| error.0), Some(DUCK), "{error}");
}

/// `CancellationStrategySpec.scala:114-123`.
#[test]
fn races_accidentally_convert_errors_to_completions_when_complete_stage_strategy_is_chosen() {
  let setup = RaceTestSetup::new(CancellationStrategy::CompleteStage);
  setup.abort();
  setup.from_stream.expect_complete();
}

/// `CancellationStrategySpec.scala:124-130`.
#[test]
fn races_are_prevented_by_propagate_failure_strategy() {
  let setup = RaceTestSetup::new(CancellationStrategy::PropagateFailure);
  setup.abort();
  expect_duck(&setup.from_stream.expect_error());
}

/// `CancellationStrategySpec.scala:131-137`.
#[test]
fn races_are_prevented_by_after_delay_strategy() {
  let delay = dilated(Duration::from_millis(500));
  let setup = RaceTestSetup::new(CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage));
  setup.abort();
  expect_duck(&setup.from_stream.expect_error());
}
