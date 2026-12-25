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

//! Reactive Streams behaviour of the `Source::via_stage` bridge that hosts `Source::log` (#256).

extern crate fraktor_actor;

#[allow(dead_code, reason = "shared test support modules expose helpers used by sibling specs")]
mod support {
  mod test_system;
  mod test_time;

  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  error, fmt,
  future::poll_fn,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::Poll,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogEvent, LogLevel, Warning},
  },
  event::EventClass,
};
use fraktor_stream_kernel::async_map::map_async::MapAsyncStage;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, LogLevelsAttribute},
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  operators::{FlowStage, LogStage, TypedFlowStage},
  stage::{CancellationStrategy, CreateContext, InHandler, OutHandler, StageContext, StageLogic},
  supervision::SupervisionDecider,
  traversal::NotUsed,
};
use support::{TestSystem, TestTime};

#[derive(Debug, Clone, PartialEq)]
enum Signal {
  Subscribe,
  Next(i32),
  Error(String),
  Complete,
}

/// Records every signal in order; requests `initial` on subscribe and keeps the subscription.
struct Recorder {
  signals: Arc<Mutex<Vec<Signal>>>,
  initial: i64,
  subscription: Arc<Mutex<Option<Arc<dyn Subscription>>>>,
}

impl Recorder {
  fn new(initial: i64) -> (Arc<Self>, Arc<Mutex<Vec<Signal>>>) {
    let signals = Arc::new(Mutex::new(Vec::new()));
    let recorder = Arc::new(Self { signals: signals.clone(), initial, subscription: Arc::new(Mutex::new(None)) });
    (recorder, signals)
  }
}

impl Subscriber<i32> for Recorder {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
    self.signals.lock().expect("signals").push(Signal::Subscribe);
    *self.subscription.lock().expect("subscription") = Some(subscription.clone());
    subscription.request(self.initial);
  }

  fn on_next(&self, element: i32) {
    self.signals.lock().expect("signals").push(Signal::Next(element));
  }

  fn on_error(&self, error: StreamError) {
    self.signals.lock().expect("signals").push(Signal::Error(error.to_string()));
  }

  fn on_complete(&self) {
    self.signals.lock().expect("signals").push(Signal::Complete);
  }
}

/// Emits `1..=limit` synchronously as demand arrives, then completes; records how many it emitted
/// when the subscriber saw its first element.
struct CountingPublisher {
  limit: i32,
  emitted: Arc<AtomicUsize>,
  over_deliver: bool,
}

struct CountingSubscription {
  subscriber: Arc<dyn Subscriber<i32>>,
  state: Mutex<(i32, bool)>,
  limit: i32,
  emitted: Arc<AtomicUsize>,
  over_deliver: bool,
}

impl Subscription for CountingSubscription {
  fn request(&self, n: i64) {
    let burst = if self.over_deliver { n.saturating_add(1) } else { n };
    for _ in 0..burst {
      let next = {
        let mut state = self.state.lock().expect("state");
        if state.1 {
          return;
        }
        if state.0 >= self.limit {
          state.1 = true;
          None
        } else {
          state.0 += 1;
          Some(state.0)
        }
      };
      match next {
        | Some(value) => {
          self.emitted.fetch_add(1, Ordering::SeqCst);
          self.subscriber.on_next(value);
        },
        | None => {
          self.subscriber.on_complete();
          return;
        },
      }
    }
  }

  fn cancel(&self) {
    self.state.lock().expect("state").1 = true;
  }
}

impl Publisher<i32> for CountingPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) {
    let subscription = Arc::new(CountingSubscription {
      subscriber: subscriber.clone(),
      state: Mutex::new((0, false)),
      limit: self.limit,
      emitted: self.emitted.clone(),
      over_deliver: self.over_deliver,
    });
    subscriber.on_subscribe(subscription);
  }
}

#[derive(Debug)]
struct TestException;

impl fmt::Display for TestException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Boom!")
  }
}

impl error::Error for TestException {}

fn setup(name: &str) -> (ActorSystem, StreamMaterializer) {
  let (system, supervisor) = TestSystem::start(name);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, materializer)
}

fn wait_until(system: &mut ActorSystem, mut cond: impl FnMut() -> bool) {
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while !cond() && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
}

fn run(
  system: &mut ActorSystem,
  source: Source<i32>,
  materializer: &StreamMaterializer,
  initial: i64,
) -> Arc<Mutex<Vec<Signal>>> {
  let (recorder, signals) = Recorder::new(initial);
  let () = source.run_with(&Sink::from_subscriber(recorder), materializer);
  wait_until(system, || matches!(signals.lock().expect("signals").last(), Some(Signal::Complete | Signal::Error(_))));
  signals
}

#[test]
fn delivers_elements_while_a_synchronous_upstream_keeps_emitting() {
  let (mut system, mat) = setup("SourceViaStageBridge-1");
  let emitted = Arc::new(AtomicUsize::new(0));
  let emitted_at_first_next = Arc::new(AtomicUsize::new(usize::MAX));
  let publisher = Arc::new(CountingPublisher { limit: 1_000, emitted: emitted.clone(), over_deliver: false });
  let probe = emitted;
  let first = emitted_at_first_next.clone();
  struct FirstNext {
    emitted: Arc<AtomicUsize>,
    first: Arc<AtomicUsize>,
  }
  impl Subscriber<i32> for FirstNext {
    fn on_subscribe(&self, subscription: Arc<dyn Subscription>) {
      subscription.request(i64::MAX);
    }

    fn on_next(&self, _element: i32) {
      let _first = self.first.compare_exchange(
        usize::MAX,
        self.emitted.load(Ordering::SeqCst),
        Ordering::SeqCst,
        Ordering::SeqCst,
      );
    }

    fn on_error(&self, _error: StreamError) {}

    fn on_complete(&self) {}
  }
  let () = Source::from_publisher(publisher)
    .log("bridge")
    .run_with(&Sink::from_subscriber(Arc::new(FirstNext { emitted: probe, first })), &mat);
  wait_until(&mut system, || emitted_at_first_next.load(Ordering::SeqCst) != usize::MAX);
  let at_first = emitted_at_first_next.load(Ordering::SeqCst);
  assert!(at_first <= 2, "the first element reached downstream only after {at_first} upstream elements");
}

#[test]
fn subscribes_downstream_before_an_immediate_upstream_failure() {
  let (mut system, mat) = setup("SourceViaStageBridge-2");
  let signals = run(&mut system, Source::failed(StreamError::from_error(TestException)).log("bridge"), &mat, 1);
  assert_eq!(*signals.lock().expect("signals"), vec![Signal::Subscribe, Signal::Error("Boom!".into())]);
}

#[test]
fn fails_a_non_positive_request_by_rule_3_9() {
  let (mut system, mat) = setup("SourceViaStageBridge-3");
  let signals = run(&mut system, Source::from_vec(vec![1, 2, 3]).log("bridge"), &mat, 0);
  let signals = signals.lock().expect("signals").clone();
  assert_eq!(signals.len(), 2, "{signals:?}");
  assert_eq!(signals[0], Signal::Subscribe);
  assert!(matches!(&signals[1], Signal::Error(msg) if msg.contains("rule 3.9")), "{signals:?}");
}

#[test]
fn fails_instead_of_completing_when_upstream_pushes_without_demand() {
  let (mut system, mat) = setup("SourceViaStageBridge-4");
  let publisher = Arc::new(CountingPublisher { limit: 10, emitted: Arc::new(AtomicUsize::new(0)), over_deliver: true });
  let signals = run(&mut system, Source::from_publisher(publisher).log("bridge"), &mat, 1);
  let signals = signals.lock().expect("signals").clone();
  assert!(!signals.contains(&Signal::Complete), "{signals:?}");
  assert!(matches!(signals.last(), Some(Signal::Error(_))), "{signals:?}");
}

#[test]
fn delivers_normally_with_deferred_cancellation() {
  let (mut system, mat) = setup("SourceViaStageBridge-5");
  let deferred = Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    Duration::from_secs(1),
    CancellationStrategy::CompleteStage,
  ));
  let signals = run(&mut system, Source::from_vec(vec![1, 2]).log("bridge").with_attributes(deferred), &mat, i64::MAX);
  assert_eq!(
    *signals.lock().expect("signals"),
    [Signal::Subscribe, Signal::Next(1), Signal::Next(2), Signal::Complete]
  );
}

#[test]
fn delays_upstream_cancellation_until_the_timer_fires() {
  let (mut system, mat) = setup("BridgeDelay");
  let upstream = ActorOutputBoundary::<i32>::new();
  let cancellations = Arc::new(AtomicUsize::new(0));
  let observed = cancellations.clone();
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      observed.fetch_add(1, Ordering::SeqCst);
    }),
  );
  let delay = TestTime::dilated(Duration::from_millis(100));
  let attrs =
    Attributes::cancellation_strategy(CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage));
  let (recorder, _) = Recorder::new(1);
  let () = Source::from_publisher(upstream)
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), &mat);
  let sub = recorder.subscription.lock().expect("subscription").take().expect("subscribed");
  sub.cancel();
  assert_eq!(cancellations.load(Ordering::SeqCst), 0);
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while cancellations.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  assert_eq!(cancellations.load(Ordering::SeqCst), 1);
}

#[test]
fn releases_subscribers_on_completion_and_failure() {
  let (mut system, mat) = setup("BridgeRelease");
  for source in [Source::single(1), Source::failed(StreamError::from_error(TestException))] {
    let (recorder, _) = Recorder::new(i64::MAX);
    let weak = Arc::downgrade(&recorder);
    let () = source.log("bridge").run_with(&Sink::from_subscriber(recorder), &mat);
    wait_until(&mut system, || weak.upgrade().is_none());
    assert!(weak.upgrade().is_none());
  }
}

#[test]
fn extractor_can_cancel_its_subscription() {
  let (mut system, mat) = setup("BridgeCancel");
  let (recorder, signals) = Recorder::new(1);
  let weak = Arc::downgrade(&recorder);
  let target = weak.clone();
  let source = Source::from_vec(vec![1, 2]).log_with_extract("bridge", move |value| {
    if let Some(rec) = target.upgrade() {
      if let Some(sub) = rec.subscription.lock().expect("subscription").clone() {
        sub.cancel();
      }
    }
    *value
  });
  let () = source.run_with(&Sink::from_subscriber(recorder), &mat);
  wait_until(&mut system, || weak.upgrade().is_none());
  let seen = signals.lock().expect("signals").clone();
  assert!(!seen.contains(&Signal::Next(2)), "cancelled subscription must not receive element 2: {seen:?}");
  assert!(!seen.contains(&Signal::Complete), "cancelled subscription must not complete: {seen:?}");
  assert!(weak.upgrade().is_none());
}

#[test]
fn resumes_a_pending_map_async_on_wake() {
  let (mut system, mat) = setup("BridgeWake");
  let wake = Arc::new(Mutex::new(None));
  let slot = wake.clone();
  let stage = MapAsyncStage::new(1, move |value: i32| {
    let slot = slot.clone();
    let mut pending = true;
    Ok(poll_fn(move |cx| {
      if pending {
        pending = false;
        *slot.lock().expect("slot") = Some(cx.waker().clone());
        Poll::Pending
      } else {
        Poll::Ready(Ok(value + 1))
      }
    }))
  });
  let (recorder, signals) = Recorder::new(i64::MAX);
  let () = Source::single(1).via_stage(stage).run_with(&Sink::from_subscriber(recorder), &mat);
  wait_until(&mut system, || wake.lock().expect("slot").is_some());
  assert_eq!(*signals.lock().expect("signals"), [Signal::Subscribe]);
  let waker = wake.lock().expect("slot").take().expect("pending");
  waker.wake();
  wait_until(&mut system, || matches!(signals.lock().expect("signals").last(), Some(Signal::Complete)));
  assert_eq!(*signals.lock().expect("signals"), [Signal::Subscribe, Signal::Next(2), Signal::Complete]);
}

#[test]
fn resumes_after_a_panicking_display_in_fallible_extract() {
  struct Value(i32);
  impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
      assert_ne!(self.0, 1);
      self.0.fmt(f)
    }
  }
  let (mut system, mat) = setup("BridgeDisplay");
  let stage = LogStage::try_with_extract("bridge", |v: &i32| Ok::<_, TestException>(Value(*v)));
  let source = Source::from_vec(vec![1, 2])
    .via_stage(stage)
    .with_attributes(Attributes::supervision_strategy(SupervisionDecider::resuming()));
  let signals = run(&mut system, source, &mat, i64::MAX);
  assert_eq!(*signals.lock().expect("signals"), [Signal::Subscribe, Signal::Next(2), Signal::Complete]);
}

#[test]
fn attributes_applied_after_log_override_the_upstream_ones() {
  let (mut system, mat) = setup("SourceViaStageBridge-6");
  let stream = system.event_stream();
  stream.set_log_level(LogLevel::Debug);
  let records = Arc::new(Mutex::new(Vec::<String>::new()));
  let sink = records.clone();
  let reference = system.function_ref("warningProbe", move |_sender, message| {
    if let Some(ev) = message.downcast_ref::<Warning>() {
      sink.lock().expect("records").push(ev.message().unwrap_or_default().to_string());
    }
  });
  stream.subscribe(Some(reference), EventClass::of::<Warning>());
  let off = LogLevelsAttribute::OFF;
  let () = Source::single(7)
    .with_attributes(Attributes::log_levels(off, off, off))
    .log("bridge")
    .with_attributes(Attributes::log_levels(LogLevel::Warning, LogLevel::Warning, LogLevel::Warning))
    .run_with(&Sink::from_subscriber(Recorder::new(i64::MAX).0), &mat);
  let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
  while records.lock().expect("records").len() < 2 && Instant::now() < deadline {
    system.run_until_idle();
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  assert_eq!(*records.lock().expect("records"), vec!["[bridge] Element: 7", "[bridge] Upstream finished."]);
}

mod generic {
  #[derive(Debug)]
  pub(super) struct Inner;
}

#[derive(Debug)]
struct Wrapped<T>(T);

impl<T> fmt::Display for Wrapped<T> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("wrapped")
  }
}

impl<T: fmt::Debug> error::Error for Wrapped<T> {}

#[test]
fn simple_type_name_of_a_generic_error_drops_its_type_arguments() {
  let error = StreamError::from_error(Wrapped(generic::Inner));
  assert_eq!(error.simple_type_name(), "Wrapped");
}

fn observe_cancel(mat: &StreamMaterializer, delay: Duration) -> (Arc<dyn Subscription>, Arc<Mutex<Vec<Instant>>>) {
  let upstream = ActorOutputBoundary::<i32>::new();
  let events = Arc::new(Mutex::new(Vec::new()));
  let observed = events.clone();
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      observed.lock().unwrap().push(Instant::now());
    }),
  );
  let attrs =
    Attributes::cancellation_strategy(CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage));
  let (recorder, _) = Recorder::new(1);
  let () = Source::from_publisher(upstream)
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), mat);
  let sub = recorder.subscription.lock().unwrap().take().unwrap();
  (sub, events)
}

#[test]
fn default_after_delay_observes_deadline_once() {
  let mat = StreamMaterializer::defaults();
  let delay = TestTime::dilated(Duration::from_millis(200));
  let (sub, events) = observe_cancel(&mat, delay);
  let start = Instant::now();
  sub.cancel();
  let immediate = events.lock().unwrap().len();
  let before = delay - TestTime::dilated(Duration::from_millis(10));
  thread::sleep(before.saturating_sub(start.elapsed()));
  let early = events.lock().unwrap().iter().filter(|time| time.duration_since(start) < delay).count();
  let limit = TestTime::dilated(Duration::from_secs(2));
  while start.elapsed() < delay || (events.lock().unwrap().is_empty() && start.elapsed() < limit) {
    thread::sleep(TestTime::dilated(Duration::from_millis(1)));
  }
  let after = events.lock().unwrap().len();
  sub.cancel();
  mat.advance_subscription_timeouts(5000);
  thread::sleep(TestTime::dilated(Duration::from_millis(20)));
  let times: Vec<_> = events.lock().unwrap().iter().map(|t| t.duration_since(start)).collect();
  assert_eq!((immediate, early, after, times.len()), (0, 0, 1, 1), "delay={delay:?}, upstream={times:?}");
  assert!(times[0] >= delay);
}

#[test]
fn long_after_delay_is_accepted_by_hosted_interpreter_and_aborts_on_shutdown() {
  let (mut system, mat) = setup("BridgeLongDelay");
  let upstream = ActorOutputBoundary::<i32>::new();
  let cancels = Arc::new(AtomicUsize::new(0));
  let count = cancels.clone();
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      count.fetch_add(1, Ordering::SeqCst);
    }),
  );
  let attrs = Attributes::cancellation_strategy(CancellationStrategy::after_delay(
    Duration::from_secs(365 * 86400),
    CancellationStrategy::CompleteStage,
  ));
  let (recorder, _) = Recorder::new(1);
  let () = Source::from_publisher(upstream)
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), &mat);
  let sub = recorder.subscription.lock().expect("subscription").take().expect("subscribed");
  sub.cancel();
  system.run_until_idle();
  assert_eq!(cancels.load(Ordering::SeqCst), 0);
  mat.shutdown();
  wait_until(&mut system, || cancels.load(Ordering::SeqCst) == 1);
  assert_eq!(cancels.load(Ordering::SeqCst), 1);
}

#[test]
fn linked_and_optional_timers_share_the_std_provider() {
  use fraktor_actor_port::{deadline_timer, execution_host};
  let timer = execution_host().deadline_timer().expect("std host");
  assert!(std::ptr::addr_eq(timer, deadline_timer()));
}

#[test]
fn upstream_completion_before_deadline_suppresses_late_cancel() {
  let mat = StreamMaterializer::defaults();
  let upstream = ActorOutputBoundary::<i32>::new();
  let count = Arc::new(AtomicUsize::new(0));
  let observed = count.clone();
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      observed.fetch_add(1, Ordering::SeqCst);
    }),
  );
  let delay = TestTime::dilated(Duration::from_millis(60));
  let attrs =
    Attributes::cancellation_strategy(CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage));
  let (recorder, signals) = Recorder::new(1);
  let () = Source::from_publisher(upstream.clone())
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), &mat);
  let sub = recorder.subscription.lock().unwrap().take().unwrap();
  sub.cancel();
  upstream.offer_upstream(1);
  upstream.complete_upstream();
  thread::sleep(TestTime::dilated(Duration::from_millis(120)));
  sub.cancel();
  assert_eq!(count.load(Ordering::SeqCst), 0);
  assert_eq!(*signals.lock().unwrap(), [Signal::Subscribe]);
}

#[test]
fn pre_start_failure_still_delivers_on_subscribe_before_on_error() {
  #[derive(Clone)]
  struct PreStartFailFlow;
  struct NoopHandler;
  impl InHandler for NoopHandler {
    fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }
  }
  impl OutHandler for NoopHandler {
    fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
      Ok(())
    }
  }
  impl TypedFlowStage for PreStartFailFlow {
    type In = i32;
    type Out = i32;
  }
  impl FlowStage for PreStartFailFlow {
    type Mat = NotUsed;

    fn create_logic_and_materialized_value(
      &self,
      in_conn: usize,
      out_conn: usize,
      _cx: &CreateContext<'_>,
    ) -> Result<(StageLogic, NotUsed), StreamError> {
      let mut logic = StageLogic::new(vec![in_conn], vec![out_conn]);
      logic.set_label("pre-start-fail");
      logic.set_pre_start(|_| Err(StreamError::from_message("preStart boom")));
      logic.set_in_handler(0, Box::new(NoopHandler));
      logic.set_out_handler(0, Box::new(NoopHandler));
      Ok((logic, NotUsed))
    }
  }

  let (mut system, mat) = setup("SourceViaStageBridge-PreStartFail");
  let signals = run(&mut system, Source::from_vec(vec![1]).via_stage(PreStartFailFlow), &mat, 1);
  assert_eq!(*signals.lock().expect("signals"), vec![Signal::Subscribe, Signal::Error("preStart boom".into())]);
}

/// Counts what the bridge does with its subscription.
#[derive(Default)]
struct CountedSubscription {
  requested: AtomicUsize,
  cancelled: AtomicUsize,
}

impl Subscription for CountedSubscription {
  fn request(&self, _n: i64) {
    self.requested.fetch_add(1, Ordering::SeqCst);
  }

  fn cancel(&self) {
    self.cancelled.fetch_add(1, Ordering::SeqCst);
  }
}

/// Keeps its subscriber, so that a test subscribes it when it wants to.
#[derive(Default)]
struct LatePublisher(Mutex<Option<Arc<dyn Subscriber<i32>>>>);

impl LatePublisher {
  fn hand_out(&self, subscription: &Arc<CountedSubscription>) {
    let subscriber = self.0.lock().expect("subscriber").clone().expect("the bridge subscribed");
    subscriber.on_subscribe(subscription.clone());
  }
}

impl Publisher<i32> for LatePublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) {
    *self.0.lock().expect("subscriber") = Some(subscriber);
  }
}

#[derive(Clone)]
struct FailsInPreStart;

impl TypedFlowStage for FailsInPreStart {
  type In = i32;
  type Out = i32;
}

impl FlowStage for FailsInPreStart {
  type Mat = NotUsed;

  fn create_logic_and_materialized_value(
    &self,
    in_conn: usize,
    out_conn: usize,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let (mut logic, mat) = LogStage::<i32>::new("late").create_logic_and_materialized_value(in_conn, out_conn, cx)?;
    logic.set_pre_start(|_| Err(StreamError::from_error(TestException)));
    Ok((logic, mat))
  }
}

/// A subscription that arrives after the stage has stopped is cancelled
/// (`BatchingActorInputBoundary.receiveSubscribe`, `ActorGraphInterpreter.scala:285-292`).
#[test]
fn a_subscription_after_the_end_of_the_stage_is_cancelled() {
  let (mut system, mat) = setup("SourceViaStageBridge-late");
  let publisher = Arc::new(LatePublisher::default());
  let signals = run(&mut system, Source::from_publisher(publisher.clone()).via_stage(FailsInPreStart), &mat, 1);
  assert_eq!(*signals.lock().expect("signals"), vec![Signal::Subscribe, Signal::Error("Boom!".into())]);
  let subscription = Arc::new(CountedSubscription::default());
  publisher.hand_out(&subscription);
  wait_until(&mut system, || subscription.cancelled.load(Ordering::SeqCst) > 0);
  assert_eq!(subscription.cancelled.load(Ordering::SeqCst), 1, "the upstream must not stay subscribed");
  assert_eq!(subscription.requested.load(Ordering::SeqCst), 0);
}

/// Reactive Streams rule 2.5 (`ActorGraphInterpreter.scala:293-294`).
#[test]
fn a_second_subscription_is_cancelled_and_the_first_one_stays() {
  let (mut system, mat) = setup("SourceViaStageBridge-twice");
  let (recorder, _signals) = Recorder::new(1);
  let (first, second) = (Arc::new(CountedSubscription::default()), Arc::new(CountedSubscription::default()));
  let publisher = Arc::new(LatePublisher::default());
  let () = Source::from_publisher(publisher.clone()).log("twice").run_with(&Sink::from_subscriber(recorder), &mat);
  publisher.hand_out(&first);
  publisher.hand_out(&second);
  wait_until(&mut system, || second.cancelled.load(Ordering::SeqCst) > 0 && first.requested.load(Ordering::SeqCst) > 0);
  assert_eq!((first.requested.load(Ordering::SeqCst), first.cancelled.load(Ordering::SeqCst)), (1, 0));
  assert_eq!((second.requested.load(Ordering::SeqCst), second.cancelled.load(Ordering::SeqCst)), (0, 1));
}
