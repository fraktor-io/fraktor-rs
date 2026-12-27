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

//! Reactive Streams behaviour at the ends of an island that runs `Source::via_stage` (#256).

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
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.signals.lock().expect("signals").push(Signal::Subscribe);
    *self.subscription.lock().expect("subscription") = Some(subscription.clone());
    subscription.request(self.initial)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.signals.lock().expect("signals").push(Signal::Next(element));
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.signals.lock().expect("signals").push(Signal::Error(error.to_string()));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.signals.lock().expect("signals").push(Signal::Complete);
    Ok(())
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
  fn request(&self, n: i64) -> Result<(), StreamError> {
    let burst = if self.over_deliver { n.saturating_add(1) } else { n };
    for _ in 0..burst {
      let next = {
        let mut state = self.state.lock().expect("state");
        if state.1 {
          return Ok(());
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
          self.subscriber.on_next(value)?;
        },
        | None => {
          self.subscriber.on_complete()?;
          return Ok(());
        },
      }
    }
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.state.lock().expect("state").1 = true;
    Ok(())
  }
}

impl Publisher<i32> for CountingPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    let subscription = Arc::new(CountingSubscription {
      subscriber: subscriber.clone(),
      state: Mutex::new((0, false)),
      limit: self.limit,
      emitted: self.emitted.clone(),
      over_deliver: self.over_deliver,
    });
    subscriber.on_subscribe(subscription)
  }
}

#[derive(Debug)]
struct TestError;

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Boom!")
  }
}

impl error::Error for TestError {}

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

/// The subscription that the island hands to `recorder` once it runs.
fn subscription_of(system: &mut ActorSystem, recorder: &Recorder) -> Arc<dyn Subscription> {
  wait_until(system, || recorder.subscription.lock().expect("subscription").is_some());
  recorder.subscription.lock().expect("subscription").take().expect("subscribed")
}

fn run(
  system: &mut ActorSystem,
  source: Source<i32>,
  materializer: &StreamMaterializer,
  initial: i64,
) -> Arc<Mutex<Vec<Signal>>> {
  let (recorder, signals) = Recorder::new(initial);
  source.run_with(&Sink::from_subscriber(recorder), materializer).expect("materialized");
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
    fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
      subscription.request(i64::MAX)
    }

    fn on_next(&self, _element: i32) -> Result<(), StreamError> {
      let _first = self.first.compare_exchange(
        usize::MAX,
        self.emitted.load(Ordering::SeqCst),
        Ordering::SeqCst,
        Ordering::SeqCst,
      );
      Ok(())
    }

    fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
      Ok(())
    }

    fn on_complete(&self) -> Result<(), StreamError> {
      Ok(())
    }
  }
  Source::from_publisher(publisher)
    .log("bridge")
    .run_with(&Sink::from_subscriber(Arc::new(FirstNext { emitted: probe, first })), &mat)
    .expect("materialized");
  wait_until(&mut system, || emitted_at_first_next.load(Ordering::SeqCst) != usize::MAX);
  let at_first = emitted_at_first_next.load(Ordering::SeqCst);
  // The boundary asks for one input buffer (`BatchingActorInputBoundary.onSubscribe`, `ActorGraphInterpreter.scala:285-303`).
  assert!(at_first <= 16, "the first element reached downstream only after {at_first} upstream elements");
}

#[test]
fn subscribes_downstream_before_an_immediate_upstream_failure() {
  let (mut system, mat) = setup("SourceViaStageBridge-2");
  let signals = run(&mut system, Source::failed(StreamError::from_error(TestError)).log("bridge"), &mat, 1);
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
  let publisher =
    Arc::new(CountingPublisher { limit: 1_000, emitted: Arc::new(AtomicUsize::new(0)), over_deliver: true });
  let signals = run(&mut system, Source::from_publisher(publisher).log("bridge"), &mat, 1);
  let signals = signals.lock().expect("signals").clone();
  assert!(!signals.contains(&Signal::Complete), "{signals:?}");
  assert!(
    matches!(signals.last(), Some(Signal::Error(message)) if message.contains("Input buffer overrun")),
    "{signals:?}"
  );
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

/// `CancellationStrategy.AfterDelay`: the upstream is cancelled once, and not before the delay ends.
#[test]
fn delays_upstream_cancellation_until_the_timer_fires() {
  let (mut system, mat) = setup("BridgeDelay");
  let upstream = ActorOutputBoundary::<i32>::new();
  let cancellations = Arc::new(Mutex::new(Vec::new()));
  let observed = cancellations.clone();
  upstream.set_signal_hooks(
    Arc::new(|_| {}),
    Arc::new(move || {
      observed.lock().unwrap().push(Instant::now());
    }),
  );
  let delay = TestTime::dilated(Duration::from_millis(100));
  let attrs =
    Attributes::cancellation_strategy(CancellationStrategy::after_delay(delay, CancellationStrategy::CompleteStage));
  let (recorder, _) = Recorder::new(1);
  Source::from_publisher(upstream)
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), &mat)
    .expect("materialized");
  let sub = subscription_of(&mut system, &recorder);
  let start = Instant::now();
  sub.cancel().expect("cancel");
  wait_until(&mut system, || !cancellations.lock().unwrap().is_empty());
  sub.cancel().expect("cancel");
  system.run_until_idle();
  let after: Vec<_> = cancellations.lock().unwrap().iter().map(|at| at.duration_since(start)).collect();
  assert!(matches!(after.as_slice(), [at] if *at >= delay), "delay={delay:?}, cancelled after {after:?}");
}

#[test]
fn releases_subscribers_on_completion_and_failure() {
  let (mut system, mat) = setup("BridgeRelease");
  for source in [Source::single(1), Source::failed(StreamError::from_error(TestError))] {
    let (recorder, _) = Recorder::new(i64::MAX);
    let weak = Arc::downgrade(&recorder);
    source.log("bridge").run_with(&Sink::from_subscriber(recorder), &mat).expect("materialized");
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
        sub.cancel().expect("cancel");
      }
    }
    *value
  });
  source.run_with(&Sink::from_subscriber(recorder), &mat).expect("materialized");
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
  })
  .unwrap();
  let (recorder, signals) = Recorder::new(i64::MAX);
  Source::single(1).via_stage(stage).run_with(&Sink::from_subscriber(recorder), &mat).expect("materialized");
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
  let stage = LogStage::try_with_extract("bridge", |v: &i32| Ok::<_, TestError>(Value(*v)));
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
  Source::single(7)
    .with_attributes(Attributes::log_levels(off, off, off))
    .log("bridge")
    .with_attributes(Attributes::log_levels(LogLevel::Warning, LogLevel::Warning, LogLevel::Warning))
    .run_with(&Sink::from_subscriber(Recorder::new(i64::MAX).0), &mat)
    .expect("materialized");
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
  Source::from_publisher(upstream)
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), &mat)
    .expect("materialized");
  let sub = subscription_of(&mut system, &recorder);
  sub.cancel().expect("cancel");
  system.run_until_idle();
  assert_eq!(cancels.load(Ordering::SeqCst), 0);
  mat.shutdown();
  wait_until(&mut system, || cancels.load(Ordering::SeqCst) == 1);
  assert_eq!(cancels.load(Ordering::SeqCst), 1);
}

#[test]
fn upstream_completion_before_deadline_suppresses_late_cancel() {
  let (mut system, mat) = setup("BridgeEarlyCompletion");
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
  Source::from_publisher(upstream.clone())
    .log("bridge")
    .with_attributes(attrs)
    .run_with(&Sink::from_subscriber(recorder.clone()), &mat)
    .expect("materialized");
  let sub = subscription_of(&mut system, &recorder);
  sub.cancel().expect("cancel");
  system.run_until_idle();
  upstream.offer_upstream(1);
  upstream.complete_upstream();
  let end = Instant::now() + 2 * delay;
  wait_until(&mut system, || Instant::now() >= end);
  sub.cancel().expect("cancel");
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
  fn request(&self, _n: i64) -> Result<(), StreamError> {
    self.requested.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.cancelled.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// Keeps its subscriber, so that a test subscribes it when it wants to.
#[derive(Default)]
struct LatePublisher(Mutex<Option<Arc<dyn Subscriber<i32>>>>);

impl LatePublisher {
  fn hand_out(&self, subscription: &Arc<CountedSubscription>) {
    let subscriber = self.0.lock().expect("subscriber").clone().expect("the bridge subscribed");
    subscriber.on_subscribe(subscription.clone()).expect("on_subscribe");
  }
}

impl Publisher<i32> for LatePublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    *self.0.lock().expect("subscriber") = Some(subscriber);
    Ok(())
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
    logic.set_pre_start(|_| Err(StreamError::from_error(TestError)));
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
  Source::from_publisher(publisher.clone())
    .log("twice")
    .run_with(&Sink::from_subscriber(recorder), &mat)
    .expect("materialized");
  wait_until(&mut system, || publisher.0.lock().expect("subscriber").is_some());
  publisher.hand_out(&first);
  publisher.hand_out(&second);
  wait_until(&mut system, || second.cancelled.load(Ordering::SeqCst) > 0 && first.requested.load(Ordering::SeqCst) > 0);
  assert_eq!((first.requested.load(Ordering::SeqCst), first.cancelled.load(Ordering::SeqCst)), (1, 0));
  assert_eq!((second.requested.load(Ordering::SeqCst), second.cancelled.load(Ordering::SeqCst)), (0, 1));
}

struct RejectCancel(bool);

impl Subscription for RejectCancel {
  fn request(&self, _n: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    assert!(!self.0, "cancel panicked");
    Err(StreamError::from_message("cancel failed"))
  }
}

struct ExternalPublisher {
  panic_on_cancel: bool,
  refuse: bool,
}

impl Publisher<i32> for ExternalPublisher {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<i32>>) -> Result<(), StreamError> {
    if self.refuse {
      return Err(StreamError::from_message("attach failed"));
    }
    subscriber.on_subscribe(Arc::new(RejectCancel(self.panic_on_cancel)))
  }
}

#[test]
fn failed_cancellation_still_notifies_the_same_subscriber_and_later_streams() {
  let (_system, mat) = setup("FailedCancellation");
  let mut observations = Vec::new();
  for panic_on_cancel in [false, true, false] {
    let (recorder, signals) = Recorder::new(1);
    Source::from_publisher(Arc::new(ExternalPublisher { panic_on_cancel, refuse: false }))
      .run_with(&Sink::from_subscriber(recorder), &mat)
      .expect("attach");
    observations.push(signals);
  }
  assert_eq!(mat.retained_count(), 3);
  mat.shutdown();
  mat.shutdown();
  for signals in observations {
    let signals = signals.lock().unwrap();
    assert!(
      matches!(&signals[..], [Signal::Subscribe, Signal::Error(reason)] if reason.contains("shut down abruptly")),
      "{signals:?}"
    );
  }
  assert_eq!(mat.retained_count(), 0);
}

#[test]
fn refused_attachment_releases_retention_and_preserves_the_publishers_error() {
  let (_system, mat) = setup("FailedAttachment");
  let (recorder, signals) = Recorder::new(1);
  let reason = Source::from_publisher(Arc::new(ExternalPublisher { panic_on_cancel: false, refuse: true }))
    .run_with(&Sink::from_subscriber(recorder), &mat)
    .expect_err("publisher refuses the subscription");
  assert_eq!(reason.to_string(), "attach failed");
  assert_eq!(mat.retained_count(), 0);
  mat.shutdown();
  assert_eq!(*signals.lock().unwrap(), [Signal::Subscribe, Signal::Error("attach failed".into())]);
}

struct RejectSignal {
  reject_handshake: bool,
  signals: Arc<Mutex<Vec<Signal>>>,
}

impl Subscriber<i32> for RejectSignal {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Subscribe);
    if self.reject_handshake {
      return Err(StreamError::from_message("handshake rejected"));
    }
    subscription.request(1)
  }

  fn on_next(&self, element: i32) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Next(element));
    Err(StreamError::from_message("element rejected"))
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Error(error.to_string()));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.signals.lock().unwrap().push(Signal::Complete);
    Ok(())
  }
}

#[test]
fn output_stage_detaches_a_subscriber_that_rejects_a_signal() {
  for reject_handshake in [false, true] {
    let (mut system, mat) = setup("RejectedOutput");
    let signals = Arc::new(Mutex::new(Vec::new()));
    let sink = Sink::from_subscriber(Arc::new(RejectSignal { reject_handshake, signals: signals.clone() }));
    Source::single(7).run_with(&sink, &mat).unwrap();
    system.run_until_idle();
    mat.shutdown();
    system.run_until_idle();
    let mut expected = vec![Signal::Subscribe];
    if !reject_handshake {
      expected.push(Signal::Next(7));
    }
    assert_eq!(*signals.lock().unwrap(), expected);
  }
}

#[test]
fn rejected_handshake_cancels_the_retained_upstream_without_signalling_again() {
  let (_system, mat) = setup("RejectedHandshake");
  let signals = Arc::new(Mutex::new(Vec::new()));
  let sink = Sink::from_subscriber(Arc::new(RejectSignal { reject_handshake: true, signals: signals.clone() }));
  let upstream = ActorOutputBoundary::new();
  let err = Source::from_publisher(upstream.clone()).run_with(&sink, &mat).unwrap_err();
  assert_eq!(err.to_string(), "handshake rejected");
  assert!(upstream.is_downstream_cancelled());
  assert_eq!(mat.retained_count(), 0);
  mat.shutdown();
  assert_eq!(*signals.lock().unwrap(), [Signal::Subscribe]);
}

#[test]
fn rejected_element_releases_direct_subscription_before_materializer_shutdown() {
  let (_system, mat) = setup("RejectedElement");
  let signals = Arc::new(Mutex::new(Vec::new()));
  let subscriber = Arc::new(RejectSignal { reject_handshake: false, signals: signals.clone() });
  let weak = Arc::downgrade(&subscriber);
  let upstream = ActorOutputBoundary::new();
  Source::from_publisher(upstream.clone()).run_with(&Sink::from_subscriber(subscriber), &mat).unwrap();
  assert_eq!(mat.retained_count(), 1);
  upstream.offer_upstream(7);
  assert!(upstream.is_downstream_cancelled());
  assert_eq!(mat.retained_count(), 0);
  assert!(weak.upgrade().is_none(), "failed subscriber was still retained");
  mat.shutdown();
  assert_eq!(*signals.lock().unwrap(), [Signal::Subscribe, Signal::Next(7)]);
}
