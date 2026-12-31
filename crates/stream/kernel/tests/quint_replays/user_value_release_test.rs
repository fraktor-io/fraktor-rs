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

//! Destructors that panic while a publisher, a materializer or an island lets go of a collection of user values
//! (#3909).
//!
//! Pekko clears a reference there, and the JVM runs no code of the user for that
//! (`SubscriberManagement.scala:226-230`, `FanoutPublisherBridgeStage.scala:146-158,223-231`,
//! `ActorGraphInterpreter.scala:1063-1081`). Two panics that meet end the process, so each case runs in a child
//! process of this binary.

use std::{
  collections::VecDeque,
  env,
  error::Error,
  fmt,
  panic::{catch_unwind, panic_any, AssertUnwindSafe},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, INTERNAL_DISPATCHER_ID},
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute, SyncProcessingLimitAttribute},
  boundary::{Publisher, Subscriber, Subscription, VirtualPublisher},
  dsl::{Sink, Source},
  error::StreamError,
  interpreter::GraphInterpreter,
  materializer::StreamMaterializer,
  stage::{callback::AsyncCallback, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::Keep,
};

use super::step_executor::StepExecutor;

const IN_CHILD: &str = "FRAKTOR_USER_VALUE_RELEASE_CHILD";
const STEPPED: &str = "stream-test.user-value-release";

/// What the user values have seen.
#[derive(Clone, Default)]
pub(super) struct Seen {
  released: Arc<AtomicUsize>,
  failed: Arc<AtomicUsize>,
  completed: Arc<AtomicUsize>,
}

impl Seen {
  fn loud(&self) -> Loud {
    Loud(self.clone())
  }

  fn released(&self) -> usize {
    self.released.load(Ordering::SeqCst)
  }

  fn failed(&self) -> usize {
    self.failed.load(Ordering::SeqCst)
  }

  fn completed(&self) -> usize {
    self.completed.load(Ordering::SeqCst)
  }
}

/// A user value whose destructor always panics. It is a subscriber, a publisher, an event, an element
/// and an error.
#[derive(Clone)]
struct Loud(Seen);

impl Drop for Loud {
  fn drop(&mut self) {
    self.0.released.fetch_add(1, Ordering::SeqCst);
    panic!("the destructor of a user value")
  }
}

impl<T> Subscriber<T> for Loud {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: T) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.0.failed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.0.completed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

impl Publisher<u32> for Loud {
  fn subscribe(&self, _: Arc<dyn Subscriber<u32>>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl Subscription for Loud {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A subscriber, or the publisher of a [`Loud`] subscription, whose destructor does nothing.
pub(super) struct Quiet(Seen);

impl Quiet {
  pub(super) fn new() -> Self {
    Self(Seen::default())
  }
}

impl Publisher<u32> for Quiet {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<u32>>) -> Result<(), StreamError> {
    subscriber.on_subscribe(Arc::new(self.0.loud()))
  }
}

impl Subscriber<u32> for Quiet {
  fn on_subscribe(&self, _: Arc<dyn Subscription>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_next(&self, _: u32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.0.failed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// A publisher that keeps its subscriber for the test, which signals it.
#[derive(Default)]
struct Held(Mutex<Option<Arc<dyn Subscriber<u32>>>>);

impl Publisher<u32> for Held {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<u32>>) -> Result<(), StreamError> {
    *self.0.lock().unwrap() = Some(subscriber);
    Ok(())
  }
}

type Saved = Arc<Mutex<Option<Arc<dyn Subscription>>>>;
type Answer = dyn Fn(Arc<dyn Subscription>) -> Result<(), StreamError> + Send + Sync;

/// A subscriber that answers its subscription with a closure, and whose destructor panics.
struct Answering(Loud, Box<Answer>);

impl Answering {
  fn refusing(seen: &Seen) -> Self {
    Self(seen.loud(), Box::new(|_| Err(StreamError::from_message("no subscription"))))
  }

  /// Saves its subscription in `place`.
  fn saving(seen: &Seen, place: &Saved) -> Self {
    let place = place.clone();
    let save = move |subscription| {
      *place.lock().unwrap() = Some(subscription);
      Ok(())
    };
    Self(seen.loud(), Box::new(save))
  }
}

impl<T> Subscriber<T> for Answering {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    (self.1)(subscription)
  }

  fn on_next(&self, _: T) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    Subscriber::<T>::on_error(&self.0, error)
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Subscriber::<T>::on_complete(&self.0)
  }
}

impl fmt::Debug for Loud {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("Loud")
  }
}

impl fmt::Display for Loud {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("an error of the user")
  }
}

impl Error for Loud {}

/// How a [`Protesting`] subscriber answers.
#[derive(Clone, Copy)]
enum Protest {
  RefusesTheSubscription,
  ReturnsAnError,
  Panics,
}

/// A subscriber that answers with a value whose destructor panics, as its own destructor does.
struct Protesting {
  value: Loud,
  answers: Seen,
  protest: Protest,
  subscription: Saved,
}

impl Protesting {
  fn new(seen: &Seen, answers: &Seen, protest: Protest) -> Self {
    Self { value: seen.loud(), answers: answers.clone(), protest, subscription: Saved::default() }
  }

  fn answer(&self) -> Result<(), StreamError> {
    self.value.0.failed.fetch_add(1, Ordering::SeqCst);
    let answer = self.answers.loud();
    match self.protest {
      | Protest::Panics => panic_any(answer),
      | _ => Err(StreamError::from_error(answer)),
    }
  }
}

impl<T> Subscriber<T> for Protesting {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    if matches!(self.protest, Protest::RefusesTheSubscription) {
      return self.answer();
    }
    *self.subscription.lock().unwrap() = Some(subscription);
    Ok(())
  }

  fn on_next(&self, _: T) -> Result<(), StreamError> {
    self.answer()
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    self.answer()
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.answer()
  }
}

/// Runs `body` in a child process of this binary, and fails when it ends with an error.
fn in_a_child_process(name: &str, body: fn()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let (_, module) = module_path!().split_once("::").expect("a module of the test binary");
  let child = Command::new(env::current_exe().expect("the path of the test binary"))
    .args(["--exact", &format!("{module}::{name}"), "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("run the test binary");
  let errors = String::from_utf8_lossy(&child.stderr);
  assert!(child.status.success(), "{name} ended with {}: {errors}", child.status);
  let output = String::from_utf8_lossy(&child.stdout);
  assert!(output.contains("1 passed"), "the child ran no test: {output}");
}

/// Runs the guardians and the supervisor on the thread that sends to them, one run after the other. The pool that the
/// internal dispatcher has otherwise would race with the test.
#[derive(Clone, Default)]
struct OnTheCaller(Arc<Mutex<(bool, VecDeque<Runnable>)>>);

impl OnTheCaller {
  fn take(&self) -> Option<Runnable> {
    let mut state = self.0.lock().unwrap();
    let run = state.1.pop_front();
    state.0 = run.is_some();
    run
  }
}

impl DispatcherExecutor for OnTheCaller {
  fn execute(&self, run: Runnable) -> Result<(), ExecutionFailure> {
    let runs_already = {
      let mut state = self.0.lock().unwrap();
      state.1.push_back(run);
      state.0
    };
    while let Some(run) = (!runs_already).then(|| self.take()).flatten() {
      run.run();
    }
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for OnTheCaller {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// A materializer whose islands take a turn only when the test says so.
pub(super) struct Bench {
  pub(super) system: ActorSystem,
  pub(super) turns: StepExecutor,
  pub(super) materializer: StreamMaterializer,
}

impl Bench {
  pub(super) fn start() -> Self {
    Self::with_limit(SyncProcessingLimitAttribute::DEFAULT_LIMIT)
  }

  /// The islands handle up to `limit` events in a turn.
  pub(super) fn with_limit(limit: u32) -> Self {
    let turns = StepExecutor::default();
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(STEPPED, Arc::new(turns.clone()), Throughput::new(1))
      .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(OnTheCaller::default()), Throughput::new(1));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("UserValueRelease", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    system.run_until_idle();
    let attributes = Attributes::from_attribute(DispatcherAttribute::new(STEPPED))
      .and_attribute(SyncProcessingLimitAttribute::new(limit));
    let materializer = StreamMaterializer::from_attributes(attributes).with_supervisor(&supervisor);
    Self { system, turns, materializer }
  }

  pub(super) fn settle(&mut self) {
    self.turns.settle(&mut self.system);
  }

  pub(super) fn host(&mut self, logic: StageLogic) -> ActorRef {
    let interpreter = GraphInterpreter::new(vec![logic], vec![]);
    let island = self.materializer.materialize_interpreter(interpreter, None).expect("host the island");
    self.settle();
    island
  }

  /// Stops the islands before they take another message, because the end of the supervisor overtakes those.
  pub(super) fn shut_down(&mut self) {
    self.materializer.shutdown();
    self.settle();
  }

  /// Two streams, each from a publisher of its own that nothing but the materializer keeps.
  fn two_retained_publishers(&self, publishers: &Seen, subscribers: impl Fn() -> Arc<dyn Subscriber<u32>>) {
    for _ in 0..2 {
      Source::from_publisher(Arc::new(publishers.loud()))
        .run_with(&Sink::from_subscriber(subscribers()), &self.materializer)
        .expect("the stream runs");
    }
  }
}

impl Drop for Bench {
  fn drop(&mut self) {
    StepExecutor::end(&mut self.system, &[&self.turns]);
  }
}

#[test]
fn a_shutdown_releases_every_registered_subscriber() {
  in_a_child_process("a_shutdown_releases_every_registered_subscriber", || {
    let (mut bench, seen, late) = (Bench::start(), Seen::default(), Seen::default());
    let publisher =
      Source::<u32, _>::never().run_with(&Sink::as_publisher(true), &bench.materializer).expect("the stream runs");
    for _ in 0..2 {
      publisher.subscribe(Arc::new(seen.loud())).expect("subscribe");
    }
    bench.settle();
    assert_eq!(seen.released(), 0, "the publisher keeps both");
    bench.shut_down();
    assert_eq!((seen.failed(), seen.released()), (2, 2));
    publisher.subscribe(Arc::new(Quiet(late.clone()))).expect("subscribe");
    assert_eq!(late.failed(), 1, "the publisher has shut down");
  });
}

/// `completeDownstream` leaves the subscribers that have everything, all at once.
#[test]
fn a_completion_releases_every_finished_subscriber() {
  in_a_child_process("a_completion_releases_every_finished_subscriber", || {
    let (mut bench, seen) = (Bench::start(), Seen::default());
    let (end, publisher) = Source::<u32, _>::maybe()
      .to_mat(Sink::as_publisher(true), Keep::both)
      .run(&bench.materializer)
      .expect("the stream runs");
    for _ in 0..2 {
      publisher.subscribe(Arc::new(seen.loud())).expect("subscribe");
    }
    bench.settle();
    assert!(end.try_success(None), "the source ends");
    bench.settle();
    assert_eq!((seen.completed(), seen.released()), (2, 2));
    assert_eq!(bench.materializer.retained_count(), 0, "the island has stopped");
  });
}

/// The island stops before it has taken the subscribers from the publisher.
#[test]
fn a_shutdown_releases_every_waiting_subscriber() {
  in_a_child_process("a_shutdown_releases_every_waiting_subscriber", || {
    let (mut bench, seen, late) = (Bench::start(), Seen::default(), Seen::default());
    let publisher =
      Source::<u32, _>::never().run_with(&Sink::as_publisher(true), &bench.materializer).expect("the stream runs");
    bench.settle();
    for _ in 0..2 {
      publisher.subscribe(Arc::new(seen.loud())).expect("subscribe");
    }
    bench.shut_down();
    assert_eq!((seen.failed(), seen.released()), (2, 2));
    publisher.subscribe(Arc::new(Quiet(late.clone()))).expect("subscribe");
    assert_eq!(late.failed(), 1, "the publisher has shut down");
  });
}

/// What a waiting subscriber answers to its last signal keeps no other subscriber from its own.
fn refuse_behind(protest: Protest) {
  let (mut bench, seen, answers, late) = (Bench::start(), Seen::default(), Seen::default(), Seen::default());
  let publisher =
    Source::<u32, _>::never().run_with(&Sink::as_publisher(true), &bench.materializer).expect("the stream runs");
  bench.settle();
  for _ in 0..2 {
    publisher.subscribe(Arc::new(Protesting::new(&seen, &answers, protest))).expect("subscribe");
  }
  bench.shut_down();
  assert_eq!((seen.failed(), seen.released(), answers.released()), (2, 2, 2));
  publisher.subscribe(Arc::new(Quiet(late.clone()))).expect("subscribe");
  assert_eq!(late.failed(), 1, "the publisher has shut down");
}

#[test]
fn a_shutdown_tells_every_waiting_subscriber_behind_an_error() {
  in_a_child_process("a_shutdown_tells_every_waiting_subscriber_behind_an_error", || {
    refuse_behind(Protest::ReturnsAnError);
  });
}

#[test]
fn a_shutdown_tells_every_waiting_subscriber_behind_a_refusal() {
  in_a_child_process("a_shutdown_tells_every_waiting_subscriber_behind_a_refusal", || {
    refuse_behind(Protest::RefusesTheSubscription);
  });
}

#[test]
fn a_shutdown_tells_every_waiting_subscriber_behind_a_panic() {
  in_a_child_process("a_shutdown_tells_every_waiting_subscriber_behind_a_panic", || {
    refuse_behind(Protest::Panics);
  });
}

/// The first subscriber ends the publisher, and its destructor fails the stage before it has taken the others.
#[test]
fn a_failed_registration_releases_every_taken_subscriber() {
  in_a_child_process("a_failed_registration_releases_every_taken_subscriber", || {
    let (mut bench, seen) = (Bench::start(), Seen::default());
    let publisher =
      Source::<u32, _>::never().run_with(&Sink::as_publisher(true), &bench.materializer).expect("the stream runs");
    bench.settle();
    publisher.subscribe(Arc::new(Answering::refusing(&seen))).expect("subscribe");
    for _ in 0..2 {
      publisher.subscribe(Arc::new(seen.loud())).expect("subscribe");
    }
    bench.settle();
    assert_eq!(seen.released(), 3);
    assert_eq!(bench.materializer.retained_count(), 0, "the island has stopped");
  });
}

/// No stage ever runs that could shut the publisher down.
#[test]
fn a_failed_materialization_releases_every_waiting_subscriber() {
  in_a_child_process("a_failed_materialization_releases_every_waiting_subscriber", || {
    let (bench, seen) = (Bench::start(), Seen::default());
    let subscribers = seen.clone();
    let sink = Sink::<u32, _>::as_publisher(true).map_materialized_value(move |publisher| {
      for _ in 0..2 {
        publisher.subscribe(Arc::new(subscribers.loud())).expect("subscribe");
      }
      drop(publisher);
      panic!("the materialized value")
    });
    let run = catch_unwind(AssertUnwindSafe(|| {
      let _: Result<(), StreamError> = Source::<u32, _>::never().run_with(&sink, &bench.materializer);
    }));
    assert!(run.is_err(), "the panic of the user leaves the materialization");
    assert_eq!(seen.released(), 2);
  });
}

/// Nobody shuts the materializer down, so its registry still owns both publishers when it goes.
#[test]
fn a_dropped_materializer_releases_every_retained_publisher() {
  in_a_child_process("a_dropped_materializer_releases_every_retained_publisher", || {
    let seen = Seen::default();
    let materializer = StreamMaterializer::defaults();
    for _ in 0..2 {
      let publisher = materializer.create_fanout_publisher::<u32>(&Attributes::none()).expect("a publisher");
      for _ in 0..2 {
        publisher.subscribe(Arc::new(seen.loud())).expect("subscribe");
      }
    }
    assert_eq!((materializer.retained_count(), seen.released()), (2, 0));
    drop(materializer);
    assert_eq!(seen.released(), 4);
  });
}

#[test]
fn a_shutdown_releases_every_retained_publisher() {
  in_a_child_process("a_shutdown_releases_every_retained_publisher", || {
    let (mut bench, publishers, subscribers) = (Bench::start(), Seen::default(), Seen::default());
    bench.two_retained_publishers(&publishers, || Arc::new(Quiet(subscribers.clone())));
    assert_eq!((bench.materializer.retained_count(), publishers.released()), (2, 0));
    bench.shut_down();
    assert_eq!((subscribers.failed(), publishers.released()), (2, 2));
  });
}

/// The payload of the panic is a value of the user as well.
#[test]
fn a_shutdown_tells_every_retained_subscriber_behind_a_panic() {
  in_a_child_process("a_shutdown_tells_every_retained_subscriber_behind_a_panic", || {
    let (mut bench, publishers, seen, answers) = (Bench::start(), Seen::default(), Seen::default(), Seen::default());
    bench.two_retained_publishers(&publishers, || Arc::new(Protesting::new(&seen, &answers, Protest::Panics)));
    bench.shut_down();
    assert_eq!((seen.failed(), seen.released(), answers.released(), publishers.released()), (2, 2, 2, 2));
  });
}

/// A subscriber that rejects nothing gets its error also when the subscription cannot go without a panic.
#[test]
fn a_shutdown_releases_both_ends_of_a_retained_subscription() {
  in_a_child_process("a_shutdown_releases_both_ends_of_a_retained_subscription", || {
    let (mut bench, subscriptions, subscribers) = (Bench::start(), Seen::default(), Seen::default());
    Source::from_publisher(Arc::new(Quiet(subscriptions.clone())))
      .run_with(&Sink::from_subscriber(Arc::new(subscribers.loud())), &bench.materializer)
      .expect("the stream runs");
    bench.shut_down();
    assert_eq!((subscriptions.released(), subscribers.failed(), subscribers.released()), (1, 1, 1));
  });
}

/// The materializer forgets a subscription that has ended, whatever its two ends do when they go.
#[test]
fn an_ended_subscription_releases_both_ends() {
  in_a_child_process("an_ended_subscription_releases_both_ends", || {
    for end in ["complete", "fail"] {
      let (mut bench, subscriptions, subscribers) = (Bench::start(), Seen::default(), Seen::default());
      let publisher = Arc::new(Held::default());
      Source::from_publisher(publisher.clone())
        .run_with(&Sink::from_subscriber(Arc::new(subscribers.loud())), &bench.materializer)
        .expect("the stream runs");
      let signals = publisher.0.lock().unwrap().take().expect("a subscriber");
      signals.on_subscribe(Arc::new(subscriptions.loud())).expect("the first subscription");
      assert_eq!(bench.materializer.retained_count(), 1);
      match end {
        | "complete" => signals.on_complete(),
        | _ => signals.on_error(StreamError::from_message("the publisher fails")),
      }
      .expect("the subscriber takes the signal");
      assert_eq!((subscriptions.released(), subscribers.released()), (1, 1), "{end}");
      assert_eq!(bench.materializer.retained_count(), 0, "{end}");
      bench.settle();
    }
  });
}

/// No materializer keeps this subscription, so its two ends go when the publisher forgets the subscriber.
#[test]
fn a_forgotten_subscriber_releases_both_ends() {
  in_a_child_process("a_forgotten_subscriber_releases_both_ends", || {
    let (subscriptions, subscribers) = (Seen::default(), Seen::default());
    let (handoff, publisher) = (VirtualPublisher::<u32>::new(), Arc::new(Held::default()));
    handoff.subscribe(Arc::new(subscribers.loud())).expect("subscribe");
    handoff.register_publisher(publisher.clone()).expect("the publisher takes the subscriber");
    let signals = publisher.0.lock().unwrap().take().expect("a subscriber");
    signals.on_subscribe(Arc::new(subscriptions.loud())).expect("the first subscription");
    drop(signals);
    assert_eq!((subscriptions.released(), subscribers.released()), (1, 1));
  });
}

#[test]
fn a_shutdown_releases_every_subscriber_of_a_bridge() {
  in_a_child_process("a_shutdown_releases_every_subscriber_of_a_bridge", || {
    let seen = Seen::default();
    let materializer = StreamMaterializer::defaults();
    let bridge = materializer.create_fanout_publisher::<u32>(&Attributes::none()).expect("a publisher");
    for _ in 0..2 {
      bridge.subscribe(Arc::new(seen.loud())).expect("subscribe");
    }
    materializer.shutdown();
    assert_eq!((seen.failed(), seen.released(), bridge.subscriber_count()), (2, 2, 0));
  });
}

/// Fails a subscriber of a bridge with `protest` while another one still waits for its first element.
fn push_behind(protest: Protest) {
  let (seen, answers, other) = (Seen::default(), Seen::default(), Seen::default());
  let materializer = StreamMaterializer::defaults();
  let bridge = materializer.create_fanout_publisher::<u32>(&Attributes::none()).expect("a publisher");
  let protesting = Protesting::new(&seen, &answers, protest);
  let saved = protesting.subscription.clone();
  bridge.subscribe(Arc::new(protesting)).expect("subscribe");
  bridge.subscribe(Arc::new(Quiet(other.clone()))).expect("subscribe");
  let subscription = saved.lock().unwrap().take().expect("a subscription");
  subscription.request(1).expect("the bridge takes the demand");
  assert!(bridge.push_upstream(1), "the buffer has room");
  assert_eq!((seen.failed(), seen.released(), answers.released(), bridge.subscriber_count()), (1, 1, 1, 1));
  materializer.shutdown();
  assert_eq!((other.failed(), bridge.subscriber_count()), (1, 0), "the bridge goes on");
}

#[test]
fn a_bridge_goes_on_behind_an_error_of_a_subscriber() {
  in_a_child_process("a_bridge_goes_on_behind_an_error_of_a_subscriber", || push_behind(Protest::ReturnsAnError));
}

#[test]
fn a_bridge_goes_on_behind_a_panic_of_a_subscriber() {
  in_a_child_process("a_bridge_goes_on_behind_a_panic_of_a_subscriber", || push_behind(Protest::Panics));
}

/// The subscriber leaves, refuses its subscription, or shuts the materializer down while it gets the subscription.
#[test]
fn a_subscriber_that_leaves_releases_both_ends() {
  in_a_child_process("a_subscriber_that_leaves_releases_both_ends", || {
    for leaving in ["cancel", "refuse", "shut down"] {
      let (mut bench, subscriptions, subscribers) = (Bench::start(), Seen::default(), Seen::default());
      let saved = Saved::default();
      let materializer = bench.materializer.clone();
      let subscriber = match leaving {
        | "cancel" => Answering::saving(&subscribers, &saved),
        | "refuse" => Answering::refusing(&subscribers),
        | _ => Answering(
          subscribers.loud(),
          Box::new(move |_| {
            materializer.shutdown();
            Ok(())
          }),
        ),
      };
      let publisher = Arc::new(Held::default());
      Source::from_publisher(publisher.clone())
        .run_with(&Sink::from_subscriber(Arc::new(subscriber)), &bench.materializer)
        .expect("the stream runs");
      let signals = publisher.0.lock().unwrap().take().expect("a subscriber");
      let subscribed = signals.on_subscribe(Arc::new(subscriptions.loud()));
      assert_eq!(subscribed.is_err(), leaving == "refuse", "{leaving}: {subscribed:?}");
      if let Some(subscription) = saved.lock().unwrap().take() {
        subscription.cancel().expect("the publisher takes the cancellation");
      }
      assert_eq!((subscriptions.released(), subscribers.released()), (1, 1), "{leaving}");
      assert_eq!(bench.materializer.retained_count(), 0, "{leaving}");
      bench.settle();
    }
  });
}

/// Nobody has asked for the elements, so the buffer of the bridge still has them when it ends.
#[test]
fn an_ended_bridge_releases_every_buffered_element() {
  in_a_child_process("an_ended_bridge_releases_every_buffered_element", || {
    for end in ["shut down", "fail", "cancel", "time out"] {
      let (elements, subscribers) = (Seen::default(), Seen::default());
      let materializer = StreamMaterializer::defaults();
      let bridge = materializer.create_fanout_publisher::<Loud>(&Attributes::none()).expect("a publisher");
      let saved = Saved::default();
      let subscribed = usize::from(end != "time out");
      if subscribed > 0 {
        bridge.subscribe(Arc::new(Answering::saving(&subscribers, &saved))).expect("subscribe");
      }
      for _ in 0..2 {
        assert!(bridge.push_upstream(elements.loud()), "the buffer has room");
      }
      assert_eq!(elements.released(), 0, "{end}: the buffer keeps both");
      let subscription = saved.lock().unwrap().take();
      match end {
        | "shut down" => materializer.shutdown(),
        | "fail" => bridge.fail_upstream(StreamError::from_message("the source fails")),
        | "cancel" => subscription.expect("a subscription").cancel().expect("the bridge takes the cancellation"),
        | _ => bridge.on_subscription_timeout(),
      }
      assert_eq!((elements.released(), subscribers.released()), (2, subscribed), "{end}");
      assert_eq!(materializer.retained_count(), 0, "{end}");
    }
  });
}

fn keeps_going() -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![]);
  logic.set_pre_start(|cx| {
    cx.set_keep_going(true);
    Ok(())
  });
  logic
}

/// A stage that sends `values` to itself in the turn of its other callback, and completes there when that says so.
pub(super) fn sends_to_itself<V: Send + 'static>(values: Vec<V>) -> (StageLogic, AsyncCallback<bool>) {
  let mut logic = keeps_going();
  let events: AsyncCallback<V> = logic.async_callback(|_, event| {
    drop(event);
    Ok(())
  });
  let values = Mutex::new(values);
  let send = logic.async_callback(move |cx, completes| {
    values.lock().unwrap().drain(..).for_each(|value| events.invoke(value));
    if completes {
      cx.complete_stage();
    }
    Ok(())
  });
  (logic, send)
}

/// Two events that a stage has sent with an async callback in its own turn wait in the island.
#[test]
fn a_stopped_island_releases_every_waiting_event() {
  in_a_child_process("a_stopped_island_releases_every_waiting_event", || {
    let (mut bench, seen) = (Bench::with_limit(1), Seen::default());
    let (logic, send) = sends_to_itself(vec![seen.loud(), seen.loud()]);
    bench.host(logic);
    send.invoke(false);
    assert!(bench.turns.step(), "the stage sends the events");
    assert_eq!(seen.released(), 0, "the events wait");
    bench.shut_down();
    assert_eq!(seen.released(), 2);
  });
}

/// One panic does not end the process, but it must not keep the end of the island from its last step.
#[test]
fn a_completed_island_leaves_the_materializer_behind_a_panic() {
  in_a_child_process("a_completed_island_leaves_the_materializer_behind_a_panic", || {
    let (mut bench, seen) = (Bench::with_limit(1), Seen::default());
    let (logic, send) = sends_to_itself(vec![seen.loud()]);
    bench.host(logic);
    assert_eq!(bench.materializer.retained_count(), 1);
    send.invoke(true);
    bench.settle();
    assert_eq!(seen.released(), 1);
    assert_eq!(bench.materializer.retained_count(), 0, "the materializer forgets the island");
  });
}

/// A graph that is fused while the island stops starts no more graphs, so the two that it fuses wait for good.
#[test]
fn a_stopped_island_releases_every_shell_that_never_starts() {
  in_a_child_process("a_stopped_island_releases_every_shell_that_never_starts", || {
    let (mut bench, seen) = (Bench::with_limit(1), Seen::default());
    let mut logic = keeps_going();
    let unstarted = seen.clone();
    let fuse = logic.async_callback(move |cx, (): ()| {
      let unstarted = unstarted.clone();
      let mut inner = StageLogic::new(vec![], vec![]);
      inner.set_pre_start(move |cx| {
        cx.set_keep_going(true);
        let materializer = cx.sub_fusing_materializer().expect("an island").clone();
        for _ in 0..2 {
          let loud = unstarted.loud();
          let mut logic = keeps_going();
          logic.set_post_stop(move || drop(loud));
          materializer.materialize_interpreter(GraphInterpreter::new(vec![logic], vec![]), None)?;
        }
        Ok(())
      });
      let materializer = cx.sub_fusing_materializer().expect("an island").clone();
      materializer.materialize_interpreter(GraphInterpreter::new(vec![inner], vec![]), None)?;
      Ok(())
    });
    let island = bench.host(logic);
    fuse.invoke(());
    assert!(bench.turns.step(), "the stage fuses a graph");
    // An actor that stops alone, because a materializer that has shut down refuses the graphs.
    bench.system.stop(&island);
    bench.settle();
    assert_eq!(seen.released(), 2);
    assert_eq!(bench.materializer.retained_count(), 0, "the materializer forgets the island");
  });
}
