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

//! #1759 W6: replays the runs of `crates/fraktor-actor/specs/async_serializer_sync_call.qnt`
//! through `SerializationExtension` on a system whose serializer is an
//! `AsyncDelegatingSerializer`, through the kernel's public API only. Without
//! the kernel's `blocking-api` feature the replay runs the runs that start with
//! `initWith(false)`; with it, the `initWith(true)` runs. The binary defines
//! its own host and a boundary with no other shard, which no step of the spec
//! reads. Each synchronous call runs on a thread of its own. The async serializer's future
//! records its polls and its drop, and the replay completes a pending future
//! itself. A subscriber of the event stream records the warnings.

use std::{
  collections::hash_map::RandomState,
  env,
  future::Future,
  hash::{BuildHasher, Hasher},
  panic::{self, AssertUnwindSafe},
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Condvar, Mutex, OnceLock,
  },
  task::{Context, Poll, Waker},
  thread::{self, JoinHandle},
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LogEvent, Warning},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  event::EventClass,
  executor::ShardBoundary,
  message::{Envelope, Message},
  serialization::{
    setup::SerializationSetup, AsyncDelegatingSerializer, AsyncSerializer, AsyncSerializerWithStringManifest,
    Serialization, SerializationError, SerializationErrorKind, SerializationExtension, SerializationSettings,
    SerializerId,
  },
};
use fraktor_actor_port::{
  define_execution_host, DeadlineDecision, DeadlineJob, DeadlineTimer, ExecutionHost, PanicPayload, WakeSignal,
};
use serde::Deserialize;

/// The host of this binary: it catches panics, names each thread, and blocks a
/// waiting caller on a condition variable, as a standard-library host does.
struct ReplayHost;

static HOST: ReplayHost = ReplayHost;
static NEXT_CONTEXT: AtomicUsize = AtomicUsize::new(1);
static WAIT_CLOCK_ORIGIN: OnceLock<Instant> = OnceLock::new();

thread_local! {
  static CONTEXT: usize = NEXT_CONTEXT.fetch_add(1, Ordering::Relaxed);
}

#[derive(Default)]
struct CondvarSignal {
  raised: Mutex<bool>,
  wake: Condvar,
}

impl WakeSignal for CondvarSignal {
  fn notify(&self) {
    *self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = true;
    self.wake.notify_all();
  }

  fn wait(&self, max: Duration) -> bool {
    let raised = self.raised.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    let (mut raised, _) =
      self.wake.wait_timeout_while(raised, max, |raised| !*raised).unwrap_or_else(|poisoned| poisoned.into_inner());
    let was_raised = *raised;
    *raised = false;
    was_raised
  }
}

impl ExecutionHost for ReplayHost {
  fn catch(&self, body: &mut dyn FnMut()) -> Result<(), PanicPayload> {
    panic::catch_unwind(AssertUnwindSafe(body))
  }

  fn resume(&self, payload: PanicPayload) -> ! {
    panic::resume_unwind(payload)
  }

  fn context_id(&self) -> Option<usize> {
    Some(CONTEXT.with(|id| *id))
  }

  fn wait_time(&self) -> Option<Duration> {
    Some(WAIT_CLOCK_ORIGIN.get_or_init(Instant::now).elapsed())
  }

  fn random_u64(&self) -> u64 {
    RandomState::new().build_hasher().finish()
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    Some(Box::new(CondvarSignal::default()))
  }
}

impl DeadlineTimer for ReplayHost {
  fn schedule_after(&self, _delay: Duration, _decide: DeadlineDecision) -> DeadlineJob {
    panic!("the synchronous serializer calls schedule no ask deadline")
  }
}

define_execution_host!(HOST, deadlines);

/// A boundary with no other shard: no envelope leaves the system.
struct LocalBoundary;

impl ShardBoundary for LocalBoundary {
  fn post(&self, _envelope: Envelope) {}

  fn poll(&self) -> Option<Envelope> {
    None
  }

  fn poll_within(&self, _max: Duration) -> Option<Envelope> {
    None
  }

  fn has_pending(&self) -> bool {
    false
  }

  fn close(&self) {}
}

const ID: SerializerId = SerializerId::new(9000);
const SERIALIZER: &str = "example.ReplayAsyncSerializer";
const PAYLOAD: &str = "example.Payload";
const MANIFEST: &str = "replay";
const SYNC_WARNING: &str = "Async serializer called synchronously";
const LIMIT: Duration = Duration::from_secs(10);
const SETTLE: Duration = Duration::from_millis(200);

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`, as CI slows the runner's
/// clock down.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|text| text.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .unwrap_or(1.0);
  duration.mul_f64(factor)
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Op {
  #[serde(rename = "NoOp")]
  Unset,
  ToBinary,
  FromBinary,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Fut {
  NoFuture,
  Pending,
  Completed,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  Idle,
  Waiting,
  Returned,
  Raised,
  NotCompleted,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  can_wait: bool,
  op: Op,
  future: Fut,
  outcome: Outcome,
  warnings: i64,
  calls: i64,
  parked: bool,
  dropped: bool,
}

#[derive(Deserialize)]
struct Step {
  action: String,
  state: Snapshot,
}

#[derive(Default, Deserialize)]
#[serde(default, rename_all = "camelCase", deny_unknown_fields)]
struct Traces {
  wait_ready_test: Vec<Step>,
  wait_pending_test: Vec<Step>,
  wait_failure_test: Vec<Step>,
  round_trip_test: Vec<Step>,
  no_wait_ready_test: Vec<Step>,
  no_wait_pending_test: Vec<Step>,
}

impl Traces {
  fn runs(self) -> [(&'static str, Vec<Step>); 6] {
    [
      ("waitReadyTest", self.wait_ready_test),
      ("waitPendingTest", self.wait_pending_test),
      ("waitFailureTest", self.wait_failure_test),
      ("roundTripTest", self.round_trip_test),
      ("noWaitReadyTest", self.no_wait_ready_test),
      ("noWaitPendingTest", self.no_wait_pending_test),
    ]
  }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Action {
  Init(bool),
  CallSync(Op, Fut),
  PollOnce,
  Complete(bool),
  Unblock,
}

impl Action {
  fn parse(action: &str) -> Self {
    match action {
      | "initWith(true)" => Self::Init(true),
      | "initWith(false)" => Self::Init(false),
      | "pollOnce" => Self::PollOnce,
      | "complete(true)" => Self::Complete(true),
      | "complete(false)" => Self::Complete(false),
      | "unblock" => Self::Unblock,
      | _ => Self::parse_call(action),
    }
  }

  fn parse_call(action: &str) -> Self {
    let arguments = action
      .strip_prefix("callSync(")
      .and_then(|rest| rest.strip_suffix(')'))
      .unwrap_or_else(|| panic!("unknown Quint action {action}"));
    let (op, initial) = arguments.split_once(", ").unwrap_or_else(|| panic!("unknown Quint action {action}"));
    let op = match op {
      | "ToBinary" => Op::ToBinary,
      | "FromBinary" => Op::FromBinary,
      | _ => panic!("unknown operation in {action}"),
    };
    let initial = match initial {
      | "Pending" => Fut::Pending,
      | "Completed" => Fut::Completed,
      | "Failed" => Fut::Failed,
      | _ => panic!("unknown future in {action}"),
    };
    Self::CallSync(op, initial)
  }
}

/// What the serializer, its future and the calling thread did, in order.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Event {
  Created(Fut),
  Polled { ready: bool },
  Completed(bool),
  Dropped { pending: bool },
  Returned(Outcome),
}

#[derive(Default)]
struct Slot {
  completed: Option<bool>,
  waker: Option<Waker>,
}

struct Probe {
  events: Mutex<Vec<Event>>,
  next: Mutex<Fut>,
  slot: Mutex<Slot>,
}

impl Probe {
  fn record(&self, event: Event) {
    self.events.lock().unwrap().push(event);
  }

  fn events(&self) -> Vec<Event> {
    self.events.lock().unwrap().clone()
  }

  /// Completes the pending future and wakes its caller outside the lock. The
  /// event is recorded under the slot lock, before any poll can see the value.
  fn complete(&self, ok: bool) {
    let waker = {
      let mut slot = self.slot.lock().unwrap();
      slot.completed = Some(ok);
      self.record(Event::Completed(ok));
      slot.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}

struct ReplayFuture<T> {
  probe: Arc<Probe>,
  value: fn(bool) -> Result<T, SerializationError>,
  finished: bool,
}

impl<T> Future for ReplayFuture<T> {
  type Output = Result<T, SerializationError>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let this = self.get_mut();
    let completed = {
      let mut slot = this.probe.slot.lock().unwrap();
      if slot.completed.is_none() {
        slot.waker = Some(context.waker().clone());
      }
      slot.completed
    };
    this.probe.record(Event::Polled { ready: completed.is_some() });
    match completed {
      | Some(ok) => {
        this.finished = true;
        Poll::Ready((this.value)(ok))
      },
      | None => Poll::Pending,
    }
  }
}

impl<T> Drop for ReplayFuture<T> {
  fn drop(&mut self) {
    self.probe.record(Event::Dropped { pending: !self.finished });
  }
}

fn failure() -> SerializationError {
  SerializationError::new(SerializationErrorKind::Other, "the replay failed the future")
}

fn binary_value(ok: bool) -> Result<Vec<u8>, SerializationError> {
  if ok {
    Ok(vec![1])
  } else {
    Err(failure())
  }
}

fn message_value(ok: bool) -> Result<Message, SerializationError> {
  if ok {
    Ok(Message::new(Payload))
  } else {
    Err(failure())
  }
}

struct Payload;

struct ReplaySerializer {
  probe: Arc<Probe>,
}

impl ReplaySerializer {
  fn start<T: Send + 'static>(
    &self,
    value: fn(bool) -> Result<T, SerializationError>,
  ) -> Pin<Box<dyn Future<Output = Result<T, SerializationError>> + Send>> {
    let initial = *self.probe.next.lock().unwrap();
    *self.probe.slot.lock().unwrap() = Slot {
      completed: match initial {
        | Fut::Completed => Some(true),
        | Fut::Failed => Some(false),
        | Fut::NoFuture | Fut::Pending => None,
      },
      waker: None,
    };
    self.probe.record(Event::Created(initial));
    Box::pin(ReplayFuture { probe: Arc::clone(&self.probe), value, finished: false })
  }
}

impl AsyncSerializer for ReplaySerializer {
  fn to_binary_async(
    &self,
    _message: &Message,
  ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SerializationError>> + Send>> {
    self.start(binary_value)
  }

  fn deserialize_binary_async(
    &self,
    _bytes: Vec<u8>,
    _manifest: String,
  ) -> Pin<Box<dyn Future<Output = Result<Message, SerializationError>> + Send>> {
    self.start(message_value)
  }
}

impl AsyncSerializerWithStringManifest for ReplaySerializer {
  fn identifier(&self) -> SerializerId {
    ID
  }

  fn class_name(&self) -> &str {
    SERIALIZER
  }

  fn manifest(&self, _message: &Message) -> String {
    String::from(MANIFEST)
  }
}

struct WarningRecorder {
  warnings: Arc<Mutex<Vec<String>>>,
}

impl Actor for WarningRecorder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(warning) = message.downcast_ref::<Warning>() {
      self.warnings.lock().unwrap().push(String::from(warning.message().expect("the event carries a message")));
    }
    Ok(())
  }
}

fn outcome_of<T>(result: Result<T, SerializationError>) -> Outcome {
  match result {
    | Ok(_) => Outcome::Returned,
    | Err(error) if error.kind() == SerializationErrorKind::IllegalState => Outcome::NotCompleted,
    | Err(_) => Outcome::Raised,
  }
}

fn wait_until(mut condition: impl FnMut() -> bool, limit: Duration) -> bool {
  let deadline = Instant::now() + limit;
  loop {
    if condition() {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    thread::sleep(dilated(Duration::from_millis(1)));
  }
}

struct Replay {
  system: ActorSystem,
  serialization: Arc<Serialization>,
  probe: Arc<Probe>,
  warnings: Arc<Mutex<Vec<String>>>,
  call: Option<JoinHandle<()>>,
  applied: usize,
  seen: Snapshot,
}

impl Replay {
  fn start() -> Self {
    let probe =
      Arc::new(Probe { events: Mutex::new(Vec::new()), next: Mutex::new(Fut::NoFuture), slot: Mutex::default() });
    let serializer_probe = Arc::clone(&probe);
    let serializers = SerializationSetup::new(|cx| {
      cx.types().register::<Payload>(PAYLOAD);
      Vec::new()
    })
    .with_named_factory(SERIALIZER, move |cx| {
      let serializer = ReplaySerializer { probe: Arc::clone(&serializer_probe) };
      Arc::new(AsyncDelegatingSerializer::new(cx.system(), serializer))
    });
    let config = SerializationSettings::default().with_serializer("replay", SERIALIZER).with_binding(PAYLOAD, "replay");
    let setup = ActorSystemSetup::empty().with_setup(config).with_setup(serializers);
    let mut system = ActorSystem::with_setup("AsyncSerializerSyncCall", Arc::new(LocalBoundary), setup);
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let recorded = Arc::clone(&warnings);
    let recorder = system.actor_of(Props::new(move || WarningRecorder { warnings: Arc::clone(&recorded) }));
    assert!(system.event_stream().subscribe(Some(recorder), EventClass::of::<Warning>()));
    system.run_until_idle();
    let serialization = system.extension(&SerializationExtension).expect("the library extension is loaded at startup");
    let seen = Snapshot {
      can_wait: cfg!(feature = "blocking-api"),
      op: Op::Unset,
      future: Fut::NoFuture,
      outcome: Outcome::Idle,
      warnings: 0,
      calls: 0,
      parked: false,
      dropped: false,
    };
    Self { system, serialization, probe, warnings, call: None, applied: 0, seen }
  }

  fn step(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::Init(_) => {},
      | Action::CallSync(op, initial) => self.call_sync(op, initial),
      | Action::PollOnce => self.poll_once(),
      | Action::Complete(ok) => {
        self.probe.complete(ok);
        self.apply_through(|event| matches!(event, Event::Completed(_)));
      },
      | Action::Unblock => {
        let call = self.call.take().expect("a call is blocked");
        assert!(wait_until(|| call.is_finished(), dilated(LIMIT)), "the blocked call did not return");
        call.join().unwrap();
        self.apply_through(|event| matches!(event, Event::Returned(_)));
      },
    }
    self.observe_warnings();
    self.seen.clone()
  }

  /// Starts the call on its own thread and applies the events up to the
  /// creation of its future, which comes after the call's warning.
  fn call_sync(&mut self, op: Op, initial: Fut) {
    if let Some(call) = self.call.take() {
      call.join().unwrap();
    }
    *self.probe.next.lock().unwrap() = initial;
    let serialization = Arc::clone(&self.serialization);
    let probe = Arc::clone(&self.probe);
    self.call = Some(thread::spawn(move || {
      let outcome = match op {
        | Op::ToBinary => outcome_of(serialization.serialize(&Message::new(Payload))),
        | Op::FromBinary => outcome_of(serialization.deserialize(&[1], ID, MANIFEST)),
        | Op::Unset => panic!("the trace names an operation"),
      };
      probe.record(Event::Returned(outcome));
    }));
    let created = self.applied_count(|event| matches!(event, Event::Created(_))) + 1;
    let probe = Arc::clone(&self.probe);
    assert!(
      wait_until(
        || probe.events().iter().filter(|event| matches!(event, Event::Created(_))).count() >= created,
        dilated(LIMIT)
      ),
      "the call did not create its future"
    );
    self.apply_through(|event| matches!(event, Event::Created(_)));
  }

  /// Applies the first poll. A call that does not wait returns right after it.
  fn poll_once(&mut self) {
    let probe = Arc::clone(&self.probe);
    let applied = self.applied;
    assert!(
      wait_until(
        || probe.events()[applied..].iter().any(|event| matches!(event, Event::Polled { .. })),
        dilated(LIMIT)
      ),
      "the call did not poll its future"
    );
    let returned = |probe: &Probe| probe.events()[applied..].iter().any(|event| matches!(event, Event::Returned(_)));
    let ready = probe.events()[applied..].iter().any(|event| matches!(event, Event::Polled { ready: true }));
    // Only a build that can wait keeps a pending call; it gets a short settle
    // to show it does not return early. Any other call returns, so it gets the
    // full limit.
    let limit = if ready || !cfg!(feature = "blocking-api") { dilated(LIMIT) } else { dilated(SETTLE) };
    if wait_until(|| returned(&probe), limit) {
      self.apply_through(|event| matches!(event, Event::Returned(_)));
    } else {
      self.apply_through(|event| matches!(event, Event::Polled { .. }));
    }
  }

  fn applied_count(&self, kind: impl Fn(&Event) -> bool) -> usize {
    self.probe.events()[..self.applied].iter().filter(|event| kind(event)).count()
  }

  /// Applies the recorded events up to and including the first one after
  /// those already applied that `last` accepts.
  fn apply_through(&mut self, last: impl Fn(&Event) -> bool) {
    let events = self.probe.events();
    let end = events[self.applied..].iter().position(last).expect("the event was recorded") + self.applied + 1;
    for event in &events[self.applied..end] {
      self.apply(*event);
    }
    self.applied = end;
  }

  fn apply(&mut self, event: Event) {
    let seen = &mut self.seen;
    match event {
      | Event::Created(initial) => {
        seen.calls += 1;
        seen.future = initial;
        seen.outcome = Outcome::Waiting;
        seen.parked = false;
        seen.dropped = false;
      },
      | Event::Polled { ready } => seen.parked = !ready,
      | Event::Completed(ok) => seen.future = if ok { Fut::Completed } else { Fut::Failed },
      | Event::Dropped { pending } => seen.dropped |= pending,
      | Event::Returned(outcome) => {
        seen.outcome = outcome;
        seen.parked = false;
      },
    }
  }

  /// Delivers the published warnings to the subscriber and reads them.
  fn observe_warnings(&mut self) {
    self.system.run_until_idle();
    let warnings = self.warnings.lock().unwrap();
    let sync_warnings: Vec<&String> = warnings.iter().filter(|text| text.starts_with(SYNC_WARNING)).collect();
    self.seen.warnings = i64::try_from(sync_warnings.len()).unwrap();
    self.seen.op = match sync_warnings.last() {
      | Some(text) if text.contains("Class: ") => Op::ToBinary,
      | Some(text) if text.contains("Manifest: [") => Op::FromBinary,
      | Some(text) => panic!("unexpected warning {text}"),
      | None => Op::Unset,
    };
  }
}

impl Drop for Replay {
  /// A replay that stops at a difference can leave a call waiting on a
  /// pending future, so it completes the future before joining the call.
  fn drop(&mut self) {
    if let Some(call) = self.call.take() {
      if !call.is_finished() {
        self.probe.complete(false);
      }
      if !thread::panicking() {
        call.join().unwrap();
      }
    }
    drop(self.system.terminate());
    self.system.run_until_idle();
  }
}

fn replay(steps: &[Step]) -> Result<(), String> {
  assert!(!steps.is_empty(), "every replay needs a trace");
  let mut replay = Replay::start();
  for step in steps {
    let actual = replay.step(Action::parse(&step.action));
    if actual != step.state {
      return Err(format!("{}: Rust {actual:?}, Quint {:?}", step.action, step.state));
    }
  }
  Ok(())
}

/// The runs that start as this build does: with blocking waits under the kernel's `blocking-api`.
fn replay_runs_of_this_build(expected_runs: usize) {
  let fixture: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/async_serializer_sync_call_traces.json")).unwrap();
  let runs: Vec<(&'static str, Vec<Step>)> = fixture
    .runs()
    .into_iter()
    .filter(|(_, steps)| steps.first().is_some_and(|step| step.state.can_wait == cfg!(feature = "blocking-api")))
    .collect();
  assert_eq!(runs.len(), expected_runs);
  for (run, steps) in runs {
    replay(&steps).unwrap_or_else(|difference| panic!("{run}: {difference}"));
  }
}

#[cfg(feature = "blocking-api")]
#[test]
fn async_serializer_sync_call_replays_waiting_runs() {
  replay_runs_of_this_build(4);
}

#[cfg(not(feature = "blocking-api"))]
#[test]
fn async_serializer_sync_call_replays_runs_without_waiting() {
  replay_runs_of_this_build(2);
}

fn assert_diverges(steps: &[Step], action: &str, rust: &str, quint: &str) {
  let mismatch = replay(steps).expect_err("the mutant must diverge from the serializer");
  assert!(mismatch.starts_with(action), "{mismatch}");
  let (actual, expected) = mismatch.split_once(", Quint ").expect("the mismatch names both sides");
  assert!(actual.contains(rust) && expected.contains(quint), "{mismatch}");
}

#[cfg(feature = "blocking-api")]
#[test]
fn async_serializer_sync_call_rejects_mutated_waiting_runs() {
  let no_warning: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/async_serializer_sync_call_no_warning_traces.json")).unwrap();
  let give_up_waiting: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/async_serializer_sync_call_give_up_waiting_traces.json"))
      .unwrap();
  assert_diverges(&no_warning.wait_pending_test, "callSync(ToBinary, Pending)", "warnings: 1", "warnings: 0");
  assert_diverges(&give_up_waiting.wait_pending_test, "pollOnce", "outcome: Waiting", "outcome: NotCompleted");
}

#[cfg(not(feature = "blocking-api"))]
#[test]
fn async_serializer_sync_call_rejects_mutated_runs_without_waiting() {
  let no_warning: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/async_serializer_sync_call_no_warning_traces.json")).unwrap();
  let value_without_wait: Traces =
    itf::from_str(include_str!("../../fraktor-actor/tests/async_serializer_sync_call_value_without_wait_traces.json"))
      .unwrap();
  assert_diverges(&no_warning.no_wait_pending_test, "callSync(FromBinary, Pending)", "warnings: 1", "warnings: 0");
  assert_diverges(&value_without_wait.no_wait_pending_test, "pollOnce", "outcome: NotCompleted", "outcome: Returned");
}
