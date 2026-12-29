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

//! Replays runs of `../../actor-testkit/bundle/specs/interface/test_actor_ref_contract.qnt` with two drivers.
//!
//! The first replays the runs that read a `TestActorRef` from its callers and
//! follow its receive timeout (#384, #515). The driver performs each model
//! action on a real `TestActorRef` and compares, after every step, the last
//! answer a caller got and the number of `ReceiveTimeout` messages the actor
//! received:
//!
//! - `initWith(period)`: a system with a manual clock, one tick being
//!   five seconds, and an actor whose `pre_start` sets a receive timeout of
//!   `period` ticks, or none for 0;
//! - `start`: `TestActorRef::from_props`, which returns once the actor runs;
//! - `tick`: the clock advances one tick and the system runs until idle;
//! - `startRead`, `deliverHead`, `finishRead`: one
//!   `TestActorRef::underlying_snapshot`, which sends its probe and waits for
//!   it;
//! - `requestStop`, `processStop`: the system stops the actor, and runs until
//!   idle;
//! - `checkFrom(c)`, `snapshotFrom(c)`: `TestActorRef::is_terminated` and
//!   `TestActorRef::underlying_snapshot` from the test, from inside another
//!   actor's `receive`, or from a thread that `receive` starts while it
//!   drives the system.
//!
//! The second replays the runs that follow the handle a `TestActorRef`
//! reads its actor through, one model step at a time (#1101). A
//! `TestActorRef` keeps its handle to itself and does a read in one call, so
//! this driver starts the actor the way `TestActorRef` does, under a parent
//! actor and with its own `ActorHandle`, and takes the steps of a read apart.
//! It compares, after every step, the phase, the generation, the state of the
//! instance, the mailbox, the processed and the last probe number, the
//! snapshot, the mark of the end, what the watcher learnt, whether a probe
//! became a dead letter, and the `ReceiveTimeout` count; the mapping of the
//! model's steps is at [`HandleDriver::step`]. The runs that take one of the
//! model's bug actions are replayed with the real step in its place, and the
//! replay must leave them at that action, on the value the bug changes.
//!
//! The traces sit in `tests/fixtures/test_actor_ref/`, written by
//! `python3 scripts/test_actor_ref_traces.py`, with one file for
//! each broken version of the model; the replay must leave a broken version
//! at the step its broken rule decides, on the value that rule decides.

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::any::Any;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::dead_letter::SuppressedDeadLetter;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeout;
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::test_support::ActorHandle;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::DEFAULT_DISPATCHER_ID;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::supervision::RunOutcome;
use fraktor_actor_port::Clock;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actor_ref::{TestActorRef, CALLING_THREAD_DISPATCHER_ID};
use serde::Deserialize;

use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::thread;
const SPEC_SYSTEM_NAME: &str = "TestActorRefMbt";
const SECONDS_PER_TICK: u64 = 5;
// The model's `Period`.
const PERIOD_TICKS: u64 = 2;
const ALREADY_BORROWED: &str = "already borrowed: re-entrant or concurrent use";
const UNDERLYING_TERMINATED: &str = "underlying actor is terminated";

#[derive(Debug, Deserialize)]
struct State {
  action: String,
  answer: String,
  timeouts: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  end_check_from_every_caller_test: Vec<State>,
  started_read_keeps_the_deadline_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct EndCheckBorrowsTraces {
  end_check_from_every_caller_test: Vec<State>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StartedReadRearmsTraces {
  started_read_keeps_the_deadline_test: Vec<State>,
}

fn traces() -> Traces {
  itf::from_str(include_str!("fixtures/test_actor_ref/callers_traces.json")).expect("decode the test_actor_ref traces")
}

#[derive(Default)]
struct SecondsClock(AtomicU64);

impl Clock for SecondsClock {
  fn monotonic(&self) -> Duration {
    Duration::from_secs(self.0.load(Ordering::Relaxed))
  }
}

/// The actor under the `TestActorRef`: it sets its receive timeout when it
/// starts and counts the `ReceiveTimeout` messages.
struct Target {
  period: Option<Duration>,
  timeouts: Arc<AtomicUsize>,
}

impl Actor for Target {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    if let Some(period) = self.period {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(period));
    };
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.timeouts.fetch_add(1, Ordering::Relaxed);
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    Some(Box::new(7u32))
  }
}

#[derive(Clone, Copy, Debug)]
enum Caller {
  Test,
  Inside,
  Other,
}

impl Caller {
  fn of(action: &str) -> Self {
    if action.ends_with("(\"test\")") {
      Self::Test
    } else if action.ends_with("(\"inside\")") {
      Self::Inside
    } else if action.ends_with("(\"other\")") {
      Self::Other
    } else {
      panic!("no caller in `{action}`")
    }
  }
}

#[derive(Clone, Copy)]
enum Read {
  End,
  Snapshot,
}

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<&'static str>()
    .map(|text| (*text).to_string())
    .or_else(|| payload.downcast_ref::<String>().cloned())
    .unwrap_or_else(|| "<non-string panic>".to_string())
}

/// Reads `target` and answers what the model calls the answer.
fn answer(target: &TestActorRef, read: Read) -> String {
  let outcome = panic::catch_unwind(AssertUnwindSafe(|| match read {
    | Read::End => target.is_terminated(),
    | Read::Snapshot => {
      let _: u32 = target.underlying_snapshot();
      false
    },
  }));
  match outcome {
    | Ok(true) => "terminated".to_string(),
    | Ok(false) => "live".to_string(),
    | Err(payload) => {
      let text = panic_text(payload.as_ref());
      if text.contains(ALREADY_BORROWED) {
        "refused".to_string()
      } else if text.contains(UNDERLYING_TERMINATED) {
        "terminated".to_string()
      } else {
        format!("panicked: {text}")
      }
    },
  }
}

/// Reads its target when it receives a message, from its own `receive` or
/// from a thread it starts there, and keeps the answer.
struct Observer {
  target: Arc<TestActorRef>,
  read: Read,
  concurrent: bool,
  seen: Arc<Mutex<Option<String>>>,
}

impl Actor for Observer {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let read = || answer(&self.target, self.read);
    let seen = if self.concurrent { thread::scope(|scope| scope.spawn(read).join().unwrap()) } else { read() };
    *self.seen.lock().unwrap() = Some(seen);
    Ok(())
  }
}

/// What the replay compares with each state of the model.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Observed {
  answer: String,
  timeouts: i64,
}

impl Observed {
  fn of(state: &State) -> Self {
    Self { answer: state.answer.clone(), timeouts: state.timeouts }
  }
}

/// The first step whose state differs from the model's.
#[derive(Debug)]
struct Divergence {
  index: usize,
  action: String,
  model: Observed,
  seen: Observed,
}

struct Driver {
  spec: FraktorSpec,
  clock: Arc<SecondsClock>,
  period: Option<Duration>,
  timeouts: Arc<AtomicUsize>,
  target: Option<Arc<TestActorRef>>,
  reading: bool,
  answer: String,
}

impl Driver {
  fn new(init: &str) -> Self {
    let (on_ctd, period) = match init {
      | "initWith(true, Period)" => (true, Some(Duration::from_secs(PERIOD_TICKS * SECONDS_PER_TICK))),
      | "initWith(true, 0)" => (true, None),
      | "initWith(false, Period)" => (false, Some(Duration::from_secs(PERIOD_TICKS * SECONDS_PER_TICK))),
      | "initWith(false, 0)" => (false, None),
      | other => panic!("unexpected first action `{other}`"),
    };
    let clock = Arc::new(SecondsClock::default());
    let mut spec =
      FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
    let timeouts = Arc::default();
    let target = if on_ctd {
      let t = Arc::clone(&timeouts);
      let props = Props::new(move || Target { period, timeouts: Arc::clone(&t) });
      Some(Arc::new(TestActorRef::from_props(spec.system_mut(), props)))
    } else {
      None
    };
    Self { spec, clock, period, timeouts, target, reading: false, answer: "none".to_string() }
  }

  fn target(&self) -> &Arc<TestActorRef> {
    self.target.as_ref().expect("the model starts the actor first")
  }

  fn observed(&self) -> Observed {
    Observed {
      answer: self.answer.clone(),
      timeouts: i64::try_from(self.timeouts.load(Ordering::Relaxed)).expect("a small count"),
    }
  }

  fn read_from(&mut self, caller: Caller, read: Read) -> String {
    let concurrent = match caller {
      | Caller::Test => return answer(self.target(), read),
      | Caller::Inside => false,
      | Caller::Other => true,
    };
    let seen = Arc::new(Mutex::new(None));
    let (target, slot) = (Arc::clone(self.target()), Arc::clone(&seen));
    let observer = self.spec.system_mut().actor_of(Props::new(move || Observer {
      target: Arc::clone(&target),
      read,
      concurrent,
      seen: Arc::clone(&slot),
    }));
    observer.tell("read", self.spec.system().dead_letters());
    self.spec.system_mut().run_until_idle();
    let answer = seen.lock().unwrap().take();
    answer.expect("the observer read its target")
  }

  fn step(&mut self, action: &str) {
    match action {
      | "start" => {
        let (period, timeouts) = (self.period, Arc::clone(&self.timeouts));
        let props = Props::new(move || Target { period, timeouts: Arc::clone(&timeouts) });
        self.target = Some(Arc::new(TestActorRef::from_props(self.spec.system_mut(), props)));
      },
      | "tick" => {
        self.clock.0.fetch_add(SECONDS_PER_TICK, Ordering::Relaxed);
        self.spec.system_mut().run_until_idle();
      },
      | "startRead" => {
        let _: u32 = self.target().underlying_snapshot();
        self.reading = true;
      },
      | "deliverHead" => assert!(self.reading, "the replay delivers only the probe of a read"),
      | "finishRead" => {
        assert!(self.reading, "a read finishes after it started");
        self.reading = false;
      },
      | "requestStop" => {
        let target = self.target().actor_ref();
        self.spec.system_mut().stop(&target);
      },
      | "processStop" => self.spec.system_mut().run_until_idle(),
      | _ if action.starts_with("checkFrom(") => self.answer = self.read_from(Caller::of(action), Read::End),
      | _ if action.starts_with("snapshotFrom(") => self.answer = self.read_from(Caller::of(action), Read::Snapshot),
      | other => panic!("the replay has no step for `{other}`"),
    }
  }
}

/// Replays `states` up to the first step whose state differs from the
/// model's, and answers that step.
fn replay(states: &[State]) -> Result<(), Divergence> {
  let (first, rest) = states.split_first().expect("the run has states");
  let mut driver = Driver::new(&first.action);
  let mut divergence = None;
  for (index, state) in rest.iter().enumerate() {
    driver.step(&state.action);
    let (model, seen) = (Observed::of(state), driver.observed());
    if model != seen {
      divergence = Some(Divergence { index: index + 1, action: state.action.clone(), model, seen });
      break;
    }
  }
  driver.spec.terminate();
  divergence.map_or(Ok(()), Err)
}

#[test]
fn the_end_of_the_actor_answers_every_caller() {
  if let Err(divergence) = replay(&traces().end_check_from_every_caller_test) {
    panic!("{divergence:?}");
  }
}

#[test]
fn a_read_of_the_started_actor_keeps_the_receive_timeout() {
  if let Err(divergence) = replay(&traces().started_read_keeps_the_deadline_test) {
    panic!("{divergence:?}");
  }
}

// Negative control: the check of the end borrows the system, as before #384,
// so the model refuses the caller inside another actor's `receive`; the
// `TestActorRef` answers it.
#[test]
fn the_replay_rejects_an_end_check_that_borrows_the_system() {
  let traces: EndCheckBorrowsTraces =
    itf::from_str(include_str!("fixtures/test_actor_ref/callers_end_check_borrows_traces.json"))
      .expect("decode the end check mutant");
  let divergence = replay(&traces.end_check_from_every_caller_test).expect_err("the mutant is rejected");
  assert!(
    divergence.index == 2
      && divergence.action == "checkFrom(\"inside\")"
      && divergence.model.answer == "refused"
      && divergence.seen.answer == "live",
    "{divergence:?}"
  );
}

// Negative control: a read of the started actor moves the receive timeout,
// as before #515, so the model has no `ReceiveTimeout` one period after the
// start; the actor gets it then.
#[test]
fn the_replay_rejects_a_read_that_moves_the_receive_timeout() {
  let traces: StartedReadRearmsTraces =
    itf::from_str(include_str!("fixtures/test_actor_ref/callers_started_read_rearms_traces.json"))
      .expect("decode the receive timeout mutant");
  let divergence = replay(&traces.started_read_keeps_the_deadline_test).expect_err("the mutant is rejected");
  assert!(
    divergence.index == 4
      && divergence.action == "tick"
      && divergence.model.timeouts == 0
      && divergence.seen.timeouts == 1,
    "{divergence:?}"
  );
}

// ---- The handle, step by step (#1101). ----

/// One item of the model's mailbox: a user message or a probe.
#[derive(Debug, Deserialize)]
struct Item {
  probe: bool,
  seq: i64,
}

/// One state of a run of the handle fixture.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HandleState {
  action: String,
  ctd: bool,
  timeout: i64,
  phase: String,
  generation: i64,
  inst_state: i64,
  mailbox: Vec<Item>,
  processed_seq: i64,
  last_seq: i64,
  snap_state: i64,
  snap_gen: i64,
  terminated: bool,
  notified: bool,
  probe_leak: bool,
  timeouts: i64,
  user_sent: i64,
  user_done: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HandleTraces {
  read_sees_processed_messages_test: Vec<HandleState>,
  probe_waits_for_start_test: Vec<HandleState>,
  restart_read_sees_new_instance_test: Vec<HandleState>,
  stop_with_probe_in_flight_test: Vec<HandleState>,
  restart_failure_stops_test: Vec<HandleState>,
  start_failure_stops_test: Vec<HandleState>,
  direct_receive_keeps_the_queue_test: Vec<HandleState>,
  direct_receive_stop_waits_for_the_mailbox_test: Vec<HandleState>,
  direct_receive_stops_on_calling_thread_test: Vec<HandleState>,
  calling_thread_read_sees_sync_messages_test: Vec<HandleState>,
  bug_direct_skips_system_run_test: Vec<HandleState>,
  bug_probe_to_dead_letters_test: Vec<HandleState>,
  bug_stop_without_mark_test: Vec<HandleState>,
  bug_read_without_probe_test: Vec<HandleState>,
  bug_sequence_rewind_test: Vec<HandleState>,
  bug_probe_overtakes_test: Vec<HandleState>,
  bug_notify_before_handle_test: Vec<HandleState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct DirectStopLostTraces {
  direct_receive_stop_waits_for_the_mailbox_test: Vec<HandleState>,
}

fn handle_traces() -> HandleTraces {
  itf::from_str(include_str!("fixtures/test_actor_ref/handle_traces.json")).expect("decode the handle traces")
}

/// A message the mailbox hands to the actor (`sendUser`).
struct Work;
/// A message `receive` runs at once (`directReceive(false)`).
struct Poke;
/// A message `receive` runs at once and that stops the actor
/// (`directReceive(true)`).
struct SelfStop;
/// A message whose handling fails, so that the parent restarts the actor.
struct Fail;

/// What the actors of the replay share with the driver.
#[derive(Default)]
struct Shared {
  period: Option<Duration>,
  instances: AtomicI64,
  inst_state: AtomicI64,
  timeouts: AtomicUsize,
  user_done: AtomicI64,
  fail_start: AtomicBool,
  fail_restart: AtomicBool,
  hides_snapshot: bool,
}

/// The actor under the handle. Its state is the number of messages it
/// handled; its snapshot is its generation and that number.
struct Counted {
  generation: i64,
  count: i64,
  shared: Arc<Shared>,
}

impl Counted {
  fn handled(&mut self) {
    self.count += 1;
    self.shared.inst_state.store(self.count, Ordering::SeqCst);
  }
}

impl Actor for Counted {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    assert!(!self.shared.fail_start.load(Ordering::SeqCst), "the start fails");
    if let Some(period) = self.shared.period {
      context.set_receive_timeout(ReceiveTimeoutSetting::Finite(period));
    };
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    assert!(!self.shared.fail_restart.load(Ordering::SeqCst), "the restart fails");
    self.pre_start(context)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<ReceiveTimeout>() {
      self.shared.timeouts.fetch_add(1, Ordering::SeqCst);
    } else if message.is::<Work>() {
      self.handled();
      self.shared.user_done.fetch_add(1, Ordering::SeqCst);
    } else if message.is::<Poke>() {
      self.handled();
    } else if message.is::<SelfStop>() {
      self.handled();
      let me = context.self_ref();
      context.stop(&me);
    } else if message.is::<Fail>() {
      panic!("the test fails the actor");
    };
    Ok(())
  }

  fn underlying_snapshot(&self) -> Option<Box<dyn Any + Send + Sync>> {
    if self.shared.hides_snapshot {
      return None;
    }
    Some(Box::new((self.generation, self.count)))
  }
}

/// The parent the actor starts under, with the default supervisor strategy.
struct Parent;

impl Actor for Parent {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Watches the actor and keeps whether the handle was marked when it learnt
/// of the end.
struct Watcher {
  handle: ActorHandle,
  seen: Arc<Mutex<Option<bool>>>,
}

impl Actor for Watcher {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      *self.seen.lock().unwrap() = Some(self.handle.is_terminated());
    };
    Ok(())
  }
}

/// What the watcher learnt: nothing yet, the end after the handle was
/// marked, or the end before.
fn watcher_answer(seen: Option<bool>) -> &'static str {
  match seen {
    | None => "not yet",
    | Some(true) => "after the mark",
    | Some(false) => "before the mark",
  }
}

/// What the replay compares with each state of a handle run.
#[derive(Clone, Debug, PartialEq, Eq)]
struct HandleObserved {
  phase: String,
  generation: i64,
  inst_state: i64,
  mailbox: Vec<String>,
  processed_seq: i64,
  last_seq: i64,
  snapshot: String,
  terminated: bool,
  watcher: &'static str,
  probe_leak: bool,
  timeouts: i64,
}

/// The snapshot the handle holds: none before the first probe is processed,
/// or the generation and the state of the instance that processed it.
fn snapshot(generation: i64, state: i64) -> String {
  format!("generation {generation}, state {state}")
}

fn queued(probe: bool, seq: i64) -> String {
  if probe {
    format!("probe {seq}")
  } else {
    "user".to_string()
  }
}

impl HandleObserved {
  /// The model's state, read the way the replay reads the system. The watcher
  /// of the system learns of the end in the run that ends the actor, so the
  /// model's watcher counts as told once the handle is marked: the model lets
  /// `notifyWatchers` come at any later step.
  fn of(state: &HandleState) -> Self {
    let watcher = match (state.notified, state.terminated) {
      | (_, true) => watcher_answer(Some(true)),
      | (true, false) => watcher_answer(Some(false)),
      | (false, false) => watcher_answer(None),
    };
    Self {
      phase: state.phase.clone(),
      generation: state.generation,
      inst_state: state.inst_state,
      mailbox: state.mailbox.iter().map(|item| queued(item.probe, item.seq)).collect(),
      processed_seq: state.processed_seq,
      last_seq: state.last_seq,
      snapshot: if state.processed_seq > 0 { snapshot(state.snap_gen, state.snap_state) } else { "none".to_string() },
      terminated: state.terminated,
      watcher,
      probe_leak: state.probe_leak,
      timeouts: state.timeouts,
    }
  }
}

/// The first step of a handle run whose state differs from the model's, and
/// the steps before it.
#[derive(Debug)]
struct HandleDivergence {
  index: usize,
  action: String,
  model: HandleObserved,
  seen: HandleObserved,
  table: String,
}

#[derive(Clone, Copy, Debug)]
enum Queued {
  User,
  Probe(u64),
}

struct HandleDriver {
  spec: FraktorSpec,
  ctd: bool,
  clock: Arc<SecondsClock>,
  shared: Arc<Shared>,
  handle: ActorHandle,
  target: ActorRef,
  seen: Arc<Mutex<Option<bool>>>,
  dead_probes: Arc<AtomicUsize>,
  queue: Vec<Queued>,
  last_seq: u64,
}

impl HandleDriver {
  /// A system with a parent, the actor under it with its own handle, not yet
  /// started, a watcher of the actor, and a counter of the dead letters that
  /// carry none of the replay's own messages, which are the probes.
  fn new(state: &HandleState, hides_snapshot: bool) -> Self {
    let clock = Arc::new(SecondsClock::default());
    let mut spec =
      FraktorSpec::with_setup(SPEC_SYSTEM_NAME, ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone())));
    let period = (state.timeout > 0)
      .then(|| Duration::from_secs(u64::try_from(state.timeout).expect("a period") * SECONDS_PER_TICK));
    let shared = Arc::new(Shared { period, hides_snapshot, ..Shared::default() });
    let dead_probes = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&dead_probes);
    let system = spec.system_mut();
    let collector = system.function_ref("probe-dead-letters", move |_: Option<&ActorRef>, message: Message| {
      let carried = message
        .downcast_ref::<DeadLetter>()
        .map(DeadLetter::message)
        .or_else(|| message.downcast_ref::<SuppressedDeadLetter>().map(SuppressedDeadLetter::message));
      if let Some(carried) = carried {
        let own = carried.is::<Work>()
          || carried.is::<Poke>()
          || carried.is::<SelfStop>()
          || carried.is::<Fail>()
          || carried.is::<ReceiveTimeout>()
          || carried.is::<Terminated>();
        if !own {
          counter.fetch_add(1, Ordering::SeqCst);
        }
      }
    });
    let stream = system.event_stream();
    stream.subscribe(Some(collector.clone()), EventClass::of::<DeadLetter>());
    stream.subscribe(Some(collector), EventClass::of::<SuppressedDeadLetter>());
    let parent = system.actor_of(Props::new(|| Parent));
    let seen = Arc::new(Mutex::new(None));
    let handle = ActorHandle::new();
    let (watcher_handle, slot) = (handle.clone(), Arc::clone(&seen));
    let watcher =
      system.actor_of(Props::new(move || Watcher { handle: watcher_handle.clone(), seen: Arc::clone(&slot) }));
    system.run_until_idle();
    let factory_shared = Arc::clone(&shared);
    let mut props = Props::new(move || {
      let generation = factory_shared.instances.fetch_add(1, Ordering::SeqCst);
      factory_shared.inst_state.store(0, Ordering::SeqCst);
      Counted { generation, count: 0, shared: Arc::clone(&factory_shared) }
    });
    let dispatcher = if state.ctd { CALLING_THREAD_DISPATCHER_ID } else { DEFAULT_DISPATCHER_ID };
    props = props.with_dispatcher(dispatcher);
    let target = system
      .downgrade()
      .try_spawn_test_actor(Some(&parent), props, None, handle.clone())
      .expect("the actor is created");
    system.watch(&watcher, &target);
    Self { spec, ctd: state.ctd, clock, shared, handle, target, seen, dead_probes, queue: Vec::new(), last_seq: 0 }
  }

  fn gone(&self) -> bool {
    self.target.is_mailbox_closed()
  }

  fn observed(&self) -> HandleObserved {
    let phase = if self.gone() {
      "stopped"
    } else if self.handle.has_started() {
      "running"
    } else {
      "pending"
    };
    // A handle without a snapshot and one with a snapshot of another type
    // are told apart from every snapshot the actor publishes.
    let snapshot = match self.handle.read_snapshot::<(i64, i64)>() {
      | Some((generation, state)) => snapshot(generation, state),
      | None if self.handle.has_snapshot() => "of another type".to_string(),
      | None => "none".to_string(),
    };
    let number = |value: u64| i64::try_from(value).expect("a small number");
    HandleObserved {
      phase: phase.to_string(),
      generation: number(self.handle.generation()),
      inst_state: self.shared.inst_state.load(Ordering::SeqCst),
      mailbox: self
        .queue
        .iter()
        .map(|item| match item {
          | Queued::User => queued(false, 0),
          | Queued::Probe(seq) => queued(true, number(*seq)),
        })
        .collect(),
      processed_seq: number(self.handle.processed_sequence()),
      last_seq: number(self.last_seq),
      snapshot,
      terminated: self.handle.is_terminated(),
      watcher: watcher_answer(*self.seen.lock().unwrap()),
      probe_leak: self.dead_probes.load(Ordering::SeqCst) > 0,
      timeouts: i64::try_from(self.shared.timeouts.load(Ordering::SeqCst)).expect("a small count"),
    }
  }

  fn run_until_idle(&mut self) {
    self.spec.system_mut().run_until_idle();
    if self.gone() {
      self.queue.clear();
    }
  }

  /// Hands one message over, and takes off the queue the item it was: the
  /// probe whose number the handle now has, or the oldest user message.
  fn deliver_one(&mut self) {
    let (processed, done) = (self.handle.processed_sequence(), self.shared.user_done.load(Ordering::SeqCst));
    self.spec.system_mut().run_one();
    let now = self.handle.processed_sequence();
    let at = if now > processed {
      self.queue.iter().position(|item| matches!(item, Queued::Probe(seq) if *seq == now))
    } else if self.shared.user_done.load(Ordering::SeqCst) > done {
      self.queue.iter().position(|item| matches!(item, Queued::User))
    } else {
      None
    };
    if let Some(at) = at {
      self.queue.remove(at);
    }
  }

  fn tell(&self, message: impl Any + Send + Sync) {
    self.target.tell(message, self.spec.system().dead_letters());
  }

  /// Performs one model step on the system:
  ///
  /// - `start`: the system runs until idle, and the actor runs `pre_start`. A start with a queued
  ///   item hands that item over in the same turn of the mailbox, so it is `run_one`, and the next
  ///   `deliverHead` does nothing ([`replay_handle`] compares the start with the state after it);
  /// - `startFails`: the same, with a `pre_start` that fails;
  /// - `sendUser`: a `tell`;
  /// - `startRead`: `ActorHandle::send_read_probe`, as `TestActorRef` sends it, or nothing once the
  ///   actor has stopped;
  /// - `deliverHead`: `run_one`;
  /// - `requestStop`: `ActorSystem::stop`, which queues the stop of a child;
  /// - `processStop`: the system runs until idle;
  /// - `restart`, `restartFails`: the actor handles a message that fails, and the system runs until
  ///   idle; for `restartFails` the new instance's `post_restart` fails too ([`fail_steps`] says
  ///   where that message is sent);
  /// - `directReceive(stop)`: `WeakActorSystem::receive_directly`, as `TestActorRef::receive` calls
  ///   it; when that stopped the actor, the system runs until idle so that the watcher hears of it;
  /// - `finishRead`, `notifyWatchers`, `idle`: nothing; the read's result is the handle the replay
  ///   compares at every step;
  /// - `tick`: the clock advances one tick, and the system runs until idle when nothing is queued;
  /// - a bug action: the real step it replaces.
  fn step(&mut self, action: &str) {
    match action {
      | "start" | "startFails" => {
        self.shared.fail_start.store(action == "startFails", Ordering::SeqCst);
        if self.queue.is_empty() || action == "startFails" {
          self.run_until_idle();
        } else {
          self.deliver_one();
        }
      },
      | "sendUser" => {
        self.tell(Work);
        if !self.ctd {
          self.queue.push(Queued::User);
        }
      },
      | "startRead" | "bugReadWithoutProbe" => {
        if !self.gone() {
          self.last_seq = self.handle.send_read_probe(&self.target);
          if !self.ctd {
            self.queue.push(Queued::Probe(self.last_seq));
          }
        }
      },
      | "deliverHead" | "bugProbeOvertakes" => self.deliver_one(),
      | "requestStop" => self.spec.system_mut().stop(&self.target),
      | "processStop" | "bugProbeToDeadLetters" | "bugStopWithoutMark" => self.run_until_idle(),
      | "restart" | "bugSequenceRewind" | "restartFails" => {
        self.shared.fail_restart.store(action == "restartFails", Ordering::SeqCst);
        self.run_until_idle();
      },
      | "directReceive(true)" | "directReceive(false)" | "bugDirectSkipsSystemRun(true)" => {
        let stop = action.ends_with("(true)");
        let message = if stop { Message::new(SelfStop) } else { Message::new(Poke) };
        let sender = self.spec.system().dead_letters();
        let outcome = self.spec.system().downgrade().receive_directly(&self.target, message, sender);
        assert!(!matches!(outcome, RunOutcome::Failed { .. }), "the direct receive fails");
        if self.gone() {
          self.run_until_idle();
        }
      },
      | "finishRead" | "notifyWatchers" | "bugNotifyBeforeHandle" | "idle" => {},
      | "tick" => {
        self.clock.0.fetch_add(SECONDS_PER_TICK, Ordering::Relaxed);
        if self.queue.is_empty() {
          self.run_until_idle();
        }
      },
      | other => panic!("the handle replay has no step for `{other}`"),
    }
  }
}

/// The steps before which the replay sends the message that fails, for each
/// `restart` and `restartFails`. The model restarts the actor whatever its
/// mailbox holds; the system restarts it when it fails on a message, which
/// must be the next one the mailbox hands over. So that message goes in just
/// before the item at the head of the model's mailbox at the restart: before
/// the probe of that number, or before the user message after the ones handled.
fn fail_steps(states: &[HandleState]) -> Vec<usize> {
  let restarts = ["restart", "restartFails", "bugSequenceRewind"];
  let mut steps = Vec::new();
  for (index, state) in states.iter().enumerate() {
    if !restarts.contains(&state.action.as_str()) {
      continue;
    }
    let before = &states[index - 1];
    let step = match before.mailbox.first() {
      | None => index,
      | Some(head) if head.probe => states.iter().position(|s| s.last_seq == head.seq).expect("the probe was sent"),
      | Some(_) => states.iter().position(|s| s.user_sent == before.user_done + 1).expect("the message was sent"),
    };
    steps.push(step);
  }
  steps
}

/// Replays a handle run up to the first step whose state differs from the
/// model's, and answers that step with the table of the steps before.
fn replay_handle(states: &[HandleState]) -> Result<(), Box<HandleDivergence>> {
  replay_handle_on(states, false)
}

/// Replays a handle run on an actor that publishes its snapshot, or, with
/// `hides_snapshot`, on one that publishes none.
fn replay_handle_on(states: &[HandleState], hides_snapshot: bool) -> Result<(), Box<HandleDivergence>> {
  let fails = fail_steps(states);
  let mut driver = HandleDriver::new(&states[0], hides_snapshot);
  let mut table = String::new();
  let mut divergence = None;
  let mut fused = false;
  for (index, state) in states.iter().enumerate() {
    let action = state.action.as_str();
    if index == 0 {
      // The system the driver built for the run's first state.
    } else if action.starts_with("all {") {
      // A run that sets the model's state outright: a fresh system with the
      // actor started on the dispatcher that state names.
      driver.spec.terminate();
      driver = HandleDriver::new(state, hides_snapshot);
      driver.step("start");
    } else if fused {
      assert_eq!(action, "deliverHead", "a start that hands its queued item over is followed by its delivery");
      fused = false;
    } else {
      if fails.contains(&index) {
        driver.tell(Fail);
      }
      fused = action == "start" && !driver.queue.is_empty();
      driver.step(action);
    }
    let model =
      HandleObserved::of(if fused { states.get(index + 1).expect("a delivery follows the start") } else { state });
    let seen = driver.observed();
    table.push_str(&format!("{action:<32} {seen:?}\n"));
    if model != seen {
      divergence =
        Some(Box::new(HandleDivergence { index, action: action.to_string(), model, seen, table: table.clone() }));
      break;
    }
  }
  driver.spec.terminate();
  divergence.map_or(Ok(()), Err)
}

#[test]
fn the_handle_follows_every_step_of_the_model() {
  let traces = handle_traces();
  let runs = [
    ("readSeesProcessedMessagesTest", traces.read_sees_processed_messages_test),
    ("probeWaitsForStartTest", traces.probe_waits_for_start_test),
    ("restartReadSeesNewInstanceTest", traces.restart_read_sees_new_instance_test),
    ("stopWithProbeInFlightTest", traces.stop_with_probe_in_flight_test),
    ("restartFailureStopsTest", traces.restart_failure_stops_test),
    ("startFailureStopsTest", traces.start_failure_stops_test),
    ("directReceiveKeepsTheQueueTest", traces.direct_receive_keeps_the_queue_test),
    ("directReceiveStopWaitsForTheMailboxTest", traces.direct_receive_stop_waits_for_the_mailbox_test),
    ("directReceiveStopsOnCallingThreadTest", traces.direct_receive_stops_on_calling_thread_test),
    ("callingThreadReadSeesSyncMessagesTest", traces.calling_thread_read_sees_sync_messages_test),
  ];
  let failures: Vec<String> = runs
    .iter()
    .filter_map(|(name, states)| {
      replay_handle(states).err().map(|d| {
        format!("{name}: step {} `{}`\n  model {:?}\n  seen  {:?}\n{}", d.index, d.action, d.model, d.seen, d.table)
      })
    })
    .collect();
  assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// Replays a run that takes a bug action and answers where the replay left it.
fn rejected(states: &[HandleState]) -> Box<HandleDivergence> {
  match replay_handle(states) {
    | Ok(()) => panic!("the system follows the bug"),
    | Err(divergence) => divergence,
  }
}

// Negative control: the stop publishes the queued probe as a dead letter; the
// system drops it.
#[test]
fn the_replay_rejects_a_stop_that_publishes_the_probes() {
  let d = rejected(&handle_traces().bug_probe_to_dead_letters_test);
  assert!(
    d.index == 4 && d.action == "bugProbeToDeadLetters" && d.model.probe_leak && !d.seen.probe_leak,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: the stop does not mark the handle; the system marks it.
#[test]
fn the_replay_rejects_a_stop_that_leaves_the_handle_unmarked() {
  let d = rejected(&handle_traces().bug_stop_without_mark_test);
  assert!(
    d.index == 4 && d.action == "bugStopWithoutMark" && !d.model.terminated && d.seen.terminated,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: a read trusts the last number and sends no probe; the
// system sends probe 2.
#[test]
fn the_replay_rejects_a_read_without_a_probe() {
  let d = rejected(&handle_traces().bug_read_without_probe_test);
  assert!(
    d.index == 6
      && d.action == "bugReadWithoutProbe"
      && d.model.mailbox.is_empty()
      && d.model.last_seq == 1
      && d.seen.mailbox == ["probe 2"]
      && d.seen.last_seq == 2,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: a restart resets the processed number; the system keeps 1.
#[test]
fn the_replay_rejects_a_restart_that_rewinds_the_number() {
  let d = rejected(&handle_traces().bug_sequence_rewind_test);
  assert!(
    d.index == 5 && d.action == "bugSequenceRewind" && d.model.processed_seq == 0 && d.seen.processed_seq == 1,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: the probe overtakes the user message queued before it;
// the system hands the user message over first.
#[test]
fn the_replay_rejects_a_probe_that_overtakes() {
  let d = rejected(&handle_traces().bug_probe_overtakes_test);
  assert!(
    d.index == 4
      && d.action == "bugProbeOvertakes"
      && d.model.mailbox == ["user"]
      && d.model.processed_seq == 1
      && d.seen.mailbox == ["probe 1"]
      && d.seen.processed_seq == 0,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: the watchers are told while the stop is pending; the
// system tells them nothing yet.
#[test]
fn the_replay_rejects_watchers_told_before_the_mark() {
  let d = rejected(&handle_traces().bug_notify_before_handle_test);
  assert!(
    d.index == 3
      && d.action == "bugNotifyBeforeHandle"
      && d.model.watcher == "before the mark"
      && d.seen.watcher == "not yet",
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: elsewhere than on the calling-thread dispatcher, the stop
// that `receive` queued is lost, so the model keeps the actor running through
// the next run of the system; the system stops it then.
#[test]
fn the_replay_rejects_a_direct_stop_that_is_lost() {
  let traces: DirectStopLostTraces =
    itf::from_str(include_str!("fixtures/test_actor_ref/handle_direct_stop_lost_traces.json"))
      .expect("decode the lost stop mutant");
  let d = rejected(&traces.direct_receive_stop_waits_for_the_mailbox_test);
  assert!(
    d.index == 3
      && d.action == "tick"
      && d.model.phase == "running"
      && !d.model.terminated
      && d.seen.phase == "stopped"
      && d.seen.terminated,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control (#1972): on CallingThread, leaving a self-stop queued by
// `directReceive(true)` unsettled disagrees with the real system, which stops
// the actor synchronously before `receive_directly` returns.
#[test]
fn the_replay_rejects_unsettled_direct_stop_on_calling_thread() {
  let d = rejected(&handle_traces().bug_direct_skips_system_run_test);
  assert!(
    d.index == 1
      && d.action == "bugDirectSkipsSystemRun(true)"
      && d.model.phase == "running"
      && !d.model.terminated
      && d.seen.phase == "stopped"
      && d.seen.terminated,
    "{d:?}\n{}",
    d.table
  );
}

// Negative control: an actor that publishes no snapshot leaves the handle
// without one once its probe is processed; the model has the snapshot of the
// instance that processed it.
#[test]
fn the_replay_rejects_a_handle_without_a_snapshot() {
  let d = match replay_handle_on(&handle_traces().read_sees_processed_messages_test, true) {
    | Ok(()) => panic!("the system follows the model without a snapshot"),
    | Err(divergence) => divergence,
  };
  assert!(
    d.index == 7
      && d.action == "deliverHead"
      && d.model.snapshot == "generation 0, state 2"
      && d.seen.snapshot == "none",
    "{d:?}\n{}",
    d.table
  );
}
