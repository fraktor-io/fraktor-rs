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

//! Drives one aggregate and its store through the traces of the contract.

use std::{
  fmt,
  sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  eventstream::{DeadLetter, EventStream},
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::{DurableStateSignal, StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::{
  effector::{Host, PATIENCE},
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
  state_sourced_effector::{value_of, AsText, HeldStore, InStore, Request, Total},
};

const SPEC: &str = "specs/interface/durable_state_behavior_contract.qnt";
const ID: &str = "counter";
/// More than any run has.
const SIGNALS: usize = 4;

/// The runs of the contract, each with its number of states.
const RUNS: [(&str, usize); 6] = [
  ("replyTest", 11),
  ("releaseTest", 8),
  ("restartTest", 8),
  ("restartSignalTest", 8),
  ("poisonTest", 9),
  ("quitTest", 7),
];

/// The step of the contract that two of the mutants change.
const WRITE: &str = "take(Write, beginWrite(state, state.visible + 1, Reply, 0))";

#[derive(Clone)]
enum Command {
  /// The token shows how long the aggregate keeps the command.
  Handle(u64, #[expect(dead_code, reason = "The notes count its owners through a weak reference")] Arc<()>),
  OpenGate,
  Write,
  Delete,
  Quit,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  Loading,
  Handling,
  Persisting,
  Stopped,
}

/// The fields of the contract that the outside can see.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  visible: u64,
  stored: u64,
  revision: u64,
  written: u64,
  proposed: u64,
  writer: u64,
  gate_open: bool,
  sent: u64,
  waiting: u64,
  held: u64,
  handled: u64,
  lost: u64,
  dead: u64,
  reply: u64,
  replied: u64,
  ran_after_stop: u64,
  seen: u64,
}

/// What the handlers, the callbacks and the dead letters noted.
#[derive(Default)]
struct Notes {
  /// The tokens of the numbered commands, the first one of command 1.
  tokens: Vec<Weak<()>>,
  signals: usize,
  visible: u64,
  gate_open: bool,
  writer: u64,
  /// The commands that asked for a write.
  asked: Vec<u64>,
  held: Vec<u64>,
  handled: Vec<u64>,
  dead: u64,
  reply: u64,
  replied: u64,
  ran_after_stop: u64,
  seen: u64,
}

type Log = Arc<Mutex<Notes>>;

fn lock(log: &Mutex<Notes>) -> MutexGuard<'_, Notes> {
  log.lock().unwrap_or_else(PoisonError::into_inner)
}

fn digits(numbers: impl IntoIterator<Item = u64>) -> u64 {
  numbers.into_iter().fold(0, |row, number| row * 10 + number)
}

struct Lane {
  host: Host,
  store: HeldStore,
  aggregate: ActorRef<Command>,
  log: Log,
}

impl Lane {
  fn observe(&self) -> Seen {
    let (record, revision) = self.store.stored(ID);
    let (phase, proposed, written) = if self.host.is_terminated(&self.aggregate) {
      (Phase::Stopped, 0, 0)
    } else {
      match self.store.open_request() {
        | Some(Request::Get) => (Phase::Loading, 0, 0),
        | Some(Request::Upsert(open)) => (Phase::Persisting, open.revision, value_of(&open)),
        | Some(Request::Delete(revision)) => (Phase::Persisting, revision, 0),
        | None => (Phase::Handling, 0, 0),
      }
    };
    let notes = lock(&self.log);
    let writer = if phase == Phase::Persisting { notes.writer } else { 0 };
    let sent = notes.tokens.len() as u64;
    let is_kept = |number: &u64| notes.tokens[*number as usize - 1].strong_count() > 0;
    let reached = |number: &u64| [&notes.asked, &notes.held, &notes.handled].iter().any(|row| row.contains(number));
    Seen {
      phase,
      visible: notes.visible,
      stored: record.as_ref().map_or(0, value_of),
      revision,
      written,
      proposed,
      writer,
      gate_open: notes.gate_open,
      sent,
      waiting: digits((1..=sent).filter(|number| is_kept(number) && !reached(number))),
      held: digits(notes.held.iter().copied().filter(is_kept)),
      handled: digits(notes.handled.iter().copied()),
      lost: digits(notes.asked.iter().copied().filter(|number| *number != writer && !notes.handled.contains(number))),
      dead: notes.dead,
      reply: notes.reply,
      replied: notes.replied,
      ran_after_stop: notes.ran_after_stop,
      seen: notes.seen,
    }
  }
}

/// The state of the model, or the one that the aggregate is in at the moment of the comparison.
enum View {
  Model(Seen),
  Live(Arc<Lane>),
}

impl View {
  fn with<T>(&self, read: impl FnOnce(&Seen) -> T) -> T {
    match self {
      | Self::Model(seen) => read(seen),
      | Self::Live(lane) => read(&lane.observe()),
    }
  }
}

impl fmt::Debug for View {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    self.with(|seen| seen.fmt(f))
  }
}

impl PartialEq for View {
  fn eq(&self, other: &Self) -> bool {
    self.with(|one| other.with(|two| one == two))
  }
}

impl Serialize for View {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    self.with(|seen| seen.serialize(serializer))
  }
}

impl<'de> Deserialize<'de> for View {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    Seen::deserialize(deserializer).map(Self::Model)
  }
}

fn backoff() -> Duration {
  dilated(Duration::from_millis(20))
}

/// Notes what the side effects behind a write see. The write belongs to `writer`.
fn follow_up(log: &Log, effector: &StateSourcedEffector<Total, Command>, writer: u64) -> impl FnOnce(&Total) + Send {
  let (log, effector) = (log.clone(), effector.clone());
  move |total| {
    let mut notes = lock(&log);
    notes.visible = total.0;
    notes.reply = total.0;
    notes.replied = DurableStateBehavior::last_sequence_number(&effector);
    if writer != 0 {
      notes.handled.push(writer);
    }
  }
}

fn on_command(
  log: &Log,
  total: &Total,
  command: &Command,
  effector: &StateSourcedEffector<Total, Command>,
) -> Effect<Total> {
  let mut notes = lock(log);
  notes.visible = total.0;
  let writer = if let Command::Handle(number, _) = command { *number } else { 0 };
  notes.held.retain(|number| *number != writer);
  let next = Total::new(total.0 + 1);
  notes.writer = writer;
  match command {
    | Command::Handle(number, _) if total.0 > 0 => {
      notes.handled.push(*number);
      Effect::none().into()
    },
    | Command::Handle(number, _) if !notes.gate_open => {
      notes.held.push(*number);
      Effect::stash().into()
    },
    | Command::Handle(number, _) => {
      notes.asked.push(*number);
      Effect::persist(next).then_run(follow_up(log, effector, writer)).into()
    },
    | Command::OpenGate => {
      notes.gate_open = true;
      Effect::unstash_all()
    },
    | Command::Write => Effect::persist(next).then_run(follow_up(log, effector, writer)).into(),
    | Command::Delete => Effect::delete().then_run(follow_up(log, effector, writer)).into(),
    | Command::Quit => {
      let late = log.clone();
      Effect::persist(next)
        .then_run(follow_up(log, effector, writer))
        .then_stop()
        .then_run(move |total| lock(&late).ran_after_stop = total.0)
        .into()
    },
  }
}

fn aggregate(store: HeldStore, log: Log) -> Behavior<Command> {
  let signals = log.clone();
  let config = StateSourcedEffectorConfig::new(ID, || Total::new(0), AsText).in_store("test.state", &store);
  DurableStateBehavior::from_config(config, move |total: &Total, command, effector| {
    on_command(&log, total, command, effector)
  })
  .on_persist_failure(SupervisorStrategy::restart_with_backoff(backoff(), backoff(), 0.0))
  .receive_signal(move |total, signal, _| {
    let mut notes = lock(&signals);
    match signal {
      | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted) => notes.visible = total.0,
      | StateEffectorSignal::Actor(Signal::Terminated(_)) => {
        notes.signals += 1;
        notes.seen = total.0;
      },
      | _ => return Ok(false),
    }
    Ok(true)
  })
  .into_behavior()
}

fn observe_dead_letters(host: &Host, log: &Log) {
  let log = log.clone();
  let on_dead_letter = host.spawn(
    Behaviors::receive_message(move |letter: DeadLetter| {
      let number = letter.with_message(|command: &Command| match command {
        | Command::Handle(number, _) => *number,
        | _ => 0,
      });
      if let Some(number) = number {
        lock(&log).dead = number;
      }
      Behaviors::same()
    }),
    "dead-letters",
  );
  host.system().event_stream().tell(EventStream::subscribe(on_dead_letter));
  host.settle();
}

/// One aggregate, whose system has threads of its own when `THREADS` is set.
struct Aggregate<const THREADS: bool> {
  lane: Arc<Lane>,
  /// The aggregate watches them. The end of one is a signal.
  watched: Vec<ActorRef<()>>,
}

impl<const THREADS: bool> Aggregate<THREADS> {
  fn start() -> Self {
    let persistence = PersistenceSetup::new();
    let host = if THREADS { Host::threads(persistence) } else { Host::driven(persistence) };
    let (store, log) = (HeldStore::default(), Log::default());
    observe_dead_letters(&host, &log);
    let spawn_watched =
      |index| host.spawn(Behaviors::receive_message(|()| Behaviors::stopped()), &format!("watched-{index}"));
    let watched: Vec<_> = (0..SIGNALS).map(spawn_watched).collect();
    let (targets, child) = (watched.clone(), aggregate(store.clone(), log.clone()));
    let watching = Behaviors::setup(move |ctx: &mut dyn ActorContext<Command>| {
      targets.iter().for_each(|target| ctx.watch(target));
      child.clone()
    });
    let aggregate = host.spawn(watching, "aggregate");
    let lane = Lane { host, store, aggregate, log };
    wait(&lane.host, || matches!(lane.store.open_request(), Some(Request::Get)));
    Self { lane: Arc::new(lane), watched }
  }

  fn arrive(&self) {
    let token = Arc::new(());
    let number = {
      let mut notes = lock(&self.lane.log);
      notes.tokens.push(Arc::downgrade(&token));
      notes.tokens.len() as u64
    };
    self.lane.aggregate.tell(Command::Handle(number, token));
  }

  fn signal(&self) {
    let Lane { host, log, .. } = &*self.lane;
    let signals = lock(log).signals;
    self.watched[signals].tell(());
    wait(host, || lock(log).signals == signals + 1);
  }

  /// Fails the write, and waits until the restarted aggregate asks the store for its state.
  fn fail_write(&self) {
    let Lane { host, store, .. } = &*self.lane;
    store.fail();
    host.settle();
    host.time_passes(backoff() * 2);
    wait(host, || matches!(store.open_request(), Some(Request::Get)));
  }
}

fn wait(host: &Host, ready: impl Fn() -> bool) {
  host.settle();
  let deadline = Instant::now() + dilated(PATIENCE);
  while !ready() {
    assert!(matches!(host, Host::Threads(_)) && Instant::now() < deadline, "the aggregate did not get there");
    thread::yield_now();
  }
}

impl<const THREADS: bool> ItfReplayDriver for Aggregate<THREADS> {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let Lane { host, store, aggregate, .. } = &*self.lane;
    match step.action_taken() {
      | "Init" => {},
      | "Load" | "Commit" => store.answer(),
      | "Arrive" => self.arrive(),
      | "OpenGate" => aggregate.tell(Command::OpenGate),
      | "Write" => aggregate.tell(Command::Write),
      | "Delete" => aggregate.tell(Command::Delete),
      | "Quit" => aggregate.tell(Command::Quit),
      | "Signal" => self.signal(),
      | "FailWrite" => self.fail_write(),
      | "Poison" => aggregate.unsafe_upcast::<PoisonPill>().tell(PoisonPill),
      | action => panic!("unknown action {action}"),
    }
    host.settle();
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<View> {
    Ok(View::Live(self.lane.clone()))
  }
}

impl<const THREADS: bool> Driver for Aggregate<THREADS> {
  type State = View;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl<const THREADS: bool> ReplayDriver for Aggregate<THREADS> {
  const PATIENCE: Option<Duration> = if THREADS { Some(PATIENCE) } else { None };
}

impl<const THREADS: bool> State<Aggregate<THREADS>> for View {
  fn from_driver(driver: &Aggregate<THREADS>) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Aggregate::<false>::start);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_on_threads_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Aggregate::<true>::start);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_behavior_rejects_broken_contracts() {
  let mutants = [
    Mutant {
      name: "BugEarlySideEffect",
      run: "replyTest",
      edits: &[(
        WRITE,
        "take(Write, { ...beginWrite(state, state.visible + 1, Reply, 0), replied: state.revision + 1 })",
      )],
      violates: ("sideEffectsRunOnceTheStoreHasTheState", "write"),
      diverges: "replyTest step 2 Write.replied: expected 1, got 0",
    },
    Mutant {
      name: "BugEagerState",
      run: "replyTest",
      edits: &[(
        WRITE,
        "take(Write, { ...beginWrite(state, state.visible + 1, Reply, 0), visible: state.visible + 1 })",
      )],
      violates: ("signalsSeeTheConfirmedState", "write"),
      diverges: "replyTest step 2 Write.visible: expected 1, got 0",
    },
    Mutant {
      name: "BugDroppedStash",
      run: "restartSignalTest",
      edits: &[("held: state.held,", "held: 0,")],
      violates: ("stashedCommandsSurviveAFailedWrite", "failWrite"),
      diverges: "restartSignalTest step 5 FailWrite.held: expected 0, got 2",
    },
    Mutant {
      name: "BugIgnoredStop",
      run: "quitTest",
      edits: &[("stopped(changed) else", "settle({ ...changed, ranAfterStop: changed.visible }) else")],
      violates: ("aStopOutlivesLaterSideEffects", "commit"),
      diverges: "quitTest step 6 Commit.dead: expected 0, got 1",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Aggregate::<false>::start);
}
