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

//! Drives one aggregate, its store and the recovery permitter through the traces of the contract.

use std::{
  collections::BTreeSet,
  fmt,
  sync::{Arc, Mutex, MutexGuard, PoisonError},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef as ClassicActorRef;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{poison_pill::PoisonPill, Behavior, Behaviors, Signal, SupervisorStrategy},
  context::ActorContext,
  eventstream::{Dropped, EventStream, UnhandledMessage},
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PersistenceSetup},
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit, ReturnRecoveryPermit},
};
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_kernel::state::{
  DurableStateSignal, StateEffectorSignal, StateSourcedEffector, StateSourcedEffectorConfig,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::held_store::{value_of, AsText, HeldStore, Request, Total};
use crate::effector::{Host, PATIENCE};
use crate::mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver};

const SPEC: &str = "specs/interface/state_sourced_effector_contract.qnt";
const ID: &str = "total";
const FOREIGN: u64 = 10;

/// `writeTest` and the other runs, each with its number of states.
const RUNS: [(&str, usize); 8] = [
  ("writeTest", 13),
  ("overflowTest", 6),
  ("conflictTest", 10),
  ("failedWriteTest", 12),
  ("failedLoadTest", 6),
  ("poisonRecoveryTest", 7),
  ("poisonWriteTest", 8),
  ("poisonRestartTest", 9),
];

enum Command {
  Handle(u64),
  /// Watches the actor, whose end then shows what a signal handler sees during the write.
  Persist(ActorRef<()>),
  Delete(ActorRef<()>),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  WaitingPermit,
  Loading,
  Handling,
  Writing,
  Stopped,
}

/// The fields of the contract that the outside can see.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  phase: Phase,
  visible: u64,
  stored: u64,
  revision: u64,
  proposed: u64,
  written: u64,
  waiting: u64,
  handled: u64,
  dropped: BTreeSet<u64>,
  refused: BTreeSet<u64>,
  completed: u64,
  failed: u64,
  confirmed: u64,
}

/// What the callbacks of the aggregate and the event stream noted.
#[derive(Default)]
struct Notes {
  sent: u64,
  visible: u64,
  during_writes: usize,
  handled: Vec<u64>,
  dropped: BTreeSet<u64>,
  refused: BTreeSet<u64>,
  completed: u64,
  failed: u64,
  confirmed: u64,
}

struct Lane {
  host: Host,
  store: HeldStore,
  aggregate: ActorRef<Command>,
  notes: Arc<Mutex<Notes>>,
}

type Log = Arc<Mutex<Notes>>;

fn lock(log: &Mutex<Notes>) -> MutexGuard<'_, Notes> {
  log.lock().unwrap_or_else(PoisonError::into_inner)
}

fn digits(numbers: impl IntoIterator<Item = u64>) -> u64 {
  numbers.into_iter().fold(0, |row, number| row * 10 + number)
}

impl Lane {
  fn observe(&self) -> Seen {
    let (record, revision) = self.store.stored(ID);
    let notes = lock(&self.notes);
    let (phase, proposed, written) = if self.host.is_terminated(&self.aggregate) {
      (Phase::Stopped, 0, 0)
    } else {
      match self.store.open_request() {
        | Some(Request::Get) => (Phase::Loading, 0, 0),
        | Some(Request::Upsert(open)) => (Phase::Writing, open.revision, value_of(&open)),
        | Some(Request::Delete(revision)) => (Phase::Writing, revision, 0),
        | None if notes.completed == 0 => (Phase::WaitingPermit, 0, 0),
        | None => (Phase::Handling, 0, 0),
      }
    };
    let is_open = |n: &u64| !notes.handled.contains(n) && !notes.dropped.contains(n) && !notes.refused.contains(n);
    Seen {
      phase,
      visible: notes.visible,
      stored: record.as_ref().map_or(0, value_of),
      revision,
      proposed,
      written,
      waiting: digits((1..=notes.sent).filter(is_open)),
      handled: digits(notes.handled.iter().copied()),
      dropped: notes.dropped.clone(),
      refused: notes.refused.clone(),
      completed: notes.completed,
      failed: notes.failed,
      confirmed: notes.confirmed,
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

/// One aggregate, whose system has threads of its own when `THREADS` is set.
struct Aggregate<const THREADS: bool> {
  lane: Arc<Lane>,
  permitter: ClassicActorRef,
  blocker: ActorRef<RecoveryPermitGranted>,
}

fn backoff() -> Duration {
  dilated(Duration::from_millis(20))
}

fn recovery_timeout() -> Duration {
  dilated(PATIENCE * 6)
}

fn config(store: HeldStore, log: Log) -> StateSourcedEffectorConfig<Total> {
  StateSourcedEffectorConfig::new(ID, || Total::new(0), Arc::new(store), AsText)
    .with_stash_capacity(2.try_into().expect("not zero"))
    .with_recovery_timeout(recovery_timeout())
    .with_on_persist_failure(SupervisorStrategy::restart_with_backoff(backoff(), backoff(), 0.0))
    .with_signal_handler(move |total: &Total, signal| {
      let mut notes = lock(&log);
      match signal {
        | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryCompleted) => {
          notes.completed += 1;
          notes.visible = total.0;
        },
        | StateEffectorSignal::DurableState(DurableStateSignal::RecoveryFailed(_)) => notes.failed += 1,
        | StateEffectorSignal::Actor(Signal::Terminated(_)) => {
          notes.during_writes += 1;
          notes.visible = total.0;
        },
        | StateEffectorSignal::Actor(_) => return Ok(false),
      }
      Ok(true)
    })
}

fn aggregate(store: HeldStore, log: Log) -> Behavior<Command> {
  StateSourcedEffector::behavior(config(store, log.clone()), move |_, _, effector| {
    let log = log.clone();
    Ok(Behaviors::try_receive(move |ctx: &mut dyn ActorContext<Command>, command| {
      let seen = effector.with_state(ctx, |total| total.0)?;
      match command {
        | Command::Handle(number) => {
          let mut notes = lock(&log);
          notes.visible = seen;
          notes.handled.push(number);
          Ok(Behaviors::same())
        },
        | Command::Persist(watched) => {
          ctx.watch(&watched);
          let log = log.clone();
          effector.persist_state(ctx, Total::new(effector.last_revision() + 1), move |_, total| {
            let mut notes = lock(&log);
            notes.confirmed += 1;
            notes.visible = total.0;
            Ok(Behaviors::same())
          })
        },
        | Command::Delete(watched) => {
          ctx.watch(&watched);
          let (log, handle) = (log.clone(), effector.clone());
          effector.delete_state(ctx, move |ctx| {
            let total = handle.with_state(ctx, |total| total.0)?;
            let mut notes = lock(&log);
            notes.confirmed += 1;
            notes.visible = total;
            Ok(Behaviors::same())
          })
        },
      }
    }))
  })
}

fn number(command: &Command) -> Option<u64> {
  if let Command::Handle(number) = command {
    Some(*number)
  } else {
    None
  }
}

fn observe_lost(host: &Host, log: &Log) {
  let drops = log.clone();
  let on_dropped = host.spawn(
    Behaviors::receive_message(move |_: Dropped| {
      // The event names only the type of the command, and the replay waits for it before it sends
      // the next one.
      let mut notes = lock(&drops);
      let newest = notes.sent;
      notes.dropped.insert(newest);
      Behaviors::same()
    }),
    "dropped",
  );
  let refused = log.clone();
  let on_unhandled = host.spawn(
    Behaviors::receive_message(move |event: UnhandledMessage| {
      let number = event.with_message(|command: &Command| number(command)).flatten();
      lock(&refused).refused.extend(number);
      Behaviors::same()
    }),
    "unhandled",
  );
  let stream = host.system().event_stream();
  stream.tell(EventStream::subscribe(on_dropped));
  stream.tell(EventStream::subscribe(on_unhandled));
}

impl<const THREADS: bool> Aggregate<THREADS> {
  /// Starts an aggregate while another actor holds the only permit.
  fn start() -> Self {
    let persistence = PersistenceSetup::new().with_max_concurrent_recoveries(1);
    let host = if THREADS { Host::threads(persistence) } else { Host::driven(persistence) };
    let (store, notes) = (HeldStore::default(), Log::default());
    observe_lost(&host, &notes);
    let permitter = Persistence::get(&host.system().classic().downgrade()).expect("persistence").recovery_permitter();
    let granted = Arc::new(Mutex::new(false));
    let seen = granted.clone();
    let blocker = host.spawn(
      Behaviors::receive_message(move |RecoveryPermitGranted| {
        *seen.lock().unwrap() = true;
        Behaviors::same()
      }),
      "blocker",
    );
    permitter.tell(RequestRecoveryPermit, blocker.to_classic().expect("classic"));
    wait(&host, || *granted.lock().unwrap());
    let actor = host.spawn(aggregate(store.clone(), notes.clone()), "aggregate");
    let lane = Lane { host, store, aggregate: actor, notes };
    Self { lane: Arc::new(lane), permitter, blocker }
  }

  /// Sends a write, and lets the aggregate handle a signal once the store has it.
  fn write(&self, command: impl FnOnce(ActorRef<()>) -> Command) {
    let Lane { host, store, aggregate, notes } = &*self.lane;
    let writes = lock(notes).during_writes;
    let watched = host.spawn(Behaviors::receive_message(|()| Behaviors::stopped()), &format!("watched-{writes}"));
    aggregate.tell(command(watched.clone()));
    wait(host, || store.open_request().is_some());
    watched.tell(());
    wait(host, || lock(notes).during_writes == writes + 1);
  }

  /// Waits until the restarted aggregate asks the store for its state.
  fn await_restart(&self) {
    let Lane { host, store, .. } = &*self.lane;
    host.settle();
    host.time_passes(backoff() * 2);
    wait(host, || matches!(store.open_request(), Some(Request::Get)));
  }

  /// Lets the time of the recovery run out. The answer of the store comes after the restart.
  fn time_out(&self) {
    let late = self.lane.store.take().1;
    self.lane.host.time_passes(recovery_timeout());
    self.await_restart();
    late.release();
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
    let Lane { host, store, aggregate, notes } = &*self.lane;
    match step.action_taken() {
      | "Init" => {},
      | "Arrive" => {
        let number = lock(notes).sent + 1;
        lock(notes).sent = number;
        aggregate.tell(Command::Handle(number));
      },
      | "Grant" => self.permitter.tell(ReturnRecoveryPermit, self.blocker.to_classic().expect("classic")),
      | "Load" | "Commit" => store.answer(),
      | "Persist" => self.write(Command::Persist),
      | "Delete" => self.write(Command::Delete),
      | "FailLoad" | "FailWrite" => {
        store.fail();
        self.await_restart();
      },
      | "Conflict" => {
        store.conflict(FOREIGN + store.stored(ID).1 + 1);
        self.await_restart();
      },
      | "TimeOut" => self.time_out(),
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
fn the_aggregate_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Aggregate::<false>::start);
}

/// Only a clock that the test moves can end the time of a recovery and nothing else.
#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn a_recovery_out_of_time_follows_the_contract() {
  replay_mbt(SPEC, &[("timeOutTest", 6)], Aggregate::<false>::start);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_aggregate_on_threads_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Aggregate::<true>::start);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_aggregate_rejects_broken_contracts() {
  let mutants = [
    Mutant {
      name: "BugEagerState",
      run: "conflictTest",
      edits: &[("written: state.revision + 1 }", "written: state.revision + 1, visible: state.revision + 1 }")],
      violates: ("visibleStateUnchangedUntilCommit", "persist"),
      diverges: "conflictTest step 3 Persist.visible: expected 1, got 0",
    },
    Mutant {
      name: "BugDroppedStash",
      run: "conflictTest",
      edits: &[("waiting: state.waiting,", "waiting: 0,")],
      violates: ("stashPreservedAcrossBackoffRestart", "conflict"),
      diverges: "conflictTest step 6 Conflict.waiting: expected 0, got 12",
    },
    Mutant {
      name: "BugDeleteKeepsRevision",
      run: "failedWriteTest",
      edits: &[("proposed: 1 + state.revision", "proposed: state.revision")],
      violates: ("revisionMonotonicOnCommittedWrite", "delete"),
      diverges: "failedWriteTest step 5 Delete.proposed: expected 1, got 2",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Aggregate::<false>::start);
}
