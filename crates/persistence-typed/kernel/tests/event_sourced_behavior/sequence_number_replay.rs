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

//! Which sequence number each handler reads, over a journal and a snapshot store that wait for the trace.

use std::{
  fmt,
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  mem,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex,
  },
  task::{Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef as ClassicActorRef, setup::ActorSystemSetup, supervision::ActorError},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors, SupervisorStrategy},
};
use fraktor_persistence_kernel::{
  extension::{Persistence, PluginSettings},
  permitter::{RecoveryPermitGranted, RequestRecoveryPermit, ReturnRecoveryPermit},
  snapshot::SnapshotStore,
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_testkit::dilated;
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  EventAdapter, EventSourcedEffectorConfig,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use super::gated_replay_journal::GatedReplayJournal;
use crate::{
  effector::{
    persistence_setup, run_until_idle, system_on_threads, test_kit_with_setup, Answer, Event, IdAdapter, TestKit,
    PATIENCE,
  },
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
};

const SPEC: &str = "specs/interface/event_sourced_behavior_sequence_number_contract.qnt";
const RUNS: [(&str, usize); 11] = [
  ("handlersTest", 10),
  ("unstashTest", 9),
  ("snapshotTest", 11),
  ("throwTest", 12),
  ("recoverySnapshotTest", 8),
  ("signalTest", 11),
  ("snapshotSignalTest", 14),
  ("adaptedReplayTest", 18),
  ("droppedEndsTest", 15),
  ("brokenReplayTest", 16),
  ("adaptedRetentionTest", 15),
];
const HELD_SNAPSHOT_STORE: &str = "held-snapshots";
const GATED_JOURNAL: &str = "gated-journal";
/// The event handler refuses this event.
const REFUSED: u64 = 0;
/// No run gives more signals to one actor.
const MAX_SIGNALS: usize = 5;
const PLAIN: u64 = 1;
/// `snapshot_when` asks for a snapshot after this event.
const SNAPSHOT: u64 = 2;
/// The adapter makes nothing of this event when it is replayed.
const DROPPED: u64 = 3;
/// The adapter makes two events of this one when it is replayed.
const SPLIT: u64 = 4;

type Subject = EventSourcedBehavior<Command, Event, String>;

#[derive(Clone, Copy)]
enum Command {
  Read,
  One,
  Batch,
  Dropped,
  Split,
  Snapshot,
  Hold,
  Release,
  ThrowOne,
  ThrowInBatch,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  AwaitingPermit,
  Loading,
  Replaying,
  Handling,
  Writing,
  Saving,
  Stopped,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Handler {
  OnCommand,
  OnEvent,
  ThenRun,
  OnRecoveryCompleted,
  OnRecoveryFailed,
  OnSnapshotCompleted,
  OnSignal,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum SeqNr {
  None,
  Some(u64),
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Reading {
  by: Handler,
  seq_nr: SeqNr,
}

/// The rest of the model's state shows itself in the readings of the later steps.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  phase: Phase,
  stored: u64,
  snapshot: u64,
  delivered: u64,
  readings: Vec<Reading>,
}

/// Reads [`Seen`] again each time it is serialized, because an actor on threads goes on meanwhile.
struct Live(Box<dyn Fn() -> Seen>);

impl PartialEq for Live {
  fn eq(&self, other: &Self) -> bool {
    (self.0)() == (other.0)()
  }
}

impl fmt::Debug for Live {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    (self.0)().fmt(f)
  }
}

impl Serialize for Live {
  fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
    (self.0)().serialize(serializer)
  }
}

impl<'de> Deserialize<'de> for Live {
  fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
    let seen = Seen::deserialize(deserializer)?;
    Ok(Self(Box::new(move || seen.clone())))
  }
}

/// What the handlers of the actors share.
#[derive(Default)]
struct Notes {
  readings: Mutex<Vec<Reading>>,
  has_recovered: AtomicBool,
  /// Whether the held command may run.
  is_releasing: AtomicBool,
  /// How many stored events the adapter got.
  delivered: AtomicU64,
  /// Whether the adapter fails at the next stored event.
  is_breaking: AtomicBool,
}

impl Notes {
  fn read(&self, by: Handler, seq_nr: impl Into<Option<u64>>) {
    let seq_nr = seq_nr.into().map_or(SeqNr::None, SeqNr::Some);
    self.readings.lock().expect("readings").push(Reading { by, seq_nr });
  }
}

/// Drops, splits or refuses a stored event.
struct NotingAdapter(Arc<Notes>);

impl EventAdapter<Event> for NotingAdapter {
  fn adapt_to_journal(&self, event: &Event) -> Message {
    IdAdapter.adapt_to_journal(event)
  }

  fn manifest(&self, event: &Event) -> String {
    IdAdapter.manifest(event)
  }

  fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<Event>, ActorError> {
    self.0.delivered.fetch_add(1, Ordering::Relaxed);
    if self.0.is_breaking.load(Ordering::Relaxed) {
      return Err(ActorError::message("a stored event that cannot be read"));
    }
    let mut events = IdAdapter.adapt_from_journal(payload, manifest)?;
    match events[0].0 {
      | DROPPED => events.clear(),
      | SPLIT => events.push(Event(SPLIT, PhantomData)),
      | _ => {},
    }
    Ok(events)
  }
}

#[derive(Default)]
struct Snapshots {
  saved: Vec<SnapshotRecord>,
  saving: Option<SnapshotRecord>,
  is_loading: bool,
  waker: Option<Waker>,
}

/// Holds each answer about a snapshot until [`Self::finish`] or [`Self::finish_load`].
#[derive(Clone, Default)]
struct HeldSnapshots(Arc<Mutex<Snapshots>>);

impl HeldSnapshots {
  fn finish(&self) {
    let waker = {
      let mut snapshots = self.0.lock().expect("snapshots");
      let record = snapshots.saving.take().expect("a snapshot is waiting");
      snapshots.saved.push(record);
      snapshots.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn finish_load(&self) {
    let waker = {
      let mut snapshots = self.0.lock().expect("snapshots");
      assert!(mem::take(&mut snapshots.is_loading), "a recovery asks for its snapshot");
      snapshots.waker.take()
    };
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  fn is_loading(&self) -> bool {
    self.0.lock().expect("snapshots").is_loading
  }

  fn is_saving(&self) -> bool {
    self.0.lock().expect("snapshots").saving.is_some()
  }

  fn last(&self) -> u64 {
    self.0.lock().expect("snapshots").saved.last().map_or(0, |record| record.sequence_nr)
  }
}

impl SnapshotStorePort for HeldSnapshots {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Pin<Box<dyn Future<Output = Result<Option<SnapshotRecord>, SnapshotError>> + Send + 'a>>;
  type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send + 'a>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    self.0.lock().expect("snapshots").is_loading = true;
    Box::pin(poll_fn(|cx| {
      let mut snapshots = self.0.lock().expect("snapshots");
      if !snapshots.is_loading {
        return Poll::Ready(Ok(snapshots.saved.last().cloned()));
      }
      snapshots.waker = Some(cx.waker().clone());
      Poll::Pending
    }))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.0.lock().expect("snapshots").saving = Some(snapshot);
    Box::pin(poll_fn(|cx| {
      let mut snapshots = self.0.lock().expect("snapshots");
      if snapshots.saving.is_none() {
        return Poll::Ready(Ok(()));
      }
      snapshots.waker = Some(cx.waker().clone());
      Poll::Pending
    }))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

/// The behavior under test inside a supervisor that resumes. The end of each of `others` gives it a signal.
fn subject(notes: &Arc<Notes>, others: &[ActorRef<()>], retains: bool) -> Behavior<Command> {
  let (notes, others) = (Arc::clone(notes), others.to_vec());
  let behavior = Behaviors::setup(move |context| {
    for other in &others {
      context.watch(other);
    }
    numbered(&notes, retains)
  });
  Behaviors::supervise(behavior).on_failure_any(SupervisorStrategy::resume())
}

/// Each handler notes the number that it reads.
fn numbered(notes: &Arc<Notes>, retains: bool) -> Behavior<Command> {
  let (commands, events, signals) = (Arc::clone(notes), Arc::clone(notes), Arc::clone(notes));
  let on_event = move |_: String, event: &Event, sequence_number: u64| {
    events.read(Handler::OnEvent, sequence_number);
    assert_ne!(event.0, REFUSED, "a refused event");
    event.0.to_string()
  };
  let adapter = NotingAdapter(Arc::clone(notes));
  let config = EventSourcedEffectorConfig::new_with_sequence_number("sequence-number", String::new, on_event, adapter);
  let behavior = EventSourcedBehavior::from_config(config, move |_: &String, command: &Command, handle| {
    let (after, handle_after) = (Arc::clone(&commands), handle.clone());
    let then_run = move |_: &String| after.read(Handler::ThenRun, Subject::last_sequence_number(&handle_after));
    let event = |id| Event(id, PhantomData);
    let effect: Effect<Event, String> = match command {
      | Command::Hold if !commands.is_releasing.swap(false, Ordering::Relaxed) => return Effect::stash().into(),
      | Command::Release => {
        commands.is_releasing.store(true, Ordering::Relaxed);
        Effect::persist(event(PLAIN)).then_run(then_run).then_unstash_all()
      },
      | Command::Read => Effect::none().then_run(then_run).into(),
      | Command::One | Command::Hold => Effect::persist(event(PLAIN)).then_run(then_run).into(),
      | Command::Batch => Effect::persist_all(vec![event(PLAIN), event(PLAIN)]).then_run(then_run).into(),
      | Command::Dropped => Effect::persist(event(DROPPED)).then_run(then_run).into(),
      | Command::Split => Effect::persist(event(SPLIT)).then_run(then_run).into(),
      | Command::Snapshot => Effect::persist(event(SNAPSHOT)).then_run(then_run).into(),
      | Command::ThrowOne => Effect::persist(event(REFUSED)).then_run(then_run).into(),
      | Command::ThrowInBatch => Effect::persist_all(vec![event(PLAIN), event(REFUSED)]).then_run(then_run).into(),
    };
    commands.read(Handler::OnCommand, Subject::last_sequence_number(handle));
    effect
  })
  .snapshot_when(|_, event, _| event.0 == SNAPSHOT)
  .receive_signal(move |_, signal, sequence_number| {
    match signal {
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryCompleted) => {
        signals.has_recovered.store(true, Ordering::Relaxed);
        signals.read(Handler::OnRecoveryCompleted, sequence_number);
      },
      | EffectorSignal::Persistence(EventSourcedSignal::RecoveryFailed(_)) => {
        signals.read(Handler::OnRecoveryFailed, sequence_number);
      },
      | EffectorSignal::Persistence(EventSourcedSignal::SnapshotCompleted(_)) => {
        signals.read(Handler::OnSnapshotCompleted, sequence_number);
      },
      | EffectorSignal::Actor(signal) if signal.terminated().is_some() => {
        signals.read(Handler::OnSignal, sequence_number);
      },
      | _ => return Ok(false),
    }
    Ok(true)
  });
  if retains {
    behavior.with_retention(RetentionCriteria::snapshot_every(2, 2, false).expect("a valid retention")).into_behavior()
  } else {
    behavior.into_behavior()
  }
}

/// The actor runs on the threads of its system, or else on the one of the test.
struct Numbered<const THREADS: bool> {
  kit: TestKit,
  journal: GatedReplayJournal,
  snapshots: HeldSnapshots,
  notes: Arc<Notes>,
  others: Vec<ActorRef<()>>,
  actor: ActorRef<Command>,
  /// Takes the only recovery permit before the actor asks for it.
  holder: ClassicActorRef,
  has_permit: bool,
}

fn spawn_others(kit: &TestKit) -> Vec<ActorRef<()>> {
  (0..MAX_SIGNALS).map(|_| kit.spawn(Behaviors::empty())).collect()
}

fn permitter(kit: &TestKit) -> ClassicActorRef {
  Persistence::get(&kit.system().classic().downgrade()).expect("persistence").recovery_permitter()
}

impl<const THREADS: bool> Numbered<THREADS> {
  fn new() -> Self {
    let (journal, snapshots) = (GatedReplayJournal::default(), HeldSnapshots::default());
    let store = snapshots.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let store = store.clone();
      Ok(SnapshotStore::props(move || store.clone()))
    });
    let persistence = persistence_setup(&journal.held)
      .with_max_concurrent_recoveries(1)
      .with_plugin(GATED_JOURNAL, journal.plugin())
      .with_default_journal(GATED_JOURNAL)
      .with_plugin(HELD_SNAPSHOT_STORE, plugin)
      .with_default_snapshot_store(HELD_SNAPSHOT_STORE);
    let kit = if THREADS {
      ActorTestKit::from_system(system_on_threads(Behaviors::empty(), "SequenceNumberPool", persistence))
    } else {
      test_kit_with_setup("SequenceNumber", ActorSystemSetup::empty().with_setup(persistence))
    };
    let holder = kit.spawn(Behaviors::receive_message(|RecoveryPermitGranted| Behaviors::same()));
    let holder = holder.to_classic().expect("a classic actor");
    permitter(&kit).tell(RequestRecoveryPermit, holder.clone());
    let (notes, others) = (Arc::default(), spawn_others(&kit));
    let actor = kit.spawn(subject(&notes, &others, false));
    let numbered = Self { kit, journal, snapshots, notes, others, actor, holder, has_permit: false };
    numbered.settle();
    numbered
  }

  /// Runs what the last stimulus started. Threads need no help.
  fn settle(&self) {
    if !THREADS {
      run_until_idle(&self.kit);
    }
  }

  fn wait(&self, is_ready: impl Fn() -> bool) {
    self.settle();
    let deadline = Instant::now() + dilated(PATIENCE);
    while !is_ready() {
      assert!(THREADS && Instant::now() < deadline, "the actor does not get there");
      thread::yield_now();
    }
  }

  fn permit(&mut self) {
    self.has_permit = true;
    permitter(&self.kit).tell(ReturnRecoveryPermit, self.holder.clone());
    self.wait(|| self.snapshots.is_loading());
  }

  /// Gives the actor what it still waits for before the replay of its events.
  fn load(&mut self) {
    if !self.has_permit {
      self.permit();
    }
    if self.snapshots.is_loading() {
      self.snapshots.finish_load();
      self.wait(|| self.journal.held.is_waiting());
    }
  }

  /// Starts the replay of the stored events. Returns whether there is one, because the journal ends the
  /// recovery at once when nothing is left after the snapshot.
  fn start_replay(&mut self) -> bool {
    self.load();
    let has_events = stored(&self.journal) > self.snapshots.last();
    if self.journal.held.is_waiting() {
      self.journal.held.answer(Answer::Accept);
      if has_events {
        self.wait(|| self.journal.is_replaying());
      }
    }
    has_events
  }

  fn deliver_one(&mut self, is_breaking: bool) {
    assert!(self.start_replay(), "a stored event is left");
    self.notes.is_breaking.store(is_breaking, Ordering::Relaxed);
    self.journal.deliver_one();
  }

  fn restart(&mut self, retains: bool) {
    self.kit.stop(&self.actor);
    // The replay of an actor that failed still runs, and the end of the system would wait for it.
    self.journal.finish();
    permitter(&self.kit).tell(RequestRecoveryPermit, self.holder.clone());
    self.settle();
    self.has_permit = false;
    self.notes = Arc::default();
    self.others = spawn_others(&self.kit);
    self.actor = self.kit.spawn(subject(&self.notes, &self.others, retains));
  }
}

fn stored(journal: &GatedReplayJournal) -> u64 {
  journal.held.rows().last().map_or(0, |row| row.sequence_nr)
}

impl<const THREADS: bool> ItfReplayDriver for Numbered<THREADS> {
  type State = Live;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    drop(mem::take(&mut *self.notes.readings.lock().expect("readings")));
    match step.action_taken() {
      | "Start" => {},
      | "Permit" => self.permit(),
      | "Load" => self.load(),
      | "Replay" => self.deliver_one(false),
      | "BreakReplay" => self.deliver_one(true),
      | "Recover" => {
        self.start_replay();
        self.journal.finish();
      },
      | "Signal" => self.kit.stop(&self.others.pop().expect("an actor that is watched")),
      | "Confirm" => self.journal.held.answer(Answer::Accept),
      | "Save" => self.snapshots.finish(),
      | "Restart" => self.restart(false),
      | "RestartRetaining" => self.restart(true),
      | "Read" => self.actor.tell(Command::Read),
      | "WriteOne" => self.actor.tell(Command::One),
      | "WriteBatch" => self.actor.tell(Command::Batch),
      | "WriteDropped" => self.actor.tell(Command::Dropped),
      | "WriteSplit" => self.actor.tell(Command::Split),
      | "WriteSnapshot" => self.actor.tell(Command::Snapshot),
      | "WriteRelease" => self.actor.tell(Command::Release),
      | "Hold" => self.actor.tell(Command::Hold),
      | "ThrowOne" => self.actor.tell(Command::ThrowOne),
      | "ThrowInBatch" => self.actor.tell(Command::ThrowInBatch),
      | action => panic!("unknown action {action}"),
    }
    self.settle();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Live> {
    let (journal, snapshots, notes) = (self.journal.clone(), self.snapshots.clone(), Arc::clone(&self.notes));
    let (system, actor) = (self.kit.system().classic().downgrade(), self.actor.to_classic().expect("a classic actor"));
    Ok(Live(Box::new(move || {
      let is_waiting = journal.held.is_waiting() || journal.is_replaying();
      let phase = match (is_waiting, notes.has_recovered.load(Ordering::Relaxed)) {
        | _ if system.is_actor_terminated(&actor) => Phase::Stopped,
        | _ if snapshots.is_loading() => Phase::Loading,
        | _ if snapshots.is_saving() => Phase::Saving,
        | (false, false) => Phase::AwaitingPermit,
        | (true, false) => Phase::Replaying,
        | (true, true) => Phase::Writing,
        | (false, true) => Phase::Handling,
      };
      Seen {
        phase,
        stored: stored(&journal),
        snapshot: snapshots.last(),
        delivered: notes.delivered.load(Ordering::Relaxed),
        readings: notes.readings.lock().expect("readings").clone(),
      }
    })))
  }
}

impl<const THREADS: bool> Driver for Numbered<THREADS> {
  type State = Live;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl<const THREADS: bool> ReplayDriver for Numbered<THREADS> {
  const PATIENCE: Option<Duration> = if THREADS { Some(PATIENCE) } else { None };
}

impl<const THREADS: bool> State<Numbered<THREADS>> for Live {
  fn from_driver(driver: &Numbered<THREADS>) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_sequence_number_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Numbered::<false>::new);
  replay_mbt(SPEC, &RUNS, Numbered::<true>::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_handlers_reject_other_sequence_numbers() {
  let mutants = [
    Mutant {
      name: "BugEventSeesTheOldNumber",
      run: "handlersTest",
      edits: &[("val first = s.stateSeqNr + 1", "val first = s.stateSeqNr")],
      violates: ("eventSeesItsNumber", "writeSnapshot"),
      diverges: r#"handlersTest step 2 WriteOne.readings: expected [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":0}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":0}}], got [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":0}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":1}}]"#,
    },
    Mutant {
      name: "BugBatchSharesTheLastNumber",
      run: "handlersTest",
      edits: &[("saw(OnEvent, first), saw(OnEvent, first + 1)", "saw(OnEvent, first + 1), saw(OnEvent, first + 1)")],
      violates: ("batchCountsUp", "writeBatch"),
      diverges: r#"handlersTest step 4 WriteBatch.readings: expected [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":1}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":3}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":3}}], got [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":1}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":2}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":3}}]"#,
    },
    Mutant {
      name: "BugRecoveryCompletedSeesTheSnapshot",
      run: "handlersTest",
      edits: &[("saw(OnRecoveryCompleted, s.stored)", "saw(OnRecoveryCompleted, s.snapshot)")],
      violates: ("settledHandlersSeeTheStoredNumber", "recover"),
      diverges: r#"handlersTest step 7 Recover.readings: expected [{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":1}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":2}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":3}},{"by":{"tag":"OnRecoveryCompleted"},"seqNr":{"tag":"Some","value":0}}], got [{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":1}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":2}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":3}},{"by":{"tag":"OnRecoveryCompleted"},"seqNr":{"tag":"Some","value":3}}]"#,
    },
    Mutant {
      name: "BugThrowTakesTheNumberBack",
      run: "throwTest",
      edits: &[("...s, current: s.stateSeqNr + count,\n", "...s, current: s.stateSeqNr,\n")],
      violates: ("throwKeepsTheNumber", "throwInBatch"),
      diverges: r#"throwTest step 3 Read.readings: expected [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":0}},{"by":{"tag":"ThenRun"},"seqNr":{"tag":"Some","value":0}}], got [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":1}},{"by":{"tag":"ThenRun"},"seqNr":{"tag":"Some","value":0}}]"#,
    },
    Mutant {
      name: "BugRecoverySnapshotSeesTheNumber",
      run: "recoverySnapshotTest",
      edits: &[("current: if (saves) 0 else s.stored", "current: s.stored")],
      violates: ("recoverySnapshotSeesNoNumber", "recover"),
      diverges: r#"recoverySnapshotTest step 6 Save.readings: expected [{"by":{"tag":"OnSnapshotCompleted"},"seqNr":{"tag":"Some","value":2}}], got [{"by":{"tag":"OnSnapshotCompleted"},"seqNr":{"tag":"Some","value":0}}]"#,
    },
    Mutant {
      name: "BugSignalBeforeTheReplaySeesZero",
      run: "signalTest",
      edits: &[("if (isBeforeTheReplay(s)) None else Some(s.current)", "Some(s.current)")],
      violates: ("onlyTheReplayMakesTheNumberReadable", "signal"),
      diverges: r#"signalTest step 1 Signal.readings: expected [{"by":{"tag":"OnSignal"},"seqNr":{"tag":"Some","value":0}}], got [{"by":{"tag":"OnSignal"},"seqNr":{"tag":"None"}}]"#,
    },
    Mutant {
      name: "BugDroppedEventMovesTheNumber",
      run: "adaptedReplayTest",
      edits: &[("if (adapted == Dropped) s.stateSeqNr else n", "n")],
      violates: ("droppedEventKeepsTheNumber", "replay"),
      diverges: r#"adaptedReplayTest step 13 Signal.readings: expected [{"by":{"tag":"OnSignal"},"seqNr":{"tag":"Some","value":2}}], got [{"by":{"tag":"OnSignal"},"seqNr":{"tag":"Some","value":1}}]"#,
    },
    Mutant {
      name: "BugBrokenEventKeepsTheNumber",
      run: "brokenReplayTest",
      edits: &[("saw(OnRecoveryFailed, n)]", "saw(OnRecoveryFailed, s.stateSeqNr)]")],
      violates: ("failedReplaySeesTheStoredEvent", "breakReplay"),
      diverges: r#"brokenReplayTest step 13 BreakReplay.readings: expected [{"by":{"tag":"OnRecoveryFailed"},"seqNr":{"tag":"Some","value":1}}], got [{"by":{"tag":"OnRecoveryFailed"},"seqNr":{"tag":"Some","value":3}}]"#,
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Numbered::<false>::new);
}
