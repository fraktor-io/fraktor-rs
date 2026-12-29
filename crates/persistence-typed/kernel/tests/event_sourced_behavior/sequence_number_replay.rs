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
  future::{poll_fn, ready, Future, Ready},
  marker::PhantomData,
  mem,
  pin::Pin,
  sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
  },
  task::{Poll, Waker},
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef as ClassicActorRef, setup::ActorSystemSetup};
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
use fraktor_persistence_typed_domain::event_sourcing::RetentionCriteria;
use fraktor_persistence_typed_kernel::{
  behavior::{Effect, EventSourcedBehavior},
  signal::{EffectorSignal, EventSourcedSignal},
  EventSourcedEffectorConfig,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  effector::{persistence_setup, run_until_idle, test_kit_with_setup, Answer, Event, HeldJournal, IdAdapter, TestKit},
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
};

const SPEC: &str = "specs/interface/event_sourced_behavior_sequence_number_contract.qnt";
const RUNS: [(&str, usize); 7] = [
  ("handlersTest", 10),
  ("unstashTest", 9),
  ("snapshotTest", 11),
  ("throwTest", 12),
  ("recoverySnapshotTest", 8),
  ("signalTest", 11),
  ("snapshotSignalTest", 14),
];
const HELD_SNAPSHOT_STORE: &str = "held-snapshots";
/// The event handler refuses this event.
const REFUSED: u64 = 0;
/// No run gives more signals to one actor.
const MAX_SIGNALS: usize = 5;
const PLAIN: u64 = 1;
/// `snapshot_when` asks for a snapshot after this event.
const SNAPSHOT: u64 = 2;

type Subject = EventSourcedBehavior<Command, Event, String>;

#[derive(Clone, Copy)]
enum Command {
  Read,
  One,
  Batch,
  Snapshot,
  Hold,
  Release,
  ThrowOne,
  ThrowInBatch,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Phase {
  AwaitingPermit,
  Loading,
  Replaying,
  Handling,
  Writing,
  Saving,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Handler {
  OnCommand,
  OnEvent,
  ThenRun,
  OnRecoveryCompleted,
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
#[derive(Debug, Deserialize, PartialEq, Serialize)]
struct Seen {
  phase: Phase,
  stored: u64,
  snapshot: u64,
  readings: Vec<Reading>,
}

/// What the handlers of the actors share.
#[derive(Default)]
struct Notes {
  readings: Mutex<Vec<Reading>>,
  has_recovered: AtomicBool,
  /// Whether the held command may run.
  is_releasing: AtomicBool,
}

impl Notes {
  fn read(&self, by: Handler, seq_nr: impl Into<Option<u64>>) {
    let seq_nr = seq_nr.into().map_or(SeqNr::None, SeqNr::Some);
    self.readings.lock().expect("readings").push(Reading { by, seq_nr });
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
  let config =
    EventSourcedEffectorConfig::new_with_sequence_number("sequence-number", String::new, on_event, IdAdapter);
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

struct Numbered {
  kit: TestKit,
  journal: HeldJournal,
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

impl Numbered {
  fn new() -> Self {
    let (journal, snapshots) = (HeldJournal::default(), HeldSnapshots::default());
    let store = snapshots.clone();
    let plugin = PluginSettings::new(move |_, _| {
      let store = store.clone();
      Ok(SnapshotStore::props(move || store.clone()))
    });
    let persistence = persistence_setup(&journal)
      .with_max_concurrent_recoveries(1)
      .with_plugin(HELD_SNAPSHOT_STORE, plugin)
      .with_default_snapshot_store(HELD_SNAPSHOT_STORE);
    let kit = test_kit_with_setup("SequenceNumber", ActorSystemSetup::empty().with_setup(persistence));
    let holder = kit.spawn(Behaviors::receive_message(|RecoveryPermitGranted| Behaviors::same()));
    let holder = holder.to_classic().expect("a classic actor");
    permitter(&kit).tell(RequestRecoveryPermit, holder.clone());
    run_until_idle(&kit);
    let (notes, others) = (Arc::default(), spawn_others(&kit));
    let actor = kit.spawn(subject(&notes, &others, false));
    run_until_idle(&kit);
    Self { kit, journal, snapshots, notes, others, actor, holder, has_permit: false }
  }

  fn permit(&mut self) {
    self.has_permit = true;
    permitter(&self.kit).tell(ReturnRecoveryPermit, self.holder.clone());
    run_until_idle(&self.kit);
  }

  /// Gives the actor what it still waits for before the replay of its events.
  fn load(&mut self) {
    if !self.has_permit {
      self.permit();
    }
    if self.snapshots.is_loading() {
      self.snapshots.finish_load();
      run_until_idle(&self.kit);
    }
  }

  fn restart(&mut self, retains: bool) {
    self.kit.stop(&self.actor);
    run_until_idle(&self.kit);
    permitter(&self.kit).tell(RequestRecoveryPermit, self.holder.clone());
    run_until_idle(&self.kit);
    self.has_permit = false;
    self.notes = Arc::default();
    self.others = spawn_others(&self.kit);
    self.actor = self.kit.spawn(subject(&self.notes, &self.others, retains));
  }
}

impl ItfReplayDriver for Numbered {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    drop(mem::take(&mut *self.notes.readings.lock().expect("readings")));
    match step.action_taken() {
      | "Start" => {},
      | "Permit" => self.permit(),
      | "Load" => self.load(),
      | "Recover" => {
        self.load();
        self.journal.answer(Answer::Accept);
      },
      | "Signal" => self.kit.stop(&self.others.pop().expect("an actor that is watched")),
      | "Confirm" => self.journal.answer(Answer::Accept),
      | "Save" => self.snapshots.finish(),
      | "Restart" => self.restart(false),
      | "RestartRetaining" => self.restart(true),
      | "Read" => self.actor.tell(Command::Read),
      | "WriteOne" => self.actor.tell(Command::One),
      | "WriteBatch" => self.actor.tell(Command::Batch),
      | "WriteSnapshot" => self.actor.tell(Command::Snapshot),
      | "WriteRelease" => self.actor.tell(Command::Release),
      | "Hold" => self.actor.tell(Command::Hold),
      | "ThrowOne" => self.actor.tell(Command::ThrowOne),
      | "ThrowInBatch" => self.actor.tell(Command::ThrowInBatch),
      | action => panic!("unknown action {action}"),
    }
    run_until_idle(&self.kit);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Seen> {
    let phase = if self.snapshots.is_loading() {
      Phase::Loading
    } else if self.snapshots.is_saving() {
      Phase::Saving
    } else {
      match (self.journal.is_waiting(), self.notes.has_recovered.load(Ordering::Relaxed)) {
        | (false, false) => Phase::AwaitingPermit,
        | (true, false) => Phase::Replaying,
        | (true, true) => Phase::Writing,
        | (false, true) => Phase::Handling,
      }
    };
    Ok(Seen {
      phase,
      stored: self.journal.rows().last().map_or(0, |row| row.sequence_nr),
      snapshot: self.snapshots.last(),
      readings: self.notes.readings.lock().expect("readings").clone(),
    })
  }
}

impl Driver for Numbered {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Numbered {}

impl State<Numbered> for Seen {
  fn from_driver(driver: &Numbered) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_sequence_number_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Numbered::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_handlers_reject_other_sequence_numbers() {
  let mutants = [
    Mutant {
      name: "BugEventSeesTheOldNumber",
      run: "handlersTest",
      edits: &[("readings.append(saw(OnEvent, n))", "readings.append(saw(OnEvent, n - 1))")],
      violates: ("eventSeesItsNumber", "writeOne"),
      diverges: r#"handlersTest step 2 WriteOne.readings: expected [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":0}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":0}}], got [{"by":{"tag":"OnCommand"},"seqNr":{"tag":"Some","value":0}},{"by":{"tag":"OnEvent"},"seqNr":{"tag":"Some","value":1}}]"#,
    },
    Mutant {
      name: "BugBatchSharesTheLastNumber",
      run: "handlersTest",
      edits: &[("readings.append(saw(OnEvent, n))", "readings.append(saw(OnEvent, last))")],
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
      violates: ("throwKeepsTheNumber", "throwOne"),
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
  ];
  assert_rejects_mutants(SPEC, &mutants, Numbered::new);
}
