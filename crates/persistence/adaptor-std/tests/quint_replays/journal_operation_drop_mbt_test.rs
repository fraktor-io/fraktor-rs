// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `journal_operation_drop_boundary.qnt` against the journal of the testkit, whose policy gets events
//! that panic as they are dropped (#3947).
//!
//! The journal reads the events back for the policy, so the operation holds their last references. Only
//! the events that the policy has seen panic. While another panic unwinds they count that instead of
//! ending the process, so that the replay can tell where the two sides differ.

use std::{
  cell::{RefCell, RefMut},
  collections::{BTreeMap, BTreeSet},
  sync::{Arc, Mutex, OnceLock},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor,
    ActorContext, Props,
  },
  executor::ShardBoundary,
  message::Message,
  serialization::{
    setup::{SerializationSetup, SerializerDetails},
    DeserializeContext, SerializableType, SerializationError, Serializer, SerializerId,
  },
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_persistence_testkit::kit::{
  JournalOperation, PersistenceTestKit, PersistenceTestKitPlugin, ProcessingPolicy, ProcessingResult, TestKitError,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{pick, replay_cached_entry, run_mbt, Walks};

const SPEC: &str = "../../persistence-testkit/bundle/specs/boundary/journal_operation_drop_boundary.qnt";

/// The events of one operation.
const EVENTS: usize = 2;

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "tag")]
enum Operation {
  WriteEvents,
  ReadEvents,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(tag = "tag")]
enum Verdict {
  Pass,
  Reject,
  Fail,
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd, Serialize)]
struct Request {
  operation: Operation,
  verdict: Verdict,
}

/// What the drops of the events and the persistent actors have shown so far. The fields have the names of
/// the model.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  gone: BTreeSet<Request>,
  cut_short: BTreeSet<Request>,
  handled: usize,
  rejected: usize,
  write_failures: usize,
  replayed: usize,
  recovery_failures: usize,
  others_run: bool,
}

#[derive(Default)]
struct Journal {
  dropped: BTreeMap<Request, usize>,
  /// The answers alone.
  seen: Seen,
  /// How many panics would have ended the process.
  met: usize,
  pongs: usize,
}

#[derive(Clone, Default)]
struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  fn answer(&self, body: impl FnOnce(&mut Seen)) {
    self.with(|journal| body(&mut journal.seen));
  }
}

/// An event whose drop panics once a policy has seen it.
struct Held {
  notes: Notes,
  seen_for: OnceLock<Request>,
}

impl Held {
  fn message(notes: &Notes) -> Message {
    Message::new(Self { notes: notes.clone(), seen_for: OnceLock::new() })
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    let Some(request) = self.seen_for.get() else { return };
    let meets = thread::panicking();
    self.notes.with(|journal| {
      *journal.dropped.entry(*request).or_default() += 1;
      journal.met += usize::from(meets);
    });
    assert!(meets, "the drop of an event of {request:?} panics (expected)");
  }
}

/// Its bytes hold nothing: each event that it reads back is a new one.
struct HeldSerializer(Notes);

impl Serializer for HeldSerializer {
  fn identifier(&self) -> SerializerId {
    SerializerId::new(3_947)
  }

  fn class_name(&self) -> &str {
    "example.HeldSerializer"
  }

  fn include_manifest(&self) -> bool {
    false
  }

  fn to_binary(&self, _: &Message) -> Result<Vec<u8>, SerializationError> {
    Ok(Vec::new())
  }

  fn deserialize_binary(
    &self,
    _: &[u8],
    _: Option<&SerializableType>,
    _: &mut DeserializeContext<'_>,
  ) -> Result<Message, SerializationError> {
    Ok(Held::message(&self.0))
  }
}

/// Decides `request`, which is the only one with events while this policy is set.
struct Decided(Request);

impl ProcessingPolicy<JournalOperation> for Decided {
  fn try_process(&self, _: &str, operation: &JournalOperation) -> ProcessingResult {
    let (kind, events) = match operation {
      | JournalOperation::WriteEvents(events) => (Operation::WriteEvents, events),
      | JournalOperation::ReadEvents(events) => (Operation::ReadEvents, events),
      | _ => return ProcessingResult::Success,
    };
    if events.is_empty() {
      return ProcessingResult::Success;
    }
    assert_eq!((kind, events.len()), (self.0.operation, EVENTS), "one operation has both events");
    for event in events.iter() {
      let held = event.downcast_ref::<Held>().expect("an event of the replay");
      held.seen_for.set(self.0).expect("a policy sees an event once");
    }
    let cause = TestKitError::custom("the policy refuses");
    match self.0.verdict {
      | Verdict::Pass => ProcessingResult::Success,
      | Verdict::Reject => ProcessingResult::Reject(cause),
      | Verdict::Fail => ProcessingResult::StorageFailure(cause),
    }
  }
}

struct Write;

/// Tells the answers of the journal. It writes on a command, and what it replays is there before it starts.
struct Asker {
  persistence_id: String,
  notes: Notes,
}

impl PersistentActorBehavior for Asker {
  fn persistence_id(&self) -> &str {
    &self.persistence_id
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    if matches!(event, RecoveryEvent::Event(_)) {
      self.notes.answer(|seen| seen.replayed += 1);
    }
    Ok(())
  }

  fn receive_command(&mut self, context: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    let events = [(); EVENTS].map(|()| Held::message(&self.notes));
    context.persist_all(events.into(), |asker, _, _| {
      asker.notes.answer(|seen| seen.handled += 1);
      Ok(())
    })
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: &ActorError, _: Option<&Message>) {
    self.notes.answer(|seen| seen.recovery_failures += 1);
  }

  fn on_persist_failure(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, _: u64) {
    self.notes.answer(|seen| seen.write_failures += 1);
  }

  fn on_persist_rejected(&mut self, _: &mut CommandContext<'_, '_, Self>, _: &ActorError, _: &Message, _: u64) {
    self.notes.answer(|seen| seen.rejected += 1);
  }
}

struct Ping;

struct Ponger(Notes);

impl Actor for Ponger {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    self.0.with(|journal| journal.pongs += 1);
    Ok(())
  }
}

/// Catches failures and has no threads, so that each step runs to its end on the thread of the replay.
struct ManualBoundary(ChannelBoundary);

impl ShardBoundary for ManualBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.0.monotonic_time()
  }

  fn close(&self) {
    self.0.close();
  }
}

struct Stage {
  system: ActorSystem,
  kit: PersistenceTestKit,
  ponger: ActorRef,
  notes: Notes,
}

impl Stage {
  fn new() -> Self {
    let notes = Notes::default();
    let its_notes = notes.clone();
    let serialization = SerializationSetup::new(move |cx| {
      let held = cx.types().register::<Held>("example.Held");
      vec![SerializerDetails::new("held", Arc::new(HeldSerializer(its_notes.clone())), vec![held])]
    });
    let setup =
      ActorSystemSetup::empty().with_setup(serialization).with_setup(PersistenceTestKitPlugin::persistence_setup());
    let boundary = Arc::new(ManualBoundary(ChannelBoundary::new()));
    let mut system = ActorSystem::with_setup("JournalOperationDrop", boundary, setup);
    let kit = PersistenceTestKit::new(&system).expect("the test kit");
    let its_notes = notes.clone();
    let ponger = system.actor_of(Props::new(move || Ponger(its_notes.clone())));
    Self { system, kit, ponger, notes }
  }

  /// Lets a new persistent actor write or replay both events, and the policy decide.
  fn ask(&mut self, request: Request) {
    let persistence_id = format!("{:?} {:?}", request.operation, request.verdict);
    if request.operation == Operation::ReadEvents {
      self.kit.persist_for_recovery(&persistence_id, [(); EVENTS].map(|()| Held::message(&self.notes)).into());
    }
    self.kit.with_policy(Arc::new(Decided(request)));
    let notes = self.notes.clone();
    let asker = self.system.actor_of(EventsourcedActor::props(move || Asker {
      persistence_id: persistence_id.clone(),
      notes: notes.clone(),
    }));
    self.system.run_until_idle();
    if request.operation == Operation::WriteEvents {
      asker.tell(Write, asker.no_sender());
      self.system.run_until_idle();
    }
    self.kit.reset_policy();
  }

  /// Whether another actor still answers, and no second panic would have ended all of them.
  fn others_run(&mut self) -> bool {
    let pongs = self.notes.with(|journal| journal.pongs);
    self.ponger.tell(Ping, self.ponger.no_sender());
    self.system.run_until_idle();
    self.notes.with(|journal| journal.pongs == pongs + 1 && journal.met == 0)
  }
}

impl Seen {
  fn of(mut stage: RefMut<'_, Stage>) -> Self {
    let others_run = stage.others_run();
    stage.notes.with(|journal| {
      let (gone, cut_short): (BTreeMap<_, _>, BTreeMap<_, _>) =
        journal.dropped.iter().partition(|(_, count)| **count == EVENTS);
      Self {
        gone: gone.into_keys().copied().collect(),
        cut_short: cut_short.into_keys().copied().collect(),
        others_run,
        ..journal.seen.clone()
      }
    })
  }
}

/// Gives the requests of the model to the journal of a testkit.
struct Storage(RefCell<Stage>);

impl Storage {
  fn new() -> Self {
    Self(RefCell::new(Stage::new()))
  }
}

impl ReplayDriver for Storage {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  /// A broken version makes the request of the sound one.
  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let stage = self.0.get_mut();
    match step.action_taken() {
      | "Init" => *stage = Stage::new(),
      | "Ask" => stage.ask(pick(step, "request")),
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Seen> {
    Ok(Seen::of(self.0.borrow_mut()))
  }
}

impl Driver for Storage {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Storage> for Seen {
  fn from_driver(driver: &Storage) -> QuintResult<Self> {
    driver.observe_state()
  }
}

const WALKS: usize = 30;

/// Every request, and one step of rest.
const STEPS: usize = 7;

/// Each broken version differs at the first request of its operation. The field depends on what the policy decides
/// there.
const BROKEN: [(&str, &[&str]); 6] = [
  ("mutantWriteCutsShortStep", &[r#"cutShort: expected [{"operation":{"tag":"WriteEvents"}"#]),
  ("mutantReadCutsShortStep", &[r#"cutShort: expected [{"operation":{"tag":"ReadEvents"}"#]),
  ("mutantWriteGivesNoAnswerStep", &["handled: expected ", "rejected: expected ", "writeFailures: expected "]),
  ("mutantReadGivesNoAnswerStep", &["replayed: expected ", "recoveryFailures: expected "]),
  ("mutantWriteAbortsStep", &["othersRun: expected false, got true"]),
  ("mutantReadAbortsStep", &["othersRun: expected false, got true"]),
];

fn follow(step: &str) -> Result<usize, String> {
  run_mbt(SPEC, &Walks { step, count: WALKS, steps: STEPS }, Storage::new())
}

fn follow_cached(step: &str) -> Result<usize, String> {
  replay_cached_entry("journal_operation_drop_boundary", step, Storage::new())
}

fn leaves_each_broken_version(follow: fn(&str) -> Result<usize, String>) {
  for (broken, fields) in BROKEN {
    let found = follow(broken).expect_err(broken);
    assert!(fields.iter().any(|field| found.contains(&format!(" Ask.{field}"))), "{broken} differs elsewhere: {found}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn testkit_journal_lets_the_events_of_each_operation_go() {
  assert_eq!(follow("step"), Ok(WALKS * (STEPS + 1)));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn testkit_journal_leaves_each_broken_version_where_it_differs() {
  leaves_each_broken_version(follow);
}

#[test]
fn testkit_journal_lets_events_go_like_the_cached_walks() {
  assert_eq!(follow_cached("step"), Ok(WALKS * (STEPS + 1)));
}

#[test]
fn testkit_journal_leaves_each_broken_cached_walk() {
  leaves_each_broken_version(follow_cached);
}
