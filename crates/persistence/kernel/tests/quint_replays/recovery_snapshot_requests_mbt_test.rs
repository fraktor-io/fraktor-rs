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

//! Replays `persistence_recovery_snapshot_requests_contract.qnt` on a persistent actor that asks its snapshot
//! store for something at every event of its recovery (#3695). The driver leads the replay of the journal event
//! by event, and the store keeps each request open until the driver answers it.

use std::{
  collections::VecDeque,
  future::{ready, Future, Ready},
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
  },
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::{AsyncWriteJournal, JournalSettings, ReplayFilterSettings},
  replay::ReplayFilterMode,
  snapshot::{
    protocol::{delete_many::DeleteSnapshotsSuccess, DeleteSnapshotSuccess, SaveSnapshotSuccess},
    SnapshotStore,
  },
};
use fraktor_persistence_port::{
  journal::{JournalError, JournalPort, JournalRecord, JournalWriteBatch, RecoveryCallback, WriteResult},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  led_replay::{LedReplay, ReplayLead},
  manual_system::{HandClock, ManualBoundary},
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/persistence_recovery_snapshot_requests_contract.qnt";
const PERSISTENCE_ID: &str = "recovering";
const JOURNAL: &str = "led-journal";
const STORE: &str = "held-store";
const EVENTS: u64 = 2;

/// The type `Ask` of the contract.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag", content = "value")]
enum Ask {
  Nothing,
  SaveNow,
  DeleteOne(u64),
  DeleteMany(u64),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Request {
  SaveAt(u64),
  DeleteAt(u64),
  DeleteUpTo(u64),
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Mode {
  Recovering,
  ProcessingCommands,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observed {
  mode: Mode,
  last_sequence_nr: u64,
  requests: Vec<Request>,
  replies: Vec<Request>,
}

fn nothing_seen() -> Observed {
  Observed { mode: Mode::Recovering, last_sequence_nr: 0, requests: Vec::new(), replies: Vec::new() }
}

/// What the actor and the store show to the driver, and what the driver gives to them.
struct Stage {
  seen: Observed,
  /// What the next recovery event asks for.
  ask: Option<Ask>,
  open: VecDeque<Arc<Mutex<Held>>>,
}

type Shared = Arc<Mutex<Stage>>;

/// A request that the store has not answered, and the waker of the one that waits for it.
#[derive(Default)]
struct Held {
  accepted: bool,
  waker: Option<Waker>,
}

struct HeldCall(Arc<Mutex<Held>>);

impl Future for HeldCall {
  type Output = Result<(), SnapshotError>;

  fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
    let mut held = self.0.lock().expect("held request");
    if held.accepted {
      return Poll::Ready(Ok(()));
    }
    held.waker = Some(context.waker().clone());
    Poll::Pending
  }
}

/// Has no snapshot for the recovery, and holds every other request.
#[derive(Clone)]
struct HeldStore(Shared);

impl HeldStore {
  fn hold(&self, request: Request) -> HeldCall {
    let held = Arc::default();
    let mut stage = self.0.lock().expect("stage");
    stage.seen.requests.push(request);
    stage.open.push_back(Arc::clone(&held));
    HeldCall(held)
  }
}

impl SnapshotStorePort for HeldStore {
  type DeleteFuture<'a> = HeldCall;
  type DeleteManyFuture<'a> = HeldCall;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = HeldCall;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    assert_eq!(&*snapshot.persistence_id, PERSISTENCE_ID);
    self.hold(Request::SaveAt(snapshot.sequence_nr))
  }

  fn delete_snapshot<'a>(&'a self, id: &'a str, sequence_nr: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    assert_eq!(id, PERSISTENCE_ID);
    self.hold(Request::DeleteAt(sequence_nr))
  }

  fn delete_snapshots<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    assert_eq!(id, PERSISTENCE_ID);
    self.hold(Request::DeleteUpTo(upper_bound(criteria)))
  }
}

/// The number of the criteria, whose other bounds the actor leaves open.
fn upper_bound(criteria: SnapshotSelection) -> u64 {
  let SnapshotSelection { min_sequence_nr, max_sequence_nr, min_timestamp_millis, max_timestamp_millis } = criteria;
  assert_eq!((min_sequence_nr, min_timestamp_millis, max_timestamp_millis), (0, 0, u64::MAX));
  max_sequence_nr
}

/// Has the events of the contract, and hands them over as the driver says.
#[derive(Clone, Default)]
struct LedJournal(ReplayLead);

impl JournalPort for LedJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = LedReplay;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, _: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    panic!("the actor persists nothing")
  }

  fn replay_messages<'a>(
    &'a self,
    _: &'a str,
    from: u64,
    to: u64,
    _: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    LedReplay::new((from..=to.min(EVENTS)).map(event).collect(), callback, Some(self.0.clone()))
  }

  fn read_highest_sequence_nr(&self, _: &str, _: u64) -> Self::HighestSeqNrFuture<'_> {
    ready(Ok(EVENTS))
  }

  fn delete_messages_to(&self, _: &str, _: u64) -> Self::DeleteFuture<'_> {
    panic!("the actor deletes no event")
  }
}

fn event(sequence_nr: u64) -> JournalRecord {
  JournalRecord {
    persistence_id: PERSISTENCE_ID.into(),
    sequence_nr,
    payload: Vec::new(),
    serializer_id: 0,
    manifest: Default::default(),
    adapter_manifest: Default::default(),
    writer_uuid: Default::default(),
    timestamp_millis: 0,
    tags: Vec::new(),
    deleted: false,
  }
}

struct AskingActor(Shared);

impl PersistentActorBehavior for AskingActor {
  fn persistence_id(&self) -> &str {
    PERSISTENCE_ID
  }

  fn receive_recover(&mut self, ctx: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    let ask = {
      let mut stage = self.0.lock().expect("stage");
      stage.seen.mode = if ctx.recovery_running() { Mode::Recovering } else { Mode::ProcessingCommands };
      stage.seen.last_sequence_nr = ctx.last_sequence_nr();
      stage.ask.take().expect("a recovery event that the driver leads")
    };
    match ask {
      | Ask::Nothing => {},
      | Ask::SaveNow => ctx.save_snapshot(Message::new("state".to_owned())),
      | Ask::DeleteOne(number) => ctx.delete_snapshot(number),
      | Ask::DeleteMany(number) => ctx.delete_snapshots(SnapshotSelectionCriteria::new(number, u64::MAX, 0, 0)),
    }
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    let reply = if let Some(saved) = message.downcast_ref::<SaveSnapshotSuccess>() {
      Request::SaveAt(saved.metadata.sequence_nr)
    } else if let Some(deleted) = message.downcast_ref::<DeleteSnapshotSuccess>() {
      Request::DeleteAt(deleted.metadata.sequence_nr)
    } else {
      let deleted = message.downcast_ref::<DeleteSnapshotsSuccess>().expect("a reply of the snapshot store");
      Request::DeleteUpTo(upper_bound(deleted.criteria))
    };
    self.0.lock().expect("stage").seen.replies.push(reply);
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  lead: ReplayLead,
  stage: Shared,
}

impl World {
  fn new() -> Self {
    let stage = Arc::new(Mutex::new(Stage { seen: nothing_seen(), ask: None, open: VecDeque::new() }));
    let lead = ReplayLead::default();
    let (journal, store) = (LedJournal(lead.clone()), HeldStore(Arc::clone(&stage)));
    let persistence = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let journal = journal.clone();
          Ok(AsyncWriteJournal::props(move || journal.clone()))
        })
        // The filter keeps the events until the replay ends (`ReplayFilter.scala:84-88,167-172`).
        .with_journal(
          JournalSettings::new().with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off)),
        ),
      )
      .with_default_journal(JOURNAL)
      .with_plugin(
        STORE,
        PluginSettings::new(move |_, _| {
          let store = store.clone();
          Ok(SnapshotStore::props(move || store.clone()))
        }),
      )
      .with_default_snapshot_store(STORE);
    let setup = ActorSystemSetup::empty()
      .with_setup(persistence)
      .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("RecoverySnapshotRequests", Arc::new(ManualBoundary::new()), setup);
    let shown = Arc::clone(&stage);
    system.actor_of(EventsourcedActor::props(move || AskingActor(Arc::clone(&shown))));
    system.run_until_idle();
    Self { system, lead, stage }
  }

  /// Lets the journal go on with `step`, at which `receive_recover` asks for `ask`.
  fn lead(&mut self, ask: Ask, step: impl FnOnce(&ReplayLead)) {
    self.stage.lock().expect("stage").ask = Some(ask);
    step(&self.lead);
    self.system.run_until_idle();
    assert!(self.stage.lock().expect("stage").ask.is_none(), "receive_recover asks for {ask:?}");
  }

  /// Lets the store accept its oldest request.
  fn answer(&mut self) {
    let oldest = self.stage.lock().expect("stage").open.pop_front().expect("an open request");
    let waker = {
      let mut held = oldest.lock().expect("held request");
      held.accepted = true;
      held.waker.take()
    };
    waker.expect("the store waits for the answer").wake();
    self.system.run_until_idle();
  }
}

#[derive(Default)]
struct RequestsDriver {
  world: Option<World>,
}

impl RequestsDriver {
  fn world(&mut self) -> &mut World {
    self.world.as_mut().expect("initialized")
  }
}

impl ReplayDriver for RequestsDriver {
  type State = Observed;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(World::new()),
      | "ReplayEvent" => self.world().lead(pick(step, "ask"), ReplayLead::hand_over_one),
      | "EndReplay" => self.world().lead(pick(step, "ask"), ReplayLead::end),
      | "Answer" => self.world().answer(),
      | "Rest" => self.world().system.run_until_idle(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().map_or_else(nothing_seen, |world| world.stage.lock().expect("stage").seen.clone()))
  }
}

impl Driver for RequestsDriver {
  type State = Observed;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<RequestsDriver> for Observed {
  fn from_driver(driver: &RequestsDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_recovering_actor_asks_its_snapshot_store_as_the_model_says() {
  let runs = [
    ("saveWhileReplayingTest", 5),
    ("deleteOneWhileReplayingTest", 5),
    ("deleteManyWhileReplayingTest", 5),
    ("saveAtRecoveryCompletedTest", 4),
    ("deleteOneAtRecoveryCompletedTest", 3),
    ("deleteManyAtRecoveryCompletedTest", 3),
    ("lateRepliesFollowTheStashedOneTest", 8),
  ];
  replay_mbt(SPEC, &runs, RequestsDriver::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_recovering_actor_rejects_each_broken_snapshot_request() {
  let mutants = [
    Mutant {
      name: "BugSaveTakesTheHighestNumber",
      run: "saveWhileReplayingTest",
      edits: &[("[SaveAt(last)]", "[SaveAt(EVENTS)]")],
      violates: ("snapshotsAreNotAhead", "replayEvent"),
      diverges: "saveWhileReplayingTest step 1 ReplayEvent.requests: expected [{\"tag\":\"SaveAt\",\"value\":2}], got [{\"tag\":\"SaveAt\",\"value\":1}]",
    },
    Mutant {
      name: "BugDeleteOneStopsAtTheLastNumber",
      run: "deleteOneWhileReplayingTest",
      edits: &[("[DeleteAt(n)]", "[DeleteAt(if (n <= last) n else last)]")],
      violates: ("storeGetsWhatWasAsked", "replayEvent"),
      diverges: "deleteOneWhileReplayingTest step 1 ReplayEvent.requests: expected [{\"tag\":\"DeleteAt\",\"value\":1}], got [{\"tag\":\"DeleteAt\",\"value\":3}]",
    },
    Mutant {
      name: "BugDeleteManyStopsAtTheLastNumber",
      run: "deleteManyWhileReplayingTest",
      edits: &[("[DeleteUpTo(n)]", "[DeleteUpTo(if (n <= last) n else last)]")],
      violates: ("storeGetsWhatWasAsked", "replayEvent"),
      diverges: "deleteManyWhileReplayingTest step 1 ReplayEvent.requests: expected [{\"tag\":\"DeleteUpTo\",\"value\":1}], got [{\"tag\":\"DeleteUpTo\",\"value\":3}]",
    },
    Mutant {
      name: "BugSaveReplyOvertakesTheRecovery",
      run: "saveWhileReplayingTest",
      edits: &[(
        "if (s.observed.mode == Recovering) {",
        "if (s.observed.mode == Recovering and (match reply { | SaveAt(_) => false | _ => true })) {",
      )],
      violates: ("noReplyDuringTheRecovery", "answer"),
      diverges: "saveWhileReplayingTest step 2 Answer.replies: expected [{\"tag\":\"SaveAt\",\"value\":1}], got []",
    },
    Mutant {
      name: "BugDeleteOneReplyOvertakesTheRecovery",
      run: "deleteOneWhileReplayingTest",
      edits: &[(
        "if (s.observed.mode == Recovering) {",
        "if (s.observed.mode == Recovering and (match reply { | DeleteAt(_) => false | _ => true })) {",
      )],
      violates: ("noReplyDuringTheRecovery", "answer"),
      diverges: "deleteOneWhileReplayingTest step 2 Answer.replies: expected [{\"tag\":\"DeleteAt\",\"value\":3}], got []",
    },
    Mutant {
      name: "BugDeleteManyReplyOvertakesTheRecovery",
      run: "deleteManyWhileReplayingTest",
      edits: &[(
        "if (s.observed.mode == Recovering) {",
        "if (s.observed.mode == Recovering and (match reply { | DeleteUpTo(_) => false | _ => true })) {",
      )],
      violates: ("noReplyDuringTheRecovery", "answer"),
      diverges: "deleteManyWhileReplayingTest step 2 Answer.replies: expected [{\"tag\":\"DeleteUpTo\",\"value\":3}], got []",
    },
    Mutant {
      name: "BugRecoveryCompletedSavesAtTheReplayedNumber",
      run: "saveAtRecoveryCompletedTest",
      edits: &[("asking(s, ask, EVENTS)", "asking(s, ask, s.observed.lastSequenceNr)")],
      violates: ("recoveredActorKnowsTheHighestNumber", "endReplay"),
      diverges: "saveAtRecoveryCompletedTest step 2 EndReplay.lastSequenceNr: expected 1, got 2",
    },
    Mutant {
      name: "BugRecoveryForgetsTheStashedReplies",
      run: "lateRepliesFollowTheStashedOneTest",
      edits: &[("replies: s.observed.replies.concat(s.stash) }", "replies: s.observed.replies }")],
      violates: ("everyReplyArrivesInOrder", "endReplay"),
      diverges: "lateRepliesFollowTheStashedOneTest step 4 EndReplay.replies: expected [], got [{\"tag\":\"SaveAt\",\"value\":1}]",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, RequestsDriver::default);
}
