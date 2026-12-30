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

//! Replays `persistence_unhandled_command_contract.qnt` on a persistent actor whose command handler
//! gives the messages that it does not handle to `CommandContext::unhandled`. A subscriber of the
//! event stream tells what each message left.

use std::{
  any,
  collections::HashMap,
  mem,
  sync::{
    atomic::{AtomicBool, AtomicI64, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    error::IllegalStateError,
    logging::{Debug as DebugEvent, Error as ErrorEvent, Info, LogEvent, Warning},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::{ActorError, DeathPactError},
    Actor, ActorContext, PoisonPill, Props, UnhandledMessage,
  },
  event::EventClass,
  message::Message,
  sync::Arc as KernelArc,
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  journal::{
    inmem::{InmemJournal, InmemJournalSettings},
    protocol::DeleteMessagesFailure,
  },
  snapshot::protocol::{
    delete_many::DeleteSnapshotsFailure, DeleteSnapshotFailure, SaveSnapshotFailure, SnapshotMetadata,
  },
};
use fraktor_persistence_port::snapshot::SnapshotSelection;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  manual_system::{HandClock, ManualBoundary},
  mbt_support_test::{
    assert_rejects_cached_mutants, assert_rejects_mutants, pick, replay_cached_runs, replay_mbt, run_mbt, Mutant, Walks,
  },
};

const SPEC: &str = "specs/interface/persistence_unhandled_command_contract.qnt";
const PERSISTENCE_ID: &str = "unhandled";
const CAUSE: &str = "storage unavailable";
/// The contract writes `Long.MaxValue` as this number.
const MAX_NUMBER: u64 = 9;
const NO_NUMBER: i64 = -1;

const fn sequence_nr(number: u64) -> u64 {
  if number == MAX_NUMBER {
    u64::MAX
  } else {
    number
  }
}

/// The type `Message` of the contract.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Kind {
  RecoveryCompleted,
  SaveSnapshotFailure,
  DeleteSnapshotFailure,
  DeleteSnapshotsFailure,
  DeleteMessagesFailure,
  Terminated,
  OtherMessage,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Report {
  Silent,
  SaveSnapshotWarning,
  DeleteSnapshotWarning,
  DeleteSnapshotsWarning,
  DeleteMessagesWarning,
  DeathPact,
  Published,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag", content = "value")]
enum Phase {
  Running,
  Stopped,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  phase: Phase,
  delivered: i64,
  reports: usize,
  report: Report,
  sequence_nr: i64,
}

/// A message that the persistence module does not know.
struct Other(u64);

/// Lets the persistent actor watch an actor. The contract does not count this message.
struct Watch(ActorRef);

fn metadata(number: u64) -> SnapshotMetadata {
  SnapshotMetadata { persistence_id: PERSISTENCE_ID.into(), sequence_nr: sequence_nr(number), timestamp_millis: 7 }
}

fn criteria(number: u64) -> SnapshotSelection {
  SnapshotSelection {
    min_sequence_nr: 0,
    max_sequence_nr: sequence_nr(number),
    min_timestamp_millis: 0,
    max_timestamp_millis: u64::MAX,
  }
}

/// The report and the number that belong to the whole text of each warning (`Eventsourced.scala:318-342`).
fn warnings() -> HashMap<String, (Report, u64)> {
  let cause = format!("{}: {CAUSE}", any::type_name::<IllegalStateError>());
  [0, 1, MAX_NUMBER]
    .into_iter()
    .flat_map(|number| {
      let (metadata, criteria, up_to) = (metadata(number), criteria(number), sequence_nr(number));
      [
        (
          format!("Failed to saveSnapshot given metadata [{metadata:?}] due to: [{cause}]"),
          (Report::SaveSnapshotWarning, number),
        ),
        (
          format!("Failed to deleteSnapshot given metadata [{metadata:?}] due to: [{cause}]"),
          (Report::DeleteSnapshotWarning, number),
        ),
        (
          format!("Failed to deleteSnapshots given criteria [{criteria:?}] due to: [{cause}]"),
          (Report::DeleteSnapshotsWarning, number),
        ),
        (
          format!(
            "Failed to deleteMessages toSequenceNr [{up_to}] for persistenceId [{PERSISTENCE_ID}] due to [{cause}]."
          ),
          (Report::DeleteMessagesWarning, number),
        ),
      ]
    })
    .collect()
}

/// What the persistent actor shows to the driver.
#[derive(Default)]
struct Stage {
  /// Whether the command handler handles the next message.
  handles: AtomicBool,
  delivered: AtomicI64,
  stopped: AtomicBool,
}

struct Subject(Arc<Stage>);

impl PersistentActorBehavior for Subject {
  fn persistence_id(&self) -> &str {
    PERSISTENCE_ID
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(Watch(target)) = message.downcast_ref::<Watch>() {
      ctx.actor_context_mut().watch(target).expect("the first watch of the target");
      return Ok(());
    }
    self.0.delivered.fetch_add(1, Ordering::SeqCst);
    if !self.0.handles.load(Ordering::SeqCst) {
      ctx.unhandled(message);
    }
    Ok(())
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

/// Handles nothing and keeps nothing.
struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

type Messages = Arc<Mutex<Vec<Message>>>;

struct Listener(Messages);

impl Actor for Listener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.0.lock().expect("the events").push(message);
    Ok(())
  }
}

struct World {
  system: ActorSystem,
  subject: ActorRef,
  commander: ActorRef,
  stage: Arc<Stage>,
  events: Messages,
  warnings: HashMap<String, (Report, u64)>,
  seen: Seen,
}

impl World {
  fn new() -> Self {
    let journal = PluginSettings::new(|_, _| Ok(InmemJournal::props(InmemJournalSettings::new())));
    let persistence = PersistenceSetup::new()
      .with_plugin(InmemJournal::PLUGIN_ID, journal)
      .with_default_journal(InmemJournal::PLUGIN_ID);
    let setup = ActorSystemSetup::empty()
      .with_setup(persistence)
      .with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("UnhandledCommand", Arc::new(ManualBoundary::new()), setup);
    let events = Messages::default();
    let kept = Arc::clone(&events);
    let listener = system.actor_of(Props::new(move || Listener(Arc::clone(&kept))));
    for class in [
      EventClass::of::<ErrorEvent>(),
      EventClass::of::<Warning>(),
      EventClass::of::<Info>(),
      EventClass::of::<DebugEvent>(),
      EventClass::of::<UnhandledMessage>(),
    ] {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class));
    }
    let commander = system.actor_of(Props::new(|| Idle));
    let stage = Arc::new(Stage::default());
    let shown = Arc::clone(&stage);
    let subject = system.actor_of(EventsourcedActor::props(move || Subject(Arc::clone(&shown))));
    system.run_until_idle();
    let seen = Seen { phase: Phase::Running, delivered: 0, reports: 0, report: Report::Silent, sequence_nr: NO_NUMBER };
    let mut world = Self { system, subject, commander, stage, events, warnings: warnings(), seen };
    world.look(None);
    world
  }

  fn tell<M: Send + Sync + 'static>(&self, message: M) {
    self.subject.tell(message, self.commander.clone());
  }

  /// Brings a message of `kind` to the persistent actor and notes everything that comes of it.
  fn receive(&mut self, kind: Kind, number: u64, handled: bool) {
    let cause = ActorError::from(IllegalStateError::new(CAUSE.into()));
    let watched = (kind == Kind::Terminated).then(|| self.system.actor_of(Props::new(|| Idle)));
    if let Some(target) = &watched {
      self.tell(Watch(target.clone()));
      self.system.run_until_idle();
    }
    self.stage.handles.store(handled, Ordering::SeqCst);
    match kind {
      | Kind::RecoveryCompleted => self.tell(RecoveryEvent::RecoveryCompleted),
      | Kind::SaveSnapshotFailure => self.tell(SaveSnapshotFailure { metadata: metadata(number), cause }),
      | Kind::DeleteSnapshotFailure => self.tell(DeleteSnapshotFailure { metadata: metadata(number), cause }),
      | Kind::DeleteSnapshotsFailure => self.tell(DeleteSnapshotsFailure { criteria: criteria(number), cause }),
      | Kind::DeleteMessagesFailure => {
        self.tell(DeleteMessagesFailure { cause, to_sequence_nr: sequence_nr(number) });
      },
      | Kind::Terminated => {
        let target = watched.as_ref().expect("the watched actor");
        target.tell(PoisonPill, target.no_sender());
      },
      | Kind::OtherMessage => self.tell(Other(number)),
    }
    self.system.run_until_idle();
    self.look(watched.as_ref());
  }

  /// Reads what the event stream got since the last look.
  fn look(&mut self, watched: Option<&ActorRef>) {
    let events = mem::take(&mut *self.events.lock().expect("the events"));
    let reports: Vec<_> = events.iter().filter_map(|event| self.report(event, watched)).collect();
    let (report, sequence_nr) = reports.first().copied().unwrap_or((Report::Silent, NO_NUMBER));
    let stopped = self.stage.stopped.load(Ordering::SeqCst);
    self.seen = Seen {
      phase: if stopped { Phase::Stopped } else { Phase::Running },
      delivered: self.stage.delivered.load(Ordering::SeqCst),
      reports: reports.len(),
      report,
      sequence_nr,
    };
  }

  /// What `event` reports of the persistent actor. `None` is a warning of another source, or the info of
  /// the listener of the dead letters on each `UnhandledMessage` (`DeadLetterListener.scala:147-160`).
  fn report(&self, event: &Message, watched: Option<&ActorRef>) -> Option<(Report, i64)> {
    if let Some(unhandled) = event.downcast_ref::<UnhandledMessage>() {
      assert_eq!(unhandled.sender(), &self.commander, "the sender of the message");
      assert_eq!(unhandled.recipient(), &self.subject, "the persistent actor");
      let number = unhandled.message().downcast_ref::<Other>().map(|other| other.0);
      return Some((Report::Published, number.map_or(NO_NUMBER, |number| i64::try_from(number).expect("a number"))));
    }
    let subject = self.subject.path().to_string();
    if let Some(warning) = event.downcast_ref::<Warning>() {
      let text = warning.message().expect("the text of a warning");
      return (warning.log_source() == subject).then(|| {
        let (report, number) = self.warnings.get(text).unwrap_or_else(|| panic!("an unknown warning: {text}"));
        (*report, i64::try_from(*number).expect("a number"))
      });
    }
    if let Some(error) = event.downcast_ref::<ErrorEvent>() {
      assert_eq!(error.log_source(), subject, "{:?}", error.message());
      let dead = error.with_cause_ref::<DeathPactError, _>(|pact| pact.dead().clone()).expect("a free cause");
      assert_eq!(dead.as_ref(), watched, "{:?}", error.message());
      return Some((Report::DeathPact, NO_NUMBER));
    }
    let text = event.downcast_ref::<Info>().and_then(Info::message).expect("no event of another class");
    assert!(text.contains(" was unhandled. "), "an unknown info: {text}");
    None
  }
}

#[derive(Default)]
struct UnhandledDriver {
  world: Option<World>,
}

impl ReplayDriver for UnhandledDriver {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "observed"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Init" => self.world = Some(World::new()),
      | "Receive" => {
        let world = self.world.as_mut().expect("a run starts with `Init`");
        world.receive(pick(step, "message"), pick(step, "sequenceNr"), pick(step, "handled"));
      },
      | "Rest" => {},
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.world.as_ref().expect("a run starts with `Init`").seen.clone())
  }
}

impl Driver for UnhandledDriver {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<UnhandledDriver> for Seen {
  fn from_driver(driver: &UnhandledDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

const RUNS: &[(&str, usize)] = &[
  ("recoveryCompletedIsMutedTest", 2),
  ("failedSaveIsWarnedTest", 3),
  ("failedSnapshotDeletionIsWarnedTest", 3),
  ("failedSnapshotRangeDeletionIsWarnedTest", 3),
  ("failedMessageDeletionIsWarnedTest", 2),
  ("handledFailureIsNotWarnedTest", 2),
  ("otherMessageIsPublishedTest", 3),
  ("terminatedStopsTheActorTest", 3),
];

const WALKS: Walks<'_> = Walks { edits: &[], step: "step", count: 40, steps: 10 };

/// Each walk also has its first state.
const STATES_OF_WALKS: usize = WALKS.count * (WALKS.steps + 1);

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugRecoveryCompletedIsPublished",
    run: "recoveryCompletedIsMutedTest",
    edits: &[("| RecoveryCompleted => s\n", "| RecoveryCompleted => reported(s, Published, sequenceNr)\n")],
    violates: ("recoveryCompletedIsMuted", "receive"),
    diverges: r#"recoveryCompletedIsMutedTest step 1 Receive.report: expected {"tag":"Published"}, got {"tag":"Silent"}"#,
  },
  Mutant {
    name: "BugFailedSaveIsPublished",
    run: "failedSaveIsWarnedTest",
    edits: &[("reported(s, SaveSnapshotWarning, sequenceNr)", "reported(s, Published, sequenceNr)")],
    violates: ("failedSavesAreWarned", "receive"),
    diverges: r#"failedSaveIsWarnedTest step 1 Receive.report: expected {"tag":"Published"}, got {"tag":"SaveSnapshotWarning"}"#,
  },
  Mutant {
    name: "BugFailedSnapshotDeletionIsPublished",
    run: "failedSnapshotDeletionIsWarnedTest",
    edits: &[("reported(s, DeleteSnapshotWarning, sequenceNr)", "reported(s, Published, sequenceNr)")],
    violates: ("failedSnapshotDeletionsAreWarned", "receive"),
    diverges: r#"failedSnapshotDeletionIsWarnedTest step 1 Receive.report: expected {"tag":"Published"}, got {"tag":"DeleteSnapshotWarning"}"#,
  },
  Mutant {
    name: "BugFailedSnapshotRangeDeletionIsPublished",
    run: "failedSnapshotRangeDeletionIsWarnedTest",
    edits: &[("reported(s, DeleteSnapshotsWarning, sequenceNr)", "reported(s, Published, sequenceNr)")],
    violates: ("failedSnapshotRangeDeletionsAreWarned", "receive"),
    diverges: r#"failedSnapshotRangeDeletionIsWarnedTest step 1 Receive.report: expected {"tag":"Published"}, got {"tag":"DeleteSnapshotsWarning"}"#,
  },
  Mutant {
    name: "BugFailedMessageDeletionIsPublished",
    run: "failedMessageDeletionIsWarnedTest",
    edits: &[("reported(s, DeleteMessagesWarning, sequenceNr)", "reported(s, Published, sequenceNr)")],
    violates: ("failedMessageDeletionsAreWarned", "receive"),
    diverges: r#"failedMessageDeletionIsWarnedTest step 1 Receive.report: expected {"tag":"Published"}, got {"tag":"DeleteMessagesWarning"}"#,
  },
  Mutant {
    name: "BugWarningNamesNoNumber",
    run: "failedMessageDeletionIsWarnedTest",
    edits: &[("reported(s, DeleteMessagesWarning, sequenceNr)", "reported(s, DeleteMessagesWarning, NO_NUMBER)")],
    violates: ("reportsNameTheirNumber", "receive"),
    diverges: "failedMessageDeletionIsWarnedTest step 1 Receive.sequenceNr: expected -1, got 9",
  },
  Mutant {
    name: "BugHandledFailureIsWarned",
    run: "handledFailureIsNotWarnedTest",
    edits: &[("if (handled) quiet else", "if (handled and message != DeleteMessagesFailure) quiet else")],
    violates: ("handledMessagesLeaveNoReport", "receive"),
    diverges: r#"handledFailureIsNotWarnedTest step 1 Receive.report: expected {"tag":"DeleteMessagesWarning"}, got {"tag":"Silent"}"#,
  },
  Mutant {
    name: "BugOtherMessageIsMuted",
    run: "otherMessageIsPublishedTest",
    edits: &[("| OtherMessage => reported(s, Published, sequenceNr)", "| OtherMessage => s")],
    violates: ("onlyOtherMessagesArePublished", "receive"),
    diverges: r#"otherMessageIsPublishedTest step 1 Receive.report: expected {"tag":"Silent"}, got {"tag":"Published"}"#,
  },
  Mutant {
    name: "BugTerminatedIsPublished",
    run: "terminatedStopsTheActorTest",
    edits: &[("| Terminated => died(s)", "| Terminated => reported(s, Published, NO_NUMBER)")],
    violates: ("onlyTerminatedStopsTheActor", "receive"),
    diverges: r#"terminatedStopsTheActorTest step 2 Receive.phase: expected {"tag":"Running"}, got {"tag":"Stopped"}"#,
  },
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_persistent_actor_reports_unhandled_commands_as_the_model_says() {
  replay_mbt(SPEC, RUNS, UnhandledDriver::default);
  assert_eq!(run_mbt(SPEC, &WALKS, UnhandledDriver::default()), Ok(STATES_OF_WALKS));
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn a_persistent_actor_rejects_each_broken_report() {
  assert_rejects_mutants(SPEC, MUTANTS, UnhandledDriver::default);
}

#[test]
fn a_persistent_actor_follows_the_cached_runs() {
  replay_cached_runs(SPEC, &[RUNS, &[(WALKS.step, STATES_OF_WALKS)]].concat(), UnhandledDriver::default);
}

#[test]
fn a_persistent_actor_rejects_each_cached_broken_report() {
  assert_rejects_cached_mutants(SPEC, MUTANTS, UnhandledDriver::default);
}
