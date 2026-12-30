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

//! What a persistent actor reports without a hook of its own: the errors of the default hooks
//! (`Eventsourced.scala:161-220`), the skipped snapshot (`Eventsourced.scala:735-740`), and the recovery
//! events that it does not handle (`Eventsourced.scala:315-343,654-663,697-711`).

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{Error, Info, LogEvent, Warning},
    UnhandledMessage,
  },
  event::EventClass,
};
use fraktor_persistence_kernel::{
  adapter::PersistentRepr,
  snapshot::protocol::{
    delete_many::DeleteSnapshotsFailure, DeleteSnapshotFailure, SaveSnapshotFailure, SelectedSnapshot, SnapshotMetadata,
  },
};

use super::*;

type Log = Arc<Mutex<Vec<String>>>;

const STORE: &str = "spec-snapshots";
const EVENT_TYPE: &str = "alloc::string::String";

/// Writes nothing, and says why.
#[derive(Clone, Copy, PartialEq)]
enum Refusal {
  None,
  Reject,
  Fail,
}

#[derive(Clone)]
struct RefusingJournal {
  stored: MemJournal,
  refusal: Arc<Mutex<Refusal>>,
}

impl JournalPort for RefusingJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    let refusal = *self.refusal.lock().expect("refusal");
    match refusal {
      | Refusal::None => self.stored.write_messages(batches),
      | Refusal::Reject => ready(Ok(batches.iter().map(|_| Err(JournalError::Rejected("too big".into()))).collect())),
      | Refusal::Fail => ready(Err(JournalError::IoFailure("disk is full".into()))),
    }
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.stored.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, callback)
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    self.stored.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    self.stored.delete_messages_to(persistence_id, to_sequence_nr)
  }
}

/// Has a snapshot at sequence number 2, or cannot load any.
#[derive(Clone, Copy)]
struct OneSnapshot {
  readable: bool,
}

impl SnapshotStorePort for OneSnapshot {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(if self.readable {
      Ok(Some(SnapshotRecord {
        persistence_id: persistence_id.into(),
        sequence_nr: 2,
        timestamp_millis: 7,
        payload: b"state".to_vec(),
        serializer_id: 20,
        manifest: String::new(),
      }))
    } else {
      Err(SnapshotError::IoFailure("damaged".into()))
    })
  }

  fn save_snapshot(&self, _: SnapshotRecord) -> Self::SaveFuture<'_> {
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

/// Notes the events that a persistent actor publishes.
struct Listener(Log);

impl Listener {
  fn describe(message: &Message) -> String {
    if let Some(error) = message.downcast_ref::<Error>() {
      return format!("error: {} ({})", error.message().unwrap_or_default(), error.cause_message().unwrap_or_default());
    }
    if let Some(warning) = message.downcast_ref::<Warning>() {
      return format!("warning: {}", warning.message().unwrap_or_default());
    }
    if let Some(info) = message.downcast_ref::<Info>() {
      return format!("info: {}", info.message().unwrap_or_default());
    }
    let unhandled = message.downcast_ref::<UnhandledMessage>().expect("an event of the listener").message();
    if let Some(RecoveryEvent::SnapshotOffer(SelectedSnapshot { metadata, snapshot })) =
      unhandled.downcast_ref::<RecoveryEvent>()
    {
      let state = snapshot.downcast_ref::<String>().expect("a state");
      return format!("unhandled: offer {} of {state}", metadata.sequence_nr);
    }
    if let Some(repr) = unhandled.downcast_ref::<KernelArc<PersistentRepr>>() {
      let event = repr.payload.downcast_ref::<String>().expect("an event");
      return format!("unhandled: {} of {} at {}", event, repr.persistence_id, repr.sequence_nr);
    }
    format!("unhandled: {}", unhandled.display_text())
  }
}

impl Actor for Listener {
  fn receive(&mut self, _: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let line = Self::describe(&message);
    // The listener of the dead letters logs each unhandled message once more.
    if !line.contains("dead letters encountered") {
      self.0.lock().expect("log").push(line);
    }
    Ok(())
  }
}

#[derive(Clone, Copy, PartialEq)]
enum Recovering {
  Handles,
  HandlesNothing,
  /// Fails on the event with this sequence number.
  FailsAt(u64),
}

/// Has no hook of its own.
struct PlainActor {
  snapshot_store: &'static str,
  recovering: Recovering,
  log: Log,
}

impl PersistentActorBehavior for PlainActor {
  fn persistence_id(&self) -> &str {
    "plain"
  }

  fn snapshot_plugin_id(&self) -> &str {
    self.snapshot_store
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    let number = ctx.last_sequence_nr();
    if self.recovering == Recovering::HandlesNothing {
      ctx.unhandled();
    }
    if matches!(event, RecoveryEvent::Event(_)) && self.recovering == Recovering::FailsAt(number) {
      return Err(ActorError::message("no such event"));
    }
    let name = match event {
      | RecoveryEvent::SnapshotOffer(_) => "offer",
      | RecoveryEvent::Event(_) => "event",
      | RecoveryEvent::RecoveryCompleted => "completed",
    };
    self.log.lock().expect("log").push(format!("{name}@{number}"));
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if !message.is::<String>() {
      ctx.unhandled(message);
      return Ok(());
    }
    ctx.persist(message, |actor, ctx, _| {
      actor.log.lock().expect("log").push(format!("stored@{}", ctx.last_sequence_nr()));
      Ok(())
    })
  }
}

struct Scene {
  system: ActorSystem,
  refusal: Arc<Mutex<Refusal>>,
  log: Log,
}

impl Scene {
  /// A system whose journal has three events of the actor.
  fn new(readable: bool, optional: bool) -> Self {
    let refusal = Arc::new(Mutex::new(Refusal::None));
    let journal = RefusingJournal { stored: MemJournal::default(), refusal: Arc::clone(&refusal) };
    let setup = PersistenceSetup::new()
      .with_plugin(
        JOURNAL,
        PluginSettings::new(move |_, _| {
          let journal = journal.clone();
          Ok(AsyncWriteJournal::props(move || journal.clone()))
        }),
      )
      .with_default_journal(JOURNAL)
      .with_plugin(
        STORE,
        PluginSettings::new(move |_, _| Ok(SnapshotStore::props(move || OneSnapshot { readable })))
          .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(optional)),
      );
    let setup =
      ActorSystemSetup::empty().with_setup(setup).with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
    let mut system = ActorSystem::with_setup("DefaultReports", Arc::new(ManualBoundary(ChannelBoundary::new())), setup);
    let seed = system.actor_of(EventsourcedActor::props(|| PlainActor {
      snapshot_store: "",
      recovering: Recovering::Handles,
      log: Log::default(),
    }));
    for event in ["a", "b", "c"] {
      seed.tell(event.to_owned(), seed.no_sender());
    }
    system.run_until_idle();

    let log = Log::default();
    let listener = {
      let log = Arc::clone(&log);
      system.actor_of(Props::new(move || Listener(Arc::clone(&log))))
    };
    for class in [
      EventClass::of::<Error>(),
      EventClass::of::<Warning>(),
      EventClass::of::<Info>(),
      EventClass::of::<UnhandledMessage>(),
    ] {
      assert!(system.event_stream().subscribe(Some(listener.clone()), class));
    }
    Self { system, refusal, log }
  }

  fn start(&mut self, snapshot_store: &'static str, recovering: Recovering) -> ActorRef {
    let log = Arc::clone(&self.log);
    let actor = self.system.actor_of(EventsourcedActor::props(move || PlainActor {
      snapshot_store,
      recovering,
      log: Arc::clone(&log),
    }));
    self.system.run_until_idle();
    actor
  }

  fn taken(&self) -> Vec<String> {
    self.log.lock().expect("log").drain(..).collect()
  }
}

/// `Eventsourced.scala:693-711`: an offer that is not handled leaves the last sequence number alone, so the replay
/// starts from the first event. The event stream gets the offer, and each event as its `PersistentRepr`
/// (`Eventsourced.scala:688,777`, `Actor.scala:547-552,658-662`), but not `RecoveryCompleted`
/// (`Eventsourced.scala:317`).
#[test]
fn a_recovery_event_that_is_not_handled_is_published_and_skips_no_event() {
  let mut scene = Scene::new(true, false);
  scene.start(STORE, Recovering::Handles);
  assert_eq!(scene.taken(), ["offer@2", "event@3", "completed@3"]);

  scene.start(STORE, Recovering::HandlesNothing);
  let mut seen = scene.taken();
  let called: Vec<_> = seen.extract_if(.., |line| !line.starts_with("unhandled")).collect();
  assert_eq!(called, ["offer@2", "event@1", "event@2", "event@3", "completed@3"]);
  assert_eq!(
    seen,
    [
      "unhandled: offer 2 of state",
      "unhandled: a of plain at 1",
      "unhandled: b of plain at 2",
      "unhandled: c of plain at 3"
    ]
  );
}

/// `Eventsourced.scala:161-179`
#[test]
fn the_default_hook_logs_a_failed_recovery() {
  let mut scene = Scene::new(false, false);
  for failing in 1..=3 {
    scene.start("", Recovering::FailsAt(failing));
    let error = format!(
      "error: Exception in receiveRecover when replaying event type [{EVENT_TYPE}] with sequence number [{failing}] for \
       persistenceId [plain]. (no such event)"
    );
    let mut expected: Vec<_> = (1..failing).map(|number| format!("event@{number}")).collect();
    expected.push(error);
    assert_eq!(scene.taken(), expected);
  }

  scene.start(STORE, Recovering::Handles);
  let seen = scene.taken();
  let start =
    "error: Persistence failure when replaying events for persistenceId [plain]. Last known sequence number [0] (";
  assert!(seen.len() == 1 && seen[0].starts_with(start) && seen[0].contains("damaged"), "{seen:?}");
}

/// `Eventsourced.scala:194-220,892-908`
#[test]
fn the_default_hooks_log_a_rejected_and_a_failed_write() {
  let mut scene = Scene::new(false, false);
  let actor = scene.start("", Recovering::Handles);
  scene.taken();

  *scene.refusal.lock().expect("refusal") = Refusal::Reject;
  let rejected = "journal write rejected: too big";
  for number in 4..=6 {
    actor.tell("d".to_owned(), actor.no_sender());
    scene.system.run_until_idle();
    let error = format!(
      "error: Rejected to persist event type [{EVENT_TYPE}] with sequence number [{number}] for persistenceId [plain] \
       due to [{rejected}]. ({rejected})"
    );
    assert_eq!(scene.taken(), [error]);
  }

  *scene.refusal.lock().expect("refusal") = Refusal::None;
  actor.tell("e".to_owned(), actor.no_sender());
  scene.system.run_until_idle();
  assert_eq!(scene.taken(), ["stored@7"], "the actor goes on after a rejected write");

  *scene.refusal.lock().expect("refusal") = Refusal::Fail;
  actor.tell("f".to_owned(), actor.no_sender());
  scene.system.run_until_idle();
  let error = format!(
    "error: Failed to persist event type [{EVENT_TYPE}] with sequence number [8] for persistenceId [plain]. (journal \
     I/O failure: disk is full)"
  );
  assert_eq!(scene.taken(), [error]);
}

/// `Eventsourced.scala:735-740`
#[test]
fn a_skipped_snapshot_is_an_info_in_the_log() {
  let mut scene = Scene::new(false, true);
  scene.start(STORE, Recovering::Handles);
  let mut seen = scene.taken();
  // The event stream delivers the info in a turn of its own.
  let logged: Vec<_> = seen.extract_if(.., |line| line.starts_with("info")).collect();
  let info =
    "info: Snapshot load error for persistenceId [plain]. Replaying all events since snapshot-is-optional=true";
  assert_eq!(logged, [info]);
  assert_eq!(seen, ["event@1", "event@2", "event@3", "completed@3"]);
}

/// `Eventsourced.scala:315-343`: command-side `unhandled` warns on snapshot and delete failures,
/// mutes `RecoveryCompleted`, and forwards any other message to `ActorContext::unhandled`.
#[test]
fn unhandled_command_failures_warn_mute_recovery_completed_and_forward_others() {
  let mut scene = Scene::new(true, false);
  let actor = scene.start(STORE, Recovering::Handles);
  scene.taken();

  for sequence_nr in [0_u64, 1, 7, u64::MAX] {
    let cause = ActorError::message(format!("storage unavailable at {sequence_nr}"));
    let metadata = SnapshotMetadata { persistence_id: "plain".into(), sequence_nr, timestamp_millis: 7 };
    let criteria = SnapshotSelection {
      min_sequence_nr: 0,
      max_sequence_nr: sequence_nr,
      min_timestamp_millis: 0,
      max_timestamp_millis: u64::MAX,
    };

    actor.tell(RecoveryEvent::RecoveryCompleted, actor.no_sender());
    actor.tell(SaveSnapshotFailure { metadata: metadata.clone(), cause: cause.clone() }, actor.no_sender());
    actor.tell(DeleteSnapshotFailure { metadata, cause: cause.clone() }, actor.no_sender());
    actor.tell(DeleteSnapshotsFailure { criteria, cause: cause.clone() }, actor.no_sender());
    actor.tell(DeleteMessagesFailure { cause, to_sequence_nr: sequence_nr }, actor.no_sender());
    actor.tell(sequence_nr, actor.no_sender());
    scene.system.run_until_idle();

    let seen = scene.taken();
    let expected_cause = format!("storage unavailable at {sequence_nr}");
    let expected_delete =
      format!("warning: Failed to deleteMessages toSequenceNr [{sequence_nr}] for persistenceId [plain] due to [");
    assert_eq!(seen.len(), 5, "{seen:?}");
    assert!(seen[0].starts_with("warning: Failed to saveSnapshot given metadata ["), "{seen:?}");
    assert!(seen[0].contains(&expected_cause), "{seen:?}");
    assert!(seen[1].starts_with("warning: Failed to deleteSnapshot given metadata ["), "{seen:?}");
    assert!(seen[1].contains(&expected_cause), "{seen:?}");
    assert!(seen[2].starts_with("warning: Failed to deleteSnapshots given criteria ["), "{seen:?}");
    assert!(seen[2].contains(&expected_cause), "{seen:?}");
    assert!(seen[3].starts_with(&expected_delete), "{seen:?}");
    assert!(seen[3].contains(&expected_cause), "{seen:?}");
    assert_eq!(seen[4], format!("unhandled: {sequence_nr}"));
  }
}
