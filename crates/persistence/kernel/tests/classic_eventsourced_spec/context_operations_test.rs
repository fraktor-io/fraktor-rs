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

//! The operations of `CommandContext` and `RecoveryContext`, and the hooks of
//! `PersistentActorBehavior`, that the Quint replay does not reach, on a real actor.

use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::snapshot::protocol::{
  delete_many::DeleteSnapshotsFailure, DeleteSnapshotFailure, SaveSnapshotFailure,
};

use super::*;

type Log = Arc<Mutex<Vec<String>>>;

struct WriteAll {
  stashing: Vec<String>,
  passing: Vec<String>,
}

struct AskSnapshots {
  delete: u64,
  delete_to: u64,
}

struct OperationsActor {
  log: Log,
  destination: ActorPath,
  recovery: Recovery,
}

impl OperationsActor {
  fn note(&self, entry: impl Into<String>) {
    self.log.lock().expect("log").push(entry.into());
  }

  #[expect(clippy::unnecessary_wraps, reason = "persist and defer take a handler that returns a Result")]
  fn handled(&mut self, _: &mut CommandContext<'_, '_, Self>, event: Message) -> Result<(), ActorError> {
    self.note(text(&event));
    Ok(())
  }

  fn replayed(&mut self, ctx: &mut RecoveryContext<'_, '_, Self>, event: &str) {
    assert!(ctx.recovery_running() && !ctx.recovery_finished());
    assert_eq!(ctx.self_ref().path(), ctx.actor_context().self_ref().path());
    let refused = [
      ctx.persist(message("no"), Self::handled).is_err(),
      ctx.persist_async(message("no"), Self::handled).is_err(),
      ctx.defer(self, message("no"), Self::handled).is_err(),
      ctx.defer_async(self, message("no"), Self::handled).is_err(),
    ];
    assert_eq!(refused, [true; 4], "no write during the replay (Eventsourced.scala:404-407)");
    ctx.deliver(self.destination.clone(), |id| Message::new(format!("{id}:{event}"))).expect("deliver");
    if ctx.last_sequence_nr() == 2 {
      assert!(ctx.confirm_delivery(1));
      assert!(!ctx.confirm_delivery(1));
      let kept = ctx.get_delivery_snapshot().expect("a delivery state");
      assert!(ctx.confirm_delivery(2));
      assert_eq!(ctx.number_of_unconfirmed(), 0);
      ctx.set_delivery_snapshot(kept);
    }
    self.note(format!("{event}@{} open={}", ctx.last_sequence_nr(), ctx.number_of_unconfirmed()));
  }
}

fn message(text: &str) -> Message {
  Message::new(text.to_owned())
}

fn text(message: &Message) -> String {
  message.downcast_ref::<String>().expect("a text").clone()
}

impl PersistentActorBehavior for OperationsActor {
  fn persistence_id(&self) -> &str {
    "operations"
  }

  fn recovery(&self) -> Recovery {
    self.recovery
  }

  fn at_least_once_delivery_config(&self, defaults: AtLeastOnceDeliveryConfig) -> Option<AtLeastOnceDeliveryConfig> {
    Some(defaults)
  }

  fn pre_start(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.note("pre_start");
    Ok(())
  }

  fn on_replay_success(&mut self, ctx: &mut CommandContext<'_, '_, Self>) {
    self.note(format!("replay_success@{}", ctx.last_sequence_nr()));
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) => self.replayed(ctx, &text(&repr.payload)),
      | RecoveryEvent::RecoveryCompleted => {
        assert!(!ctx.recovery_running() && ctx.recovery_finished());
        self.note(format!("completed@{}", ctx.last_sequence_nr()));
        if ctx.last_sequence_nr() == 0 {
          ctx.persist(message("persist"), Self::handled)?;
          ctx.persist_async(message("persist_async"), Self::handled)?;
          ctx.defer(self, message("defer"), Self::handled)?;
          ctx.defer_async(self, message("defer_async"), Self::handled)?;
        }
      },
      | RecoveryEvent::SnapshotOffer(_) => self.note("offer"),
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, command: Message) -> Result<(), ActorError> {
    if let Some(failure) = command.downcast_ref::<SaveSnapshotFailure>() {
      self.note(format!("save refused@{}", failure.metadata.sequence_nr));
    } else if let Some(failure) = command.downcast_ref::<DeleteSnapshotFailure>() {
      self.note(format!("delete refused@{}", failure.metadata.sequence_nr));
    } else if let Some(failure) = command.downcast_ref::<DeleteSnapshotsFailure>() {
      self.note(format!("delete many refused@{}", failure.criteria.max_sequence_nr));
    } else if let Some(WriteAll { stashing, passing }) = command.downcast_ref::<WriteAll>() {
      assert!(!ctx.recovery_running() && ctx.recovery_finished());
      ctx.persist_all(stashing.iter().map(|event| message(event)).collect(), Self::handled)?;
      ctx.persist_all_async(passing.iter().map(|event| message(event)).collect(), Self::handled)?;
    } else if let Some(AskSnapshots { delete, delete_to }) = command.downcast_ref::<AskSnapshots>() {
      ctx.save_snapshot(message("state"));
      ctx.delete_snapshot(*delete);
      ctx.delete_snapshots(SnapshotSelectionCriteria::new(*delete_to, u64::MAX, 0, 0));
    } else {
      match text(&command).as_str() {
        | "who" => {
          assert_eq!(ctx.self_ref().path(), ctx.actor_context().self_ref().path());
          let log = Arc::clone(&self.log);
          let child = ctx.actor_context_mut().actor_of(Props::new(move || Recorder(Arc::clone(&log))), "child");
          child?.tell("child".to_owned(), ctx.self_ref());
          ctx.sender().tell("answer".to_owned(), ctx.self_ref());
        },
        | other => self.note(other),
      }
    }
    Ok(())
  }
}

fn taken(log: &Log) -> Vec<String> {
  log.lock().expect("log").drain(..).collect()
}

/// Every pair of batch sizes from none to three events.
#[test]
fn classic_context_operations_write_recover_and_answer() {
  for (first, second) in (0..4).flat_map(|first| (0..4).map(move |second| (first, second))) {
    let journal = MemJournal::default();
    let mut system = build_system(journal.clone());
    let (log, received) = (Log::default(), Log::default());
    let destination = {
      let received = Arc::clone(&received);
      system.actor_of(Props::new(move || Recorder(Arc::clone(&received))))
    };
    let props = |recovery: Recovery| {
      let (log, destination) = (Arc::clone(&log), destination.path());
      EventsourcedActor::props(move || OperationsActor {
        log: Arc::clone(&log),
        destination: destination.clone(),
        recovery,
      })
    };

    let actor = system.actor_of(props(Recovery::Default));
    system.run_until_idle();
    let started = ["pre_start", "replay_success@0", "completed@0", "persist", "persist_async", "defer", "defer_async"];
    assert_eq!(taken(&log), started);

    let stashing: Vec<String> = (0..first).map(|n| format!("a{n}")).collect();
    let passing: Vec<String> = (0..second).map(|n| format!("b{n}")).collect();
    let written = [stashing.clone(), passing.clone()].concat();
    actor.tell(WriteAll { stashing, passing }, actor.no_sender());
    system.run_until_idle();
    assert_eq!(taken(&log), written);
    {
      let store = journal.0.lock().expect("journal");
      let rows = &store["operations"];
      assert_eq!(rows.len(), 2 + written.len());
      for row in &rows[1..] {
        assert!(Arc::ptr_eq(&row.persistence_id, &rows[0].persistence_id));
        assert!(Arc::ptr_eq(&row.writer_uuid, &rows[0].writer_uuid));
      }
    }

    actor.tell("who".to_owned(), destination.clone());
    system.run_until_idle();
    assert_eq!((taken(&log), taken(&received)), (vec!["child".to_owned()], vec!["answer".to_owned()]));

    // The system has no snapshot store, so each request comes back as its failure.
    let highest = 2 + first + second;
    actor.tell(AskSnapshots { delete: first, delete_to: second }, actor.no_sender());
    system.run_until_idle();
    let refused =
      [format!("save refused@{highest}"), format!("delete refused@{first}"), format!("delete many refused@{second}")];
    assert_eq!(taken(&log), refused);

    // A second actor replays every event. It confirms the first delivery and sends the others.
    system.actor_of(props(Recovery::Default));
    system.run_until_idle();
    let mut replayed = vec!["pre_start".to_owned(), "persist@1 open=1".to_owned(), "persist_async@2 open=1".to_owned()];
    replayed.extend(written.iter().zip(3..).map(|(event, number)| format!("{event}@{number} open={}", number - 1)));
    replayed.extend([format!("replay_success@{highest}"), format!("completed@{highest}")]);
    assert_eq!(taken(&log), replayed);
    let mut sent = vec!["2:persist_async".to_owned()];
    sent.extend(written.iter().zip(3..).map(|(event, id)| format!("{id}:{event}")));
    assert_eq!(taken(&received), sent);

    // Without a replay the hook runs before the actor takes over the highest number of the journal
    // (`Eventsourced.scala:788-796`).
    system.actor_of(props(Recovery::None));
    system.run_until_idle();
    let skipped = ["pre_start".to_owned(), "replay_success@0".to_owned(), format!("completed@{highest}")];
    assert_eq!(taken(&log), skipped);
  }
}

/// Fails every write once `broken` is set, as a store that is gone does.
#[derive(Clone, Default)]
pub(super) struct BreakingJournal {
  inner: MemJournal,
  pub(super) broken: Arc<AtomicBool>,
}

impl JournalPort for BreakingJournal {
  type WriteFuture<'a> = Ready<WriteResult>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    if self.broken.load(Ordering::SeqCst) {
      return ready(Err(JournalError::IoFailure("gone".into())));
    }
    self.inner.write_messages(batches)
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    self.inner.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, callback)
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    self.inner.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    self.inner.delete_messages_to(persistence_id, to_sequence_nr)
  }
}

struct FailingActor {
  log: Log,
  unreadable: String,
}

impl PersistentActorBehavior for FailingActor {
  fn persistence_id(&self) -> &str {
    "failing"
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(repr) if text(&repr.payload) == self.unreadable => {
        Err(IllegalStateError::new("unreadable".to_owned()).into())
      },
      | _ => Ok(()),
    }
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, command: Message) -> Result<(), ActorError> {
    ctx.persist(command, |this, _, event| {
      this.log.lock().expect("log").push(format!("stored {}", text(&event)));
      Ok(())
    })
  }

  fn on_persist_failure(
    &mut self,
    _: &mut CommandContext<'_, '_, Self>,
    _: &ActorError,
    event: &Message,
    sequence_nr: u64,
  ) {
    self.log.lock().expect("log").push(format!("write failed {}@{sequence_nr}", text(event)));
  }

  fn on_recovery_failure(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: &ActorError, event: Option<&Message>) {
    self.log.lock().expect("log").push(format!("recovery failed {:?}", event.map(text)));
  }

  fn post_stop(&mut self, _: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.log.lock().expect("log").push("post_stop".to_owned());
    Ok(())
  }
}

/// `Eventsourced.scala:161-179,194-201`: the hook runs with the event, then the actor stops,
/// whichever event it is.
#[test]
fn classic_failure_hooks_run_before_the_actor_stops() {
  for (stored, unreadable) in (1..5).flat_map(|stored| (1..=stored).map(move |unreadable| (stored, unreadable))) {
    let journal = BreakingJournal::default();
    let mut system = build_system(journal.clone());
    let log = Log::default();
    let start = |system: &mut ActorSystem| {
      let log = Arc::clone(&log);
      system.actor_of(EventsourcedActor::props(move || FailingActor {
        log: Arc::clone(&log),
        unreadable: format!("e{unreadable}"),
      }))
    };

    let writer = start(&mut system);
    for number in 1..=stored {
      writer.tell(format!("e{number}"), writer.no_sender());
    }
    system.run_until_idle();
    let expected: Vec<String> = (1..=stored).map(|number| format!("stored e{number}")).collect();
    assert_eq!(taken(&log), expected);

    journal.broken.store(true, Ordering::SeqCst);
    writer.tell("lost".to_owned(), writer.no_sender());
    system.run_until_idle();
    assert_eq!(taken(&log), [format!("write failed lost@{}", stored + 1), "post_stop".to_owned()]);

    start(&mut system);
    system.run_until_idle();
    assert_eq!(taken(&log), [format!("recovery failed Some(\"e{unreadable}\")"), "post_stop".to_owned()]);
  }
}

struct NamedPlugins {
  journal: &'static str,
  snapshot_store: &'static str,
  log: Log,
}

impl PersistentActorBehavior for NamedPlugins {
  fn persistence_id(&self) -> &str {
    "named"
  }

  fn journal_plugin_id(&self) -> &str {
    self.journal
  }

  fn snapshot_plugin_id(&self) -> &str {
    self.snapshot_store
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    self.log.lock().expect("log").push("completed".to_owned());
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

#[test]
fn classic_plugin_ids_choose_the_plugins() {
  for (journal, snapshot_store, recovers) in [(JOURNAL, "", true), ("missing", "", false), (JOURNAL, "missing", false)]
  {
    let mut system = build_system(MemJournal::default());
    let log = Log::default();
    let kept = Arc::clone(&log);
    system.actor_of(EventsourcedActor::props(move || NamedPlugins { journal, snapshot_store, log: Arc::clone(&kept) }));
    system.run_until_idle();
    let expected: &[&str] = if recovers { &["completed"] } else { &[] };
    assert_eq!(taken(&log), expected, "journal {journal:?}, snapshot store {snapshot_store:?}");
  }
}
