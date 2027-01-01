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

//! What a persistent actor deletes and saves from `receive_recover` (#3695). The methods belong to the actor in
//! Pekko, and none of them looks at a running recovery (`Eventsourced.scala:536-544`, `Snapshotter.scala:51-75`).

use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;
use fraktor_persistence_kernel::{
  journal::ReplayFilterSettings,
  replay::ReplayFilterMode,
  snapshot::protocol::{delete_many::DeleteSnapshotsSuccess, DeleteSnapshotSuccess, SaveSnapshotSuccess},
};

use super::*;

const STORE: &str = "recording-store";

type Log = Arc<Mutex<Vec<String>>>;
type Ask = fn(&RecoveryContext<'_, '_, AskingActor>);

fn note(log: &Log, line: impl Into<String>) {
  log.lock().expect("log").push(line.into());
}

fn taken(log: &Log) -> Vec<String> {
  log.lock().expect("log").drain(..).collect()
}

/// Notes each read and each deletion that reaches the journal.
#[derive(Clone, Default)]
struct WatchedJournal {
  stored: MemJournal,
  log: Log,
}

impl JournalPort for WatchedJournal {
  type DeleteFuture<'a> = Ready<Result<(), JournalError>>;
  type HighestSeqNrFuture<'a> = Ready<Result<u64, JournalError>>;
  type ReplayFuture<'a> = Ready<Result<(), JournalError>>;
  type WriteFuture<'a> = Ready<WriteResult>;

  fn write_messages(&self, batches: Vec<JournalWriteBatch>) -> Self::WriteFuture<'_> {
    self.stored.write_messages(batches)
  }

  fn replay_messages<'a>(
    &'a self,
    persistence_id: &'a str,
    from_sequence_nr: u64,
    to_sequence_nr: u64,
    max: u64,
    callback: RecoveryCallback,
  ) -> Self::ReplayFuture<'a> {
    note(&self.log, format!("read {from_sequence_nr}"));
    self.stored.replay_messages(persistence_id, from_sequence_nr, to_sequence_nr, max, callback)
  }

  fn read_highest_sequence_nr(&self, persistence_id: &str, from_sequence_nr: u64) -> Self::HighestSeqNrFuture<'_> {
    self.stored.read_highest_sequence_nr(persistence_id, from_sequence_nr)
  }

  fn delete_messages_to(&self, persistence_id: &str, to_sequence_nr: u64) -> Self::DeleteFuture<'_> {
    note(&self.log, format!("delete {to_sequence_nr}"));
    self.stored.delete_messages_to(persistence_id, to_sequence_nr)
  }
}

/// Accepts every request and notes it.
#[derive(Clone, Default)]
struct RecordingStore(Log);

impl SnapshotStorePort for RecordingStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Ready<Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    note(&self.0, format!("save {} {}", snapshot.persistence_id, snapshot.sequence_nr));
    ready(Ok(()))
  }

  fn delete_snapshot<'a>(&'a self, id: &'a str, sequence_nr: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    note(&self.0, format!("delete {id} {sequence_nr}"));
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    let SnapshotSelection { min_sequence_nr, max_sequence_nr, min_timestamp_millis, max_timestamp_millis } = criteria;
    note(
      &self.0,
      format!("delete {id} {min_sequence_nr}..{max_sequence_nr} at {min_timestamp_millis}..{max_timestamp_millis}"),
    );
    ready(Ok(()))
  }
}

/// Where in the recovery the actor asks.
#[derive(Clone, Copy, PartialEq)]
enum Place {
  Event(u64),
  Completed,
}

struct AskingActor {
  place: Place,
  ask: Ask,
  log: Log,
}

impl PersistentActorBehavior for AskingActor {
  fn persistence_id(&self) -> &str {
    "asking"
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    let place = match event {
      | RecoveryEvent::Event(_) => Place::Event(ctx.last_sequence_nr()),
      | _ => Place::Completed,
    };
    assert_eq!(ctx.recovery_running(), place != Place::Completed);
    note(
      &self.log,
      match place {
        | Place::Event(number) => format!("event {number}"),
        | Place::Completed => "completed".to_owned(),
      },
    );
    if place == self.place {
      (self.ask)(ctx);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    assert!(ctx.recovery_finished(), "a reply waits for the end of the recovery");
    let line = if let Some(done) = message.downcast_ref::<DeleteMessagesSuccess>() {
      format!("deleted {}", done.to_sequence_nr)
    } else if let Some(refused) = message.downcast_ref::<DeleteMessagesFailure>() {
      format!("refused {}: {}", refused.to_sequence_nr, refused.cause)
    } else if let Some(saved) = message.downcast_ref::<SaveSnapshotSuccess>() {
      format!("saved {}", saved.metadata.sequence_nr)
    } else if let Some(deleted) = message.downcast_ref::<DeleteSnapshotSuccess>() {
      format!("snapshot {} deleted", deleted.metadata.sequence_nr)
    } else {
      let deleted = message.downcast_ref::<DeleteSnapshotsSuccess>().expect("a reply to a request of the actor");
      format!("snapshots to {} deleted", deleted.criteria.max_sequence_nr)
    };
    note(&self.log, line);
    Ok(())
  }
}

/// What a recovery over `stored` events did: the requests that reached the journal and the store, and what the
/// actor noted.
struct Recovered {
  journal: Vec<String>,
  store: Vec<String>,
  actor: Vec<String>,
}

/// Recovers the actor. The journal reads one event at a time, and only after the actor has asked for it, so what the
/// actor asks at an event is answered before the next one is read.
fn recover(stored: u64, place: Place, ask: Ask) -> Recovered {
  let journal = WatchedJournal::default();
  {
    let mut system = build_system(journal.stored.clone());
    let writer = system.actor_of(EventsourcedActor::props(|| SpecActor {
      pid: "asking".into(),
      log: Arc::default(),
      dest: None,
      overflow: InternalStashOverflowStrategy::ThrowOverflowException,
    }));
    for number in 1..=stored {
      writer.tell(SpecMsg::Persist(format!("e{number}")), writer.no_sender());
    }
    system.run_until_idle();
  }

  let (log, store) = (Log::default(), RecordingStore::default());
  let (port, snapshots) = (journal.clone(), store.clone());
  let persistence = PersistenceSetup::new()
    .with_plugin(
      JOURNAL,
      PluginSettings::new(move |_, _| {
        let port = port.clone();
        Ok(AsyncWriteJournal::props(move || port.clone()))
      })
      .with_journal(
        JournalSettings::new()
          .with_replay_batch_size(1)
          .with_replay_filter(ReplayFilterSettings::new().with_mode(ReplayFilterMode::Off)),
      ),
    )
    .with_default_journal(JOURNAL)
    .with_plugin(
      STORE,
      PluginSettings::new(move |_, _| {
        let snapshots = snapshots.clone();
        Ok(SnapshotStore::props(move || snapshots.clone()))
      })
      .with_snapshot_store(SnapshotStoreSettings::new()),
    )
    .with_default_snapshot_store(STORE);
  let setup =
    ActorSystemSetup::empty().with_setup(persistence).with_setup(ClockSetup::new(KernelArc::new(HandClock::default())));
  let boundary = Arc::new(ManualBoundary(ChannelBoundary::new()));
  let mut system = ActorSystem::with_setup("RecoveryOperations", boundary, setup);
  let kept = Arc::clone(&log);
  system.actor_of(EventsourcedActor::props(move || AskingActor { place, ask, log: Arc::clone(&kept) }));
  system.run_until_idle();
  Recovered { journal: taken(&journal.log), store: taken(&store.0), actor: taken(&log) }
}

fn events(stored: u64) -> Vec<String> {
  (1..=stored).map(|number| format!("event {number}")).chain(["completed".to_owned()]).collect()
}

fn refused(to: u64, last: u64) -> String {
  format!("refused {to}: toSequenceNr [{to}] must be less than or equal to lastSequenceNr [{last}]")
}

/// `Eventsourced.scala:788-796`: `RecoveryCompleted` comes after the actor has taken over the highest number.
#[test]
fn recovery_completed_may_delete_up_to_the_highest_number() {
  for stored in 0..5 {
    let recovered = recover(stored, Place::Completed, |ctx| {
      ctx.delete_messages(ctx.last_sequence_nr());
      ctx.delete_messages(ctx.last_sequence_nr() + 1);
      ctx.delete_messages(u64::MAX);
    });
    let deletions: Vec<_> = recovered.journal.into_iter().filter(|line| line.starts_with("delete")).collect();
    assert_eq!(deletions, [format!("delete {stored}"), format!("delete {}", u64::MAX)]);
    let replies = [refused(stored + 1, stored), format!("deleted {stored}"), format!("deleted {}", u64::MAX)];
    assert_eq!(recovered.actor, [events(stored), replies.to_vec()].concat());
  }
}

/// `Eventsourced.scala:773-777`: the number of a replayed event is the last one while the actor handles it, although
/// the journal has more. The replies wait in the internal stash (`Eventsourced.scala:822-823,834-843`).
#[test]
fn a_replayed_event_may_delete_up_to_its_own_number() {
  for (stored, at) in (1..5).flat_map(|stored| (1..=stored).map(move |at| (stored, at))) {
    let recovered = recover(stored, Place::Event(at), |ctx| {
      ctx.delete_messages(ctx.last_sequence_nr());
      ctx.delete_messages(ctx.last_sequence_nr() + 1);
    });
    let mut requests: Vec<_> = (1..=stored).map(|number| format!("read {number}")).collect();
    // The deletion is over before the journal reads the next event, so its reply meets a running recovery.
    requests.insert(usize::try_from(at).expect("a small number"), format!("delete {at}"));
    assert_eq!(recovered.journal, requests, "event {at} of {stored}");
    let replies = [refused(at + 1, at), format!("deleted {at}")];
    assert_eq!(recovered.actor, [events(stored), replies.to_vec()].concat(), "event {at} of {stored}");
  }
}

/// `Snapshotter.scala:51-75` with the `snapshotSequenceNr` of `Eventsourced.scala:140`, at every place of a recovery.
#[test]
fn a_recovery_may_save_and_delete_snapshots() {
  for stored in 1..4 {
    for place in (1..=stored).map(Place::Event).chain([Place::Completed]) {
      let recovered = recover(stored, place, |ctx| {
        ctx.save_snapshot(Message::new("state".to_owned()));
        ctx.delete_snapshot(7);
        ctx.delete_snapshots(SnapshotSelectionCriteria::new(5, 40, 2, 30));
      });
      let at = if let Place::Event(number) = place { number } else { stored };
      assert_eq!(
        recovered.store,
        [format!("save asking {at}"), "delete asking 7".to_owned(), "delete asking 2..5 at 30..40".to_owned()]
      );
      let replies = [format!("saved {at}"), "snapshot 7 deleted".to_owned(), "snapshots to 5 deleted".to_owned()];
      assert_eq!(recovered.actor, [events(stored), replies.to_vec()].concat());
    }
  }
}
