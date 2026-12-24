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

//! Port of `SnapshotFailureRobustnessSpec.scala` over the file snapshot store and the Tokio supervisor.

use std::{
  env,
  fs::{create_dir_all, read_dir, remove_dir_all, write},
  future::Future,
  path::PathBuf,
  pin::Pin,
  process,
  sync::{Arc, Mutex},
};

use fraktor_persistence::TokioPersistenceBundle;
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_adaptor_tokio::{
  supervisor::{TokioPersistenceRequest, TokioPersistenceResponse, TokioTaskSupervisor},
  TokioPluginRegistry,
};
use fraktor_persistence_domain::effector::EffectorPhase;
use fraktor_persistence_kernel::lifecycle::{
  PersistenceCommand, PersistenceConfig, PersistenceOutcome, PersistentActor,
};
use fraktor_persistence_port::{
  journal::{JournalRecord, WriterUuid},
  snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort},
  PersistencePluginId,
};
use fraktor_persistence_testkit::memory::InMemoryJournal;

const PID: &str = "robustness";

type Operation<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;
type Outcomes = Vec<PersistenceOutcome<String>>;

struct TempDir(PathBuf);

impl TempDir {
  fn new(name: &str) -> Self {
    let path = env::temp_dir().join(format!("fraktor-snapshot-robustness-{}-{name}", process::id()));
    create_dir_all(&path).expect("create temp dir");
    Self(path)
  }
}

impl Drop for TempDir {
  fn drop(&mut self) {
    remove_dir_all(&self.0).ok();
  }
}

/// `FailingLocalSnapshotStore` and `DeleteFailingLocalSnapshotStore` of the Pekko specification.
struct FailingStore {
  files: LocalSnapshotStore,
  /// Whether a deletion reports a failure, although it deletes the snapshot.
  deletions_fail: bool,
}

impl FailingStore {
  /// Replaces the content of the stored snapshot, although the save succeeds.
  fn damage(&self, sequence_nr: u64) {
    let part = format!("_{sequence_nr:020}_");
    let files = read_dir(self.files.root_dir()).expect("list the store").map(|entry| entry.expect("a file").path());
    let mut damaged = files.filter(|path| path.to_str().is_some_and(|path| path.contains(&part)));
    write(damaged.next().expect("the saved snapshot"), "b0rkb0rk").expect("damage the snapshot");
  }

  fn end_deletion(&self, deleted: Result<(), SnapshotError>) -> Result<(), SnapshotError> {
    deleted.expect("the files are deleted");
    if self.deletions_fail {
      return Err(SnapshotError::IoFailure("Failed to delete snapshot for some reason!".into()));
    }
    Ok(())
  }
}

impl SnapshotStorePort for FailingStore {
  type DeleteFuture<'a> = Operation<'a, Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Operation<'a, Result<(), SnapshotError>>;
  type LoadFuture<'a> = Operation<'a, Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Operation<'a, Result<(), SnapshotError>>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    Box::pin(self.files.load_snapshot(persistence_id, criteria))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(async move {
      let sequence_nr = snapshot.sequence_nr;
      let is_damaged = snapshot.payload == b"kablama" || snapshot.payload == b"boom";
      self.files.save_snapshot(snapshot).await?;
      if is_damaged {
        self.damage(sequence_nr);
      }
      Ok(())
    })
  }

  fn delete_snapshot<'a>(&'a self, id: &'a str, sequence_nr: u64, timestamp: Option<u64>) -> Self::DeleteFuture<'a> {
    Box::pin(async move { self.end_deletion(self.files.delete_snapshot(id, sequence_nr, timestamp).await) })
  }

  fn delete_snapshots<'a>(&'a self, id: &'a str, criteria: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    Box::pin(async move { self.end_deletion(self.files.delete_snapshots(id, criteria).await) })
  }
}

struct Fixture {
  supervisor: TokioTaskSupervisor<TokioPluginRegistry>,
  /// The sequence numbers of the snapshots that a load could not read.
  unreadable: Arc<Mutex<Vec<u64>>>,
  /// How many times an actor asked to be stopped.
  stops: usize,
  _dir: TempDir,
}

impl Fixture {
  fn new(name: &str, deletions_fail: bool) -> Self {
    let dir = TempDir::new(name);
    let unreadable = Arc::new(Mutex::new(Vec::new()));
    let log = Arc::clone(&unreadable);
    let files = LocalSnapshotStore::open_with(&dir.0, LocalSnapshotStore::DEFAULT_MAX_LOAD_ATTEMPTS, move |failure| {
      log.lock().expect("log").push(failure.sequence_nr);
    });
    let store = FailingStore { files: files.expect("open the store"), deletions_fail };
    let id = |name| PersistencePluginId::new(name).expect("plugin id");
    let mut registry = TokioPersistenceBundle::plugin_registry();
    registry.register_journal(id("journal"), InMemoryJournal::new());
    registry.set_default_journal(id("journal"));
    registry.register_snapshot_store(id("snapshots"), store);
    registry.set_default_snapshot_store(id("snapshots"));
    let supervisor = TokioPersistenceBundle::task_supervisor(registry, TokioPersistenceBundle::tokio_driver());
    Self { supervisor, unreadable, stops: 0, _dir: dir }
  }

  /// Runs `commands` and the ones that follow, and accepts an offered snapshot.
  async fn run(&mut self, actor: &mut PersistentActor<String>, mut commands: Vec<PersistenceCommand>) -> Outcomes {
    let mut outcomes = Vec::new();
    while let Some(command) = commands.pop() {
      if command == PersistenceCommand::StopActor {
        self.stops += 1;
        continue;
      }
      let config = PersistenceConfig::new(PID.into());
      let batch_id = match &command {
        | PersistenceCommand::ReplayPage { batch_id, .. } | PersistenceCommand::WriteBatch { batch_id, .. } => {
          *batch_id
        },
        | _ => 0,
      };
      let session = actor.session_id();
      let Some(reply) = TokioPersistenceBundle::dispatch_supervised(&mut self.supervisor, &config, command).await
      else {
        continue;
      };
      let (seen, next) = match reply.outcome.expect("no call is interrupted") {
        | TokioPersistenceResponse::LoadSnapshot(loaded) => actor.on_snapshot_loaded(session, loaded),
        | TokioPersistenceResponse::ReadHighestSequenceNr(highest) => actor.on_highest_sequence_nr(session, highest),
        | TokioPersistenceResponse::ReplayMessages(page) => actor.on_replay_page(session, batch_id, page),
        | TokioPersistenceResponse::WriteMessages(written) => actor.on_write_result(session, batch_id, written),
        | other => panic!("unexpected response {other:?}"),
      };
      commands.extend(next);
      if seen.iter().any(|outcome| matches!(outcome, PersistenceOutcome::SnapshotOffer(_))) {
        commands.extend(actor.accept_snapshot(true));
      }
      commands.extend(actor.ack_replay_batch(session, batch_id));
      outcomes.extend(seen);
    }
    outcomes
  }

  async fn recover(&mut self, writer: &str) -> (PersistentActor<String>, Outcomes) {
    let writer = WriterUuid::new(writer).expect("a writer");
    let mut actor = TokioPersistenceBundle::persistent_actor(PersistenceConfig::new(PID.into()), writer);
    let (mut outcomes, commands) = actor.start();
    outcomes.extend(self.run(&mut actor, commands).await);
    (actor, outcomes)
  }

  /// Persists `payload` and saves it as a snapshot, as the actors of the Pekko specification do for `Cmd`.
  async fn store(&mut self, actor: &mut PersistentActor<String>, payload: &str) {
    let write = actor.persist(vec![event(payload)]).expect("a ready actor").expect("a write command");
    self.run(actor, vec![write]).await;
    let snapshot = SnapshotRecord {
      persistence_id: PID.into(),
      sequence_nr: actor.last_sequence_nr(),
      timestamp_millis: 1,
      payload: payload.into(),
      serializer_id: 1,
      manifest: String::new(),
    };
    let response = self.request(TokioPersistenceRequest::SaveSnapshot { plugin_id: None, snapshot }).await;
    assert_eq!(response, TokioPersistenceResponse::SaveSnapshot(Ok(())));
  }

  async fn request(&mut self, request: TokioPersistenceRequest) -> TokioPersistenceResponse {
    let (session, id) = self.supervisor.spawn_request(request);
    self.supervisor.recv_reply_for(session, id).await.expect("a reply").outcome.expect("no call is interrupted")
  }

  fn unreadable(&self) -> Vec<u64> {
    self.unreadable.lock().expect("log").clone()
  }
}

fn event(payload: &str) -> JournalRecord {
  JournalRecord {
    persistence_id: PID.into(),
    sequence_nr: 0,
    payload: payload.into(),
    serializer_id: 1,
    manifest: String::new(),
    adapter_manifest: String::new(),
    writer_uuid: String::new(),
    timestamp_millis: 1,
    tags: Vec::new(),
    deleted: false,
  }
}

fn deletion_failure() -> SnapshotError {
  SnapshotError::IoFailure("Failed to delete snapshot for some reason!".into())
}

/// "recover state starting from the most recent complete snapshot"
#[tokio::test]
async fn a_recovery_starts_from_the_most_recent_complete_snapshot() {
  let mut fixture = Fixture::new("complete", false);
  let (mut actor, _) = fixture.recover("writer-1").await;
  fixture.store(&mut actor, "blahonga").await;
  fixture.store(&mut actor, "kablama").await;

  let (_, outcomes) = fixture.recover("writer-2").await;
  assert_eq!(fixture.unreadable(), [2]);
  let [PersistenceOutcome::SnapshotOffer(offer), PersistenceOutcome::RecoveredEvent(event), completed] = &outcomes[..]
  else {
    panic!("unexpected recovery {outcomes:?}");
  };
  assert_eq!((offer.sequence_nr, &offer.payload[..]), (1, &b"blahonga"[..]));
  assert_eq!((event.sequence_nr, &event.payload[..]), (2, &b"kablama"[..]));
  assert_eq!(*completed, PersistenceOutcome::RecoveryCompleted { highest_sequence_nr: 2, last_sequence_nr: 2 });
}

/// "fail recovery and stop actor when no snapshot could be loaded"
#[tokio::test]
async fn a_recovery_fails_and_stops_the_actor_when_no_snapshot_could_be_loaded() {
  let mut fixture = Fixture::new("none", false);
  let (mut actor, _) = fixture.recover("writer-1").await;
  for payload in ["ok", "boom", "boom", "boom"] {
    fixture.store(&mut actor, payload).await;
  }

  let (actor, outcomes) = fixture.recover("writer-2").await;
  assert_eq!(fixture.unreadable(), [4, 3, 2], "three attempts, so the readable snapshot 1 is not tried");
  assert!(outcomes.iter().any(|outcome| matches!(outcome, PersistenceOutcome::SnapshotLoadFailed(_))), "{outcomes:?}");
  assert_eq!(actor.phase(), EffectorPhase::Stopped);
  assert_eq!(fixture.stops, 1, "the actor asks its host once to stop it");
}

/// "receive failure message when deleting a single snapshot fails"
#[tokio::test]
async fn a_failed_deletion_of_one_snapshot_is_reported() {
  let mut fixture = Fixture::new("single", true);
  let (mut actor, _) = fixture.recover("writer-1").await;
  fixture.store(&mut actor, "hello").await;
  let deletion = TokioPersistenceRequest::DeleteSnapshot {
    plugin_id: None,
    persistence_id: PID.into(),
    sequence_nr: 1,
    timestamp_millis: None,
  };
  assert_eq!(fixture.request(deletion).await, TokioPersistenceResponse::DeleteSnapshot(Err(deletion_failure())));
}

/// "receive failure message when bulk deleting snapshot fails"
#[tokio::test]
async fn a_failed_deletion_of_many_snapshots_is_reported() {
  let mut fixture = Fixture::new("bulk", true);
  let (mut actor, _) = fixture.recover("writer-1").await;
  fixture.store(&mut actor, "hello").await;
  fixture.store(&mut actor, "hola").await;
  let selection = SnapshotSelection { max_sequence_nr: 10, ..SnapshotSelection::latest() };
  let deletion = TokioPersistenceRequest::DeleteSnapshots { plugin_id: None, persistence_id: PID.into(), selection };
  assert_eq!(fixture.request(deletion).await, TokioPersistenceResponse::DeleteSnapshots(Err(deletion_failure())));
}
