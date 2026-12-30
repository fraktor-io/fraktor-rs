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

//! `SnapshotFailureRobustnessSpec.scala`: snapshots that cannot be read or deleted, and
//! `SnapshotIsOptionalSpec` of the same file.

use std::{future::Future, pin::Pin, time::Duration};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_domain::event_sourcing::SnapshotSelectionCriteria;
use fraktor_persistence_kernel::{
  classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::{PersistenceSetup, PluginSettings},
  snapshot::{
    protocol::{delete_many::DeleteSnapshotsFailure, DeleteSnapshotFailure, SaveSnapshotSuccess},
    SnapshotStore, SnapshotStoreSettings,
  },
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_tck::file_dispatcher;
use fraktor_persistence_testkit::dilated;

use crate::fixture::{text_of, SnapshotDir, SnapshotSpec, EXPECT, LOCAL_SNAPSHOT_STORE};

const LOCAL_DELETE_FAIL: &str = "pekko.persistence.snapshot-store.local-delete-fail";
/// `max-load-attempts` (`reference.conf:290`).
const MAX_LOAD_ATTEMPTS: u64 = 3;

struct Cmd(&'static str);
struct DeleteSnapshot(u64);
struct DeleteSnapshots(SnapshotSelectionCriteria);

/// `SaveSnapshotTestPersistentActor`, and `DeleteSnapshotTestPersistentActor` with a store of its own.
struct SaveSnapshotTestPersistentActor {
  name: &'static str,
  snapshot_plugin_id: &'static str,
  probe: ActorRef,
}

impl PersistentActorBehavior for SaveSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn snapshot_plugin_id(&self) -> &str {
    self.snapshot_plugin_id
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    self.probe.tell(Message::new(event), ctx.self_ref());
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(Cmd(payload)) = message.downcast_ref::<Cmd>() {
      ctx.persist(Message::new((*payload).to_owned()), |_, ctx, payload| {
        ctx.save_snapshot(payload);
        Ok(())
      })?;
    } else if let Some(DeleteSnapshot(sequence_nr)) = message.downcast_ref::<DeleteSnapshot>() {
      ctx.delete_snapshot(*sequence_nr);
    } else if let Some(DeleteSnapshots(criteria)) = message.downcast_ref::<DeleteSnapshots>() {
      ctx.delete_snapshots(*criteria);
    } else if let Some(saved) = message.downcast_ref::<SaveSnapshotSuccess>() {
      self.probe.tell(Message::new(saved.metadata.sequence_nr), ctx.self_ref());
    } else {
      self.probe.tell(message, ctx.self_ref());
    }
    Ok(())
  }
}

struct LoadSnapshotTestPersistentActor {
  name: &'static str,
  probe: ActorRef,
}

impl PersistentActorBehavior for LoadSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    let message = match text_of(&event) {
      | Some(payload) => Message::new(format!("{payload}-{}", ctx.last_sequence_nr())),
      | None => Message::new(event),
    };
    self.probe.tell(message, ctx.self_ref());
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    self.probe.tell(message, ctx.self_ref());
    Ok(())
  }
}

type Reply<T> = Pin<Box<dyn Future<Output = Result<T, SnapshotError>> + Send>>;

/// Deletes in the local store, but acts as if it failed (`DeleteFailingLocalSnapshotStore`,
/// `SnapshotFailureRobustnessSpec.scala:103-113`).
struct DeleteFailingLocalSnapshotStore(LocalSnapshotStore);

fn fail_after(deleted: impl Future<Output = Result<(), SnapshotError>> + Send + 'static) -> Reply<()> {
  Box::pin(async move {
    deleted.await?;
    Err(SnapshotError::IoFailure("Failed to delete snapshot for some reason!".into()))
  })
}

impl SnapshotStorePort for DeleteFailingLocalSnapshotStore {
  type DeleteFuture<'a> = Reply<()>;
  type DeleteManyFuture<'a> = Reply<()>;
  type LoadFuture<'a> = Reply<Option<SnapshotRecord>>;
  type SaveFuture<'a> = Reply<()>;

  fn load_snapshot<'a>(&'a self, persistence_id: &'a str, criteria: SnapshotSelection) -> Self::LoadFuture<'a> {
    Box::pin(self.0.load_snapshot(persistence_id, criteria))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    Box::pin(self.0.save_snapshot(snapshot))
  }

  fn delete_snapshot<'a>(
    &'a self,
    persistence_id: &'a str,
    sequence_nr: u64,
    timestamp_millis: Option<u64>,
  ) -> Self::DeleteFuture<'a> {
    fail_after(self.0.delete_snapshot(persistence_id, sequence_nr, timestamp_millis))
  }

  fn delete_snapshots<'a>(
    &'a self,
    persistence_id: &'a str,
    criteria: SnapshotSelection,
  ) -> Self::DeleteManyFuture<'a> {
    fail_after(self.0.delete_snapshots(persistence_id, criteria))
  }
}

/// Starts an actor that saves a snapshot after each command.
fn save(spec: &mut SnapshotSpec, name: &'static str, snapshot_plugin_id: &'static str) -> ActorRef {
  let probe = spec.test_ref();
  let actor = spec.start(move || SaveSnapshotTestPersistentActor { name, snapshot_plugin_id, probe: probe.clone() });
  spec.expect_recovery_completed();
  actor
}

fn load(spec: &mut SnapshotSpec, name: &'static str) -> ActorRef {
  let probe = spec.test_ref();
  spec.start(move || LoadSnapshotTestPersistentActor { name, probe: probe.clone() })
}

fn delete_failing_spec(name: &str, snapshots: &SnapshotDir) -> SnapshotSpec {
  let dir = snapshots.path().to_owned();
  let store = PluginSettings::new(move |_, _| {
    let dir = dir.clone();
    Ok(SnapshotStore::props(move || {
      let store = LocalSnapshotStore::open(&dir, file_dispatcher()).expect("open the snapshot store");
      DeleteFailingLocalSnapshotStore(store)
    }))
  });
  SnapshotSpec::with_persistence(name, PersistenceSetup::new().with_plugin(LOCAL_DELETE_FAIL, store))
}

/// `SnapshotFailureRobustnessSpec.scala:135-164`
#[test]
fn recovers_state_starting_from_the_most_recent_complete_snapshot() {
  let (name, snapshots) = ("robust-most-recent", SnapshotDir::new());
  let mut spec = SnapshotSpec::new("SnapshotRobustnessRecent", &snapshots);
  let persistent_actor = save(&mut spec, name, "");
  spec.tell(&persistent_actor, Cmd("blahonga"));
  spec.expect(1_u64);
  spec.tell(&persistent_actor, Cmd("kablama"));
  spec.expect(2_u64);
  snapshots.damage(2);
  spec.subscribe_errors();

  load(&mut spec, name);

  spec.expect_error("Error loading snapshot");
  let offer = spec.expect_offer(name, 1);
  assert_eq!(offer.snapshot.downcast_ref::<String>().map(String::as_str), Some("blahonga"));
  assert!(offer.metadata.timestamp_millis > 0);
  spec.expect_text("kablama-2");
  spec.expect_recovery_completed();
  spec.test_actor.expect_no_message(dilated(Duration::from_secs(1)));
  spec.stop();
}

/// `SnapshotFailureRobustnessSpec.scala:166-199`
#[test]
fn fails_recovery_and_stops_the_actor_when_no_snapshot_could_be_loaded() {
  let (name, snapshots) = ("robust-none", SnapshotDir::new());
  let mut spec = SnapshotSpec::new("SnapshotRobustnessNone", &snapshots);
  let persistent_actor = save(&mut spec, name, "");
  spec.tell(&persistent_actor, Cmd("ok"));
  spec.expect(1_u64);
  for sequence_nr in 2..2 + MAX_LOAD_ATTEMPTS {
    spec.tell(&persistent_actor, Cmd("boom"));
    spec.expect(sequence_nr);
    snapshots.damage(sequence_nr);
  }
  spec.subscribe_errors();

  let loading = load(&mut spec, name);

  for _ in 0..MAX_LOAD_ATTEMPTS {
    spec.expect_error("Error loading snapshot");
  }
  spec.expect_error("Persistence failure");
  spec.test_actor.watch(&loading);
  spec.test_actor.expect_terminated(&loading, EXPECT);
  spec.stop();
}

/// `SnapshotFailureRobustnessSpec.scala:201-214`
#[test]
fn receives_a_failure_message_when_deleting_a_single_snapshot_fails() {
  let (name, snapshots) = ("robust-delete-one", SnapshotDir::new());
  let mut spec = delete_failing_spec("SnapshotRobustnessDeleteOne", &snapshots);
  let persistent_actor = save(&mut spec, name, LOCAL_DELETE_FAIL);
  spec.tell(&persistent_actor, Cmd("hello"));
  spec.expect(1_u64);
  spec.tell(&persistent_actor, DeleteSnapshot(1));

  let failure = spec.test_actor.expect_msg_type_within::<DeleteSnapshotFailure>(EXPECT);
  assert_eq!((failure.metadata.persistence_id.as_str(), failure.metadata.sequence_nr), (name, 1));
  assert!(failure.cause.to_string().contains("Failed to delete"), "{}", failure.cause);
  spec.stop();
}

/// `SnapshotFailureRobustnessSpec.scala:215-231`
#[test]
fn receives_a_failure_message_when_bulk_deleting_snapshots_fails() {
  let (name, snapshots) = ("robust-delete-many", SnapshotDir::new());
  let mut spec = delete_failing_spec("SnapshotRobustnessDeleteMany", &snapshots);
  let persistent_actor = save(&mut spec, name, LOCAL_DELETE_FAIL);
  spec.tell(&persistent_actor, Cmd("hello"));
  spec.expect(1_u64);
  spec.tell(&persistent_actor, Cmd("hola"));
  spec.expect(2_u64);
  spec.tell(&persistent_actor, DeleteSnapshots(SnapshotSelectionCriteria::new(10, u64::MAX, 0, 0)));

  let failure = spec.test_actor.expect_msg_type_within::<DeleteSnapshotsFailure>(EXPECT);
  assert!(failure.cause.to_string().contains("Failed to delete"), "{}", failure.cause);
  spec.stop();
}

/// `SnapshotIsOptionalSpec`, `SnapshotFailureRobustnessSpec.scala:251-275`
#[test]
fn falls_back_to_the_events_when_the_snapshot_is_optional() {
  let (name, snapshots) = ("snapshot-is-optional", SnapshotDir::new());
  let store = LocalSnapshotStore::plugin_settings(snapshots.path())
    .with_snapshot_store(SnapshotStoreSettings::new().with_snapshot_is_optional(true));
  let persistence =
    PersistenceSetup::new().with_plugin(LOCAL_SNAPSHOT_STORE, store).with_default_snapshot_store(LOCAL_SNAPSHOT_STORE);
  let mut spec = SnapshotSpec::with_persistence("SnapshotIsOptional", persistence);
  let persistent_actor = save(&mut spec, name, "");
  spec.tell(&persistent_actor, Cmd("boom1"));
  spec.expect(1_u64);
  spec.tell(&persistent_actor, Cmd("boom2"));
  spec.expect(2_u64);
  snapshots.damage(1);
  snapshots.damage(2);

  load(&mut spec, name);

  spec.expect_text("boom1-1");
  spec.expect_text("boom2-2");
  spec.expect_recovery_completed();
  spec.test_actor.expect_no_message(dilated(Duration::from_secs(3)));
  spec.stop();
}
