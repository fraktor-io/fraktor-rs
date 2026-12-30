// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `StashingWhenSnapshottingSpec.scala:41-119` over a snapshot store that finishes a save on demand.

mod event_sourced_behavior {
  mod json_serialization;

  pub(crate) use json_serialization::json_serialization;
}

use std::{
  future::{ready, Future, Ready},
  pin::Pin,
};

use event_sourced_behavior::json_serialization;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_typed_kernel::{actor_ref::ActorRef, behavior::Behavior};
use fraktor_persistence_kernel::{
  extension::{PersistenceSetup, PluginSettings},
  journal::AsyncWriteJournal,
  snapshot::SnapshotStore,
};
use fraktor_persistence_port::snapshot::{SnapshotError, SnapshotRecord, SnapshotSelection, SnapshotStorePort};
use fraktor_persistence_testkit::{
  fault::WakeGate,
  memory::{InMemoryJournal, InMemorySnapshotStore},
};
use fraktor_persistence_typed_kernel::behavior::{Effect, EventSourcedBehavior};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// `StashingWhenSnapshottingSpec.scala:53-65`. The gate stands for both the barrier and the promise of the
/// original: a parked save has started, and a released one completes.
struct ControllableSnapshotStore {
  inner: InMemorySnapshotStore,
  save: WakeGate,
}

impl SnapshotStorePort for ControllableSnapshotStore {
  type DeleteFuture<'a> = Ready<Result<(), SnapshotError>>;
  type DeleteManyFuture<'a> = Ready<Result<(), SnapshotError>>;
  type LoadFuture<'a> = Ready<Result<Option<SnapshotRecord>, SnapshotError>>;
  type SaveFuture<'a> = Pin<Box<dyn Future<Output = Result<(), SnapshotError>> + Send + 'a>>;

  fn load_snapshot<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::LoadFuture<'a> {
    ready(Ok(None))
  }

  fn save_snapshot(&self, snapshot: SnapshotRecord) -> Self::SaveFuture<'_> {
    self.inner.arm_gate(self.save.clone());
    Box::pin(self.inner.save_snapshot(snapshot))
  }

  fn delete_snapshot<'a>(&'a self, _: &'a str, _: u64, _: Option<u64>) -> Self::DeleteFuture<'a> {
    ready(Ok(()))
  }

  fn delete_snapshots<'a>(&'a self, _: &'a str, _: SnapshotSelection) -> Self::DeleteManyFuture<'a> {
    ready(Ok(()))
  }
}

fn test_kit(save: &WakeGate) -> ActorTestKit {
  let save = save.clone();
  let journal = PluginSettings::new(|_, _| Ok(AsyncWriteJournal::props(InMemoryJournal::new)));
  let snapshots = PluginSettings::new(move |_, _| {
    let save = save.clone();
    Ok(SnapshotStore::props(move || ControllableSnapshotStore {
      inner: InMemorySnapshotStore::new(),
      save: save.clone(),
    }))
  });
  let persistence = PersistenceSetup::new()
    .with_plugin("inmem", journal)
    .with_default_journal("inmem")
    .with_plugin("slow-snapshot", snapshots)
    .with_default_snapshot_store("slow-snapshot");
  // Stands for `allow-java-serialization = on`, which lets the original store its list of texts.
  let serialization = json_serialization::<Vec<String>, ()>("List", "Unit");
  let setup = ActorSystemSetup::empty().with_setup(persistence).with_setup(serialization);
  ActorTestKit::with_setup("StashingWhenSnapshottingSpec", setup)
}

/// `StashingWhenSnapshottingSpec.scala:88-96`.
fn persistent_test_behavior(persistence_id: &str, events: ActorRef<String>) -> Behavior<String> {
  EventSourcedBehavior::new(
    persistence_id,
    Vec::new(),
    |_, command: &String| Effect::persist(command.clone()),
    move |mut state: Vec<String>, event: &String| {
      events.tell(event.clone());
      state.insert(0, event.clone());
      state
    },
  )
  .snapshot_when(|_, event, _| event.contains("snap"))
  .into_behavior()
}

/// `StashingWhenSnapshottingSpec.scala:104-117`.
#[test]
fn stash_messages_and_automatically_replay_when_snapshot_is_in_progress() {
  let save = WakeGate::new();
  let kit = test_kit(&save);
  let events = kit.create_test_probe();
  let actor = kit.spawn(persistent_test_behavior("1", events.actor_ref().clone()));
  actor.tell("one".to_owned());
  events.expect_message("one".to_owned());
  actor.tell("snap".to_owned());
  events.expect_message("snap".to_owned());
  events.await_assert_default(|| assert!(save.is_parked(), "the snapshot is not being written"));
  actor.tell("two".to_owned());
  events.expect_no_message();
  save.release();
  events.expect_message("two".to_owned());
}
