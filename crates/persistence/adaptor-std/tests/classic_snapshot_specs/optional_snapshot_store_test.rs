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

//! `OptionalSnapshotStoreSpec.scala`: a system without a default snapshot store.

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    logging::{LogEvent, Warning},
    supervision::ActorError,
  },
  event::EventClass,
  message::Message,
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_kernel::{
  classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  extension::PersistenceSetup,
  snapshot::protocol::{SaveSnapshotFailure, SaveSnapshotSuccess},
};

use crate::fixture::{SnapshotDir, SnapshotSpec, EXPECT, LOCAL_SNAPSHOT_STORE};

/// `AnyPersistentActor`, and `PickedSnapshotStorePersistentActor` with a store of its own.
struct AnyPersistentActor {
  name: &'static str,
  snapshot_plugin_id: &'static str,
  last_sender: Option<ActorRef>,
}

impl PersistentActorBehavior for AnyPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn snapshot_plugin_id(&self) -> &str {
    self.snapshot_plugin_id
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<String>() {
      self.last_sender = Some(ctx.sender());
      ctx.save_snapshot(message);
    } else if message.is::<SaveSnapshotFailure>() || message.is::<SaveSnapshotSuccess>() {
      self.last_sender.as_ref().expect("a sender asked for the snapshot").tell(message, ctx.self_ref());
    }
    Ok(())
  }
}

/// The local store has a directory, but it is not the default snapshot store.
fn spec(name: &str, snapshots: &SnapshotDir) -> SnapshotSpec {
  let local = LocalSnapshotStore::plugin_settings(snapshots.path());
  SnapshotSpec::with_persistence(name, PersistenceSetup::new().with_plugin(LOCAL_SNAPSHOT_STORE, local))
}

/// `OptionalSnapshotStoreSpec.scala:61-66`
#[test]
fn initializes_properly_even_in_absence_of_a_configured_snapshot_store() {
  let snapshots = SnapshotDir::new();
  let mut spec = spec("OptionalSnapshotStoreWarning", &snapshots);
  assert!(spec.system.event_stream().subscribe(Some(spec.test_ref()), EventClass::of::<Warning>()));

  spec.start(|| AnyPersistentActor { name: "optional-1", snapshot_plugin_id: "", last_sender: None });

  let warning = spec.test_actor.expect_msg_type_within::<Warning>(EXPECT);
  let message = warning.message().expect("the warning has a message");
  assert!(message.contains("No default snapshot store configured"), "{message}");
  spec.stop();
}

/// `OptionalSnapshotStoreSpec.scala:68-72`
#[test]
fn fails_if_a_persistent_actor_saves_a_snapshot_without_a_snapshot_store() {
  let snapshots = SnapshotDir::new();
  let mut spec = spec("OptionalSnapshotStoreFailure", &snapshots);
  let persistent_actor =
    spec.start(|| AnyPersistentActor { name: "optional-2", snapshot_plugin_id: "", last_sender: None });

  spec.tell(&persistent_actor, "snap".to_owned());

  let failure = spec.test_actor.expect_msg_type_within::<SaveSnapshotFailure>(EXPECT);
  let cause = failure.cause.to_string();
  assert!(cause.contains("No snapshot store configured"), "{cause}");
  spec.stop();
}

/// `OptionalSnapshotStoreSpec.scala:74-78`
#[test]
fn saves_a_snapshot_when_the_persistent_actor_picks_a_snapshot_store_explicitly() {
  let snapshots = SnapshotDir::new();
  let mut spec = spec("OptionalSnapshotStorePicked", &snapshots);
  let persistent_actor = spec.start(|| AnyPersistentActor {
    name: "optional-3",
    snapshot_plugin_id: LOCAL_SNAPSHOT_STORE,
    last_sender: None,
  });

  spec.tell(&persistent_actor, "snap".to_owned());

  let saved = spec.test_actor.expect_msg_type_within::<SaveSnapshotSuccess>(EXPECT);
  assert_eq!(saved.metadata.persistence_id, "optional-3");
  spec.stop();
}
