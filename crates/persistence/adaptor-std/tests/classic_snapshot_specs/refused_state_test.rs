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

//! `LocalSnapshotStore.scala:108-127`: the store deserializes a snapshot within its attempts, so a state that
//! the serializer refuses is one more snapshot that cannot be loaded.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_kernel::classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent};
use fraktor_persistence_port::snapshot::{SnapshotRecord, SnapshotStorePort};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;

use crate::fixture::{list, state_of, SnapshotDir, SnapshotSpec, EXPECT, STATE_SERIALIZER_ID};

const PERSISTENCE_ID: &str = "refused-state";
const NO_STATE: &[u8] = b"{}";

struct LoadingActor {
  probe: ActorRef,
}

impl PersistentActorBehavior for LoadingActor {
  fn persistence_id(&self) -> &str {
    PERSISTENCE_ID
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    self.probe.tell(Message::new(event), ctx.self_ref());
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Stores one snapshot after the other, from sequence number 1 on. Each file is whole.
fn store(snapshots: &SnapshotDir, payloads: &[&[u8]]) {
  let store = LocalSnapshotStore::open(snapshots.path(), file_dispatcher()).expect("open the snapshot store");
  for (sequence_nr, payload) in (1..).zip(payloads) {
    let record = SnapshotRecord {
      persistence_id: PERSISTENCE_ID.into(),
      sequence_nr,
      timestamp_millis: sequence_nr,
      payload: payload.to_vec(),
      serializer_id: STATE_SERIALIZER_ID,
      manifest: String::new(),
    };
    drive_port_future(store.save_snapshot(record), dilated(EXPECT)).expect("the store answers").expect("a snapshot");
  }
}

#[test]
fn falls_back_to_an_older_snapshot_when_the_serializer_refuses_the_newest_ones() {
  let snapshots = SnapshotDir::new();
  store(&snapshots, &[br#"["a-1"]"#, NO_STATE, NO_STATE]);
  let mut spec = SnapshotSpec::new("SnapshotRefusedState", &snapshots);
  spec.subscribe_errors();
  let probe = spec.test_ref();
  spec.start(move || LoadingActor { probe: probe.clone() });

  let newest = spec.expect_error("Error loading snapshot [refused-state, 3, 3]");
  assert!(newest.ends_with("remaining attempts: [2]"), "{newest}");
  let next = spec.expect_error("Error loading snapshot [refused-state, 2, 2]");
  assert!(next.ends_with("remaining attempts: [1]"), "{next}");
  let offer = spec.expect_offer(PERSISTENCE_ID, 1);
  assert_eq!(state_of(&offer), list(&["a-1"]));
  spec.expect_recovery_completed();
  spec.stop();
}

#[test]
fn fails_the_recovery_when_the_serializer_refuses_every_attempt() {
  let snapshots = SnapshotDir::new();
  store(&snapshots, &[br#"["a-1"]"#, NO_STATE, NO_STATE, NO_STATE]);
  let mut spec = SnapshotSpec::new("SnapshotRefusedStates", &snapshots);
  spec.subscribe_errors();
  let probe = spec.test_ref();
  let loading = spec.start(move || LoadingActor { probe: probe.clone() });

  for _ in 0..3 {
    spec.expect_error("Error loading snapshot");
  }
  spec.expect_error("Persistence failure when replaying events for persistenceId [refused-state]");
  spec.test_actor.watch(&loading);
  spec.test_actor.expect_terminated(&loading, EXPECT);
  spec.stop();
}
