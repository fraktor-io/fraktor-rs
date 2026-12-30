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

//! `SnapshotRecoveryWithEmptyJournalSpec.scala`: snapshots that outlive the journal.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_adaptor_std::storage::LocalSnapshotStore;
use fraktor_persistence_kernel::{
  classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  snapshot::protocol::SaveSnapshotSuccess,
};
use fraktor_persistence_port::snapshot::{SnapshotRecord, SnapshotStorePort};
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;

use crate::fixture::{list, state_of, text_of, SnapshotDir, SnapshotSpec, EXPECT, STATE_SERIALIZER_ID};

const PERSISTENCE_ID: &str = "SnapshotRecoveryWithEmptyJournalSpec";
const GIVEN_SEQUENCE_NR: u64 = 4711;
const GIVEN_TIMESTAMP: u64 = 1000;

struct TakeSnapshot;

struct SaveSnapshotTestPersistentActor {
  probe: ActorRef,
  state: Vec<String>,
}

impl PersistentActorBehavior for SaveSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    PERSISTENCE_ID
  }

  fn receive_recover(
    &mut self,
    ctx: &mut RecoveryContext<'_, '_, Self>,
    event: RecoveryEvent,
  ) -> Result<(), ActorError> {
    if let Some(payload) = text_of(&event) {
      self.state.insert(0, format!("{payload}-{}", ctx.last_sequence_nr()));
    } else if let RecoveryEvent::SnapshotOffer(offer) = &event {
      self.state = state_of(offer);
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<String>() {
      ctx.persist(message, |actor, ctx, payload| {
        let payload = payload.downcast_ref::<String>().expect("an event is a text");
        actor.state.insert(0, format!("{payload}-{}", ctx.last_sequence_nr()));
        Ok(())
      })?;
    } else if message.is::<TakeSnapshot>() {
      ctx.save_snapshot(Message::new(self.state.clone()));
    } else if let Some(saved) = message.downcast_ref::<SaveSnapshotSuccess>() {
      self.probe.tell(Message::new(saved.metadata.sequence_nr), ctx.self_ref());
    }
    Ok(())
  }
}

struct LoadSnapshotTestPersistentActor {
  probe: ActorRef,
}

impl PersistentActorBehavior for LoadSnapshotTestPersistentActor {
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

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    self.probe.tell(message, ctx.self_ref());
    Ok(())
  }
}

/// Leaves the snapshots of an earlier system in `snapshots`
/// (`SnapshotRecoveryWithEmptyJournalSpec.scala:102-116`).
fn create_snapshots(snapshots: &SnapshotDir) {
  let store = LocalSnapshotStore::open(snapshots.path(), file_dispatcher()).expect("open the snapshot store");
  for (sequence_nr, timestamp_millis, state) in [
    (GIVEN_SEQUENCE_NR - 1, GIVEN_TIMESTAMP - 1, list(&["a-1"])),
    (GIVEN_SEQUENCE_NR, GIVEN_TIMESTAMP, list(&["a-1", "b-2"])),
  ] {
    let record = SnapshotRecord {
      persistence_id: PERSISTENCE_ID.into(),
      sequence_nr,
      timestamp_millis,
      payload: serde_json::to_vec(&state).expect("a state in JSON"),
      serializer_id: STATE_SERIALIZER_ID,
      manifest: String::new(),
    };
    drive_port_future(store.save_snapshot(record), dilated(EXPECT)).expect("the store answers").expect("a snapshot");
  }
}

/// `SnapshotRecoveryWithEmptyJournalSpec.scala:118-134`
#[test]
fn recovers_from_the_most_recent_snapshot_and_uses_subsequent_sequence_numbers() {
  let snapshots = SnapshotDir::new();
  create_snapshots(&snapshots);
  let mut spec = SnapshotSpec::new("SnapshotRecoveryWithEmptyJournalSpec", &snapshots);

  let probe = spec.test_ref();
  spec.start(move || LoadSnapshotTestPersistentActor { probe: probe.clone() });
  let offer = spec.expect_offer(PERSISTENCE_ID, GIVEN_SEQUENCE_NR);
  assert_eq!(state_of(&offer), list(&["a-1", "b-2"]));
  assert_eq!(offer.metadata.timestamp_millis, GIVEN_TIMESTAMP);
  spec.expect_recovery_completed();

  let probe = spec.test_ref();
  let persistent_actor =
    spec.start(move || SaveSnapshotTestPersistentActor { probe: probe.clone(), state: Vec::new() });
  spec.tell(&persistent_actor, "c".to_owned());
  spec.tell(&persistent_actor, TakeSnapshot);
  spec.expect(GIVEN_SEQUENCE_NR + 1);
  spec.stop();
}
