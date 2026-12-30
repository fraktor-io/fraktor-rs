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

//! `SnapshotRecoveryLocalStoreSpec.scala`: a persistence ID that is the beginning of another one.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_domain::event_sourcing::{Recovery, SnapshotSelectionCriteria};
use fraktor_persistence_kernel::{
  classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  snapshot::protocol::SaveSnapshotSuccess,
};

use crate::fixture::{SnapshotDir, SnapshotSpec};

const PERSISTENCE_ID: &str = "europe";
const EXTENDED_NAME: &str = "europeitaly";

struct TakeSnapshot;

struct SaveSnapshotTestPersistentActor {
  name: &'static str,
  probe: ActorRef,
}

impl PersistentActorBehavior for SaveSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    self.name
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.is::<TakeSnapshot>() {
      ctx.save_snapshot(Message::new(format!("State for actor {}", self.name)));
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

  fn recovery(&self) -> Recovery {
    Recovery::Custom { from_snapshot: SnapshotSelectionCriteria::LATEST, to_sequence_nr: 0, replay_max: u64::MAX }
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

/// `SnapshotRecoveryLocalStoreSpec.scala:62-83`
#[test]
fn recovers_state_only_from_its_own_snapshot_file() {
  let snapshots = SnapshotDir::new();
  let mut spec = SnapshotSpec::new("SnapshotRecoveryLocalStoreSpec", &snapshots);
  for name in [PERSISTENCE_ID, EXTENDED_NAME] {
    let probe = spec.test_ref();
    let persistent_actor = spec.start(move || SaveSnapshotTestPersistentActor { name, probe: probe.clone() });
    spec.tell(&persistent_actor, TakeSnapshot);
  }
  spec.expect(0_u64);
  spec.expect(0_u64);

  let probe = spec.test_ref();
  spec.start(move || LoadSnapshotTestPersistentActor { probe: probe.clone() });

  let offer = spec.expect_offer(PERSISTENCE_ID, 0);
  assert_eq!(offer.snapshot.downcast_ref::<String>().map(String::as_str), Some("State for actor europe"));
  spec.expect_recovery_completed();
  spec.stop();
}
