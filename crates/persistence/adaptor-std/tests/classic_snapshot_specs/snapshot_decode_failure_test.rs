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

//! `SnapshotDecodeFailureSpec.scala`: a persistent actor that fails on the offer of a snapshot.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError},
  message::Message,
};
use fraktor_persistence_kernel::{
  classic::{CommandContext, PersistentActorBehavior, RecoveryContext, RecoveryEvent},
  snapshot::protocol::SaveSnapshotSuccess,
};

use crate::fixture::{SnapshotDir, SnapshotSpec, EXPECT};

const PERSISTENCE_ID: &str = "SnapshotDecodeFailureSpec";

struct Cmd(&'static str);

struct SaveSnapshotTestPersistentActor {
  probe: ActorRef,
}

impl PersistentActorBehavior for SaveSnapshotTestPersistentActor {
  fn persistence_id(&self) -> &str {
    PERSISTENCE_ID
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, _: RecoveryEvent) -> Result<(), ActorError> {
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if let Some(Cmd(payload)) = message.downcast_ref::<Cmd>() {
      ctx.persist(Message::new((*payload).to_owned()), |_, ctx, payload| {
        ctx.save_snapshot(payload);
        Ok(())
      })?;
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
    if matches!(event, RecoveryEvent::SnapshotOffer(_)) {
      return Err(ActorError::message("kanbudong"));
    }
    self.probe.tell(Message::new(event), ctx.self_ref());
    Ok(())
  }

  fn receive_command(&mut self, _: &mut CommandContext<'_, '_, Self>, _: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// `SnapshotDecodeFailureSpec.scala:57-82`
#[test]
fn fails_recovery_and_stops_the_actor_when_no_snapshot_could_be_loaded() {
  let snapshots = SnapshotDir::new();
  let mut spec = SnapshotSpec::new("SnapshotDecodeFailureSpec", &snapshots);
  let probe = spec.test_ref();
  let persistent_actor = spec.start(move || SaveSnapshotTestPersistentActor { probe: probe.clone() });
  spec.tell(&persistent_actor, Cmd("payload"));
  spec.expect(1_u64);
  spec.subscribe_errors();

  let probe = spec.test_ref();
  let loading = spec.start(move || LoadSnapshotTestPersistentActor { probe: probe.clone() });

  spec.expect_error("Persistence failure when replaying events for persistenceId");
  spec.test_actor.watch(&loading);
  spec.test_actor.expect_terminated(&loading, EXPECT);
  spec.stop();
}
