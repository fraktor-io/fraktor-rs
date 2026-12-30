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

//! The persistent actor that both specs share (`EventAdapterSpec.scala:86-107`,
//! `EndToEndEventAdapterSpec.scala:96-119`).

use std::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, PoisonPill},
  message::Message,
};
use fraktor_persistence_kernel::classic::{
  CommandContext, EventsourcedActor, PersistentActorBehavior, RecoveryContext, RecoveryEvent,
};
use fraktor_testkit::{fraktorspec::FraktorSpec, test_kit::TestProbe};

pub(crate) struct GetState;

/// Persists every message and answers with it.
struct PersistAllIncomingActor {
  persistence_id: &'static str,
  journal_plugin_id: &'static str,
  state: Vec<Message>,
}

impl PersistentActorBehavior for PersistAllIncomingActor {
  fn persistence_id(&self) -> &str {
    self.persistence_id
  }

  fn journal_plugin_id(&self) -> &str {
    self.journal_plugin_id
  }

  fn receive_recover(&mut self, _: &mut RecoveryContext<'_, '_, Self>, event: RecoveryEvent) -> Result<(), ActorError> {
    match event {
      | RecoveryEvent::Event(event) => self.state.push(event.payload.clone()),
      | RecoveryEvent::SnapshotOffer(offer) => self.state.push(offer.snapshot),
      | RecoveryEvent::RecoveryCompleted => {},
    }
    Ok(())
  }

  fn receive_command(&mut self, ctx: &mut CommandContext<'_, '_, Self>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<GetState>().is_some() {
      for event in &self.state {
        ctx.sender().tell(event.clone(), ctx.self_ref());
      }
      return Ok(());
    }
    ctx.persist(message, |actor, ctx, event| {
      actor.state.push(event.clone());
      ctx.sender().tell(event, ctx.self_ref());
      Ok(())
    })
  }
}

pub(crate) fn persister(
  spec: &mut FraktorSpec,
  persistence_id: &'static str,
  journal_plugin_id: &'static str,
) -> ActorRef {
  spec.system_mut().actor_of(EventsourcedActor::props(move || PersistAllIncomingActor {
    persistence_id,
    journal_plugin_id,
    state: Vec::new(),
  }))
}

pub(crate) fn stop(probe: &mut TestProbe, actor: &ActorRef) {
  probe.watch(actor);
  probe.send(actor, PoisonPill);
  probe.expect_terminated(actor, Duration::from_secs(10));
}
