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

//! An acknowledged marker that closes admission only when it finds the plugin's
//! mailbox empty. A full mailbox returns an empty identity instead of silently
//! discarding the shutdown request.

use core::time::Duration;

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, ActorContext, ActorIdentity, Identify},
  message::Message,
  sync::Arc,
};

use super::{DrainAcceptedCallsDone, PluginStart};

/// The correlation token and the request to retry carry no admission or actor state.
pub(super) struct DrainAcceptedCalls;

impl DrainAcceptedCalls {
  /// The function reference runs on the plugin's turn, before its next receive.
  /// Pekko answers Identify there too (ActorCell.scala:597), so an arbitrary
  /// plugin needs no special behavior. A priority mailbox may run the marker
  /// ahead of earlier requests. No other turn can hold one of them meanwhile,
  /// so an empty mailbox proves that the plugin has taken them all. Requests
  /// that arrive until then are served as well.
  pub(super) fn send(context: &mut ActorContext<'_>, slot: &Arc<PluginStart>) -> ActorRef {
    let coordinator = context.self_ref();
    let pending = Arc::downgrade(slot);
    let reply = context
      .add_function_ref(move |_, message| {
        let Some(identity) = message.downcast_ref::<ActorIdentity>() else { return };
        let Some(slot) = pending.upgrade() else { return };
        if !identity.correlation_id().is::<Self>() {
          return;
        }
        match identity.actor_ref() {
          | Some(actor) if actor == &slot.actor => match slot.tracker() {
            | Some(_) if actor.has_mailbox_messages() => coordinator.tell(Self, actor.clone()),
            | Some(tracker) => tracker.drain(),
            | None => coordinator.tell(DrainAcceptedCallsDone, actor.clone()),
          },
          | None => coordinator.tell(Self, slot.actor.clone()),
          | Some(_) => {},
        }
      })
      .as_actor_ref();
    slot.actor.tell(Identify::new(Self), reply.clone());
    reply
  }

  /// Only a refused or an overtaking attempt schedules its successor. The delay
  /// lets the plugin take the requests that the marker overtook. Death watch owns
  /// the stopped case, including a close that races the delayed send.
  pub(super) fn retry(context: &ActorContext<'_>, actor: &ActorRef, reply: &ActorRef) -> Result<(), ActorError> {
    if !actor.is_terminated() {
      let timer = context.scheduler().schedule_once_message(
        Duration::from_millis(10),
        actor.clone(),
        Message::new(Identify::new(Self)),
        reply.clone(),
        context.dispatcher(),
      )?;
      drop(timer);
    }
    Ok(())
  }
}
