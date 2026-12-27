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

//! Per-incarnation child actor that tags plugin replies with `actor_instance_id`.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props, Terminated},
  message::Message,
};

use crate::internal::IncarnationReply;

/// Receives snapshot store and journal deletion replies for one incarnation and forwards them to
/// the persistent actor wrapped in [`IncarnationReply`].
pub(crate) struct IncarnationReplyForwarder {
  target: ActorRef,
  actor_instance_id: i32,
}

impl IncarnationReplyForwarder {
  pub(crate) fn props(target: ActorRef, actor_instance_id: i32) -> Props {
    Props::new(move || Self { target: target.clone(), actor_instance_id })
  }
}

impl Actor for IncarnationReplyForwarder {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.watch(&self.target)?;
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Terminated>() {
      context.stop(&context.self_ref());
      return Ok(());
    }
    let forwarded = IncarnationReply { actor_instance_id: self.actor_instance_id, payload: message };
    self.target.tell(forwarded, self.target.no_sender());
    Ok(())
  }
}
