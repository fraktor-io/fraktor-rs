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

//! Tells a persistent actor which of its incarnations a response is for.

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};

use super::protocol::{ReplayBatchResponse, ReplayResponse};

/// The child of a journal that adds the incarnation to each response of a replay
/// in batches (`AsyncWriteJournal.scala:561-575`).
pub(super) struct ReplayForwarder {
  persistent_actor: ActorRef,
  actor_instance_id: i32,
}

impl ReplayForwarder {
  pub(super) fn props(persistent_actor: ActorRef, actor_instance_id: i32) -> Props {
    Props::new(move || Self { persistent_actor: persistent_actor.clone(), actor_instance_id })
  }
}

impl Actor for ReplayForwarder {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let Some(response) = message.downcast_ref::<ReplayResponse>() else {
      context.unhandled(message);
      return Ok(());
    };
    let forwarded = ReplayBatchResponse { actor_instance_id: self.actor_instance_id, response: response.clone() };
    self.persistent_actor.tell(forwarded, self.persistent_actor.no_sender());
    if matches!(response, ReplayResponse::RecoverySuccess { .. } | ReplayResponse::ReplayMessagesFailure { .. }) {
      context.stop(&context.self_ref());
    }
    Ok(())
  }
}
