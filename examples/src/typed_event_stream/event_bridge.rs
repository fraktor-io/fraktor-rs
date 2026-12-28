// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Classic child actor that forwards kernel `EventStream` messages to a typed actor.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::{
  actor::{supervision::ActorError, Actor, ActorContext as ClassicActorContext, Props},
  message::Message,
};
use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// Bridges kernel `EventStream` deliveries into a typed [`ActorRef`].
pub(crate) struct EventBridge<M, F> {
  target: ActorRef<M>,
  convert: Arc<F>,
}

impl<M, F> EventBridge<M, F>
where
  M: Send + 'static,
  F: Fn(&Message) -> Option<M> + Send + Sync + 'static,
{
  /// Creates [`Props`] for a bridge child forwarding matching messages to `target`.
  pub(crate) fn props(target: ActorRef<M>, convert: F) -> Props {
    let convert = Arc::new(convert);
    Props::new(move || Self { target: target.clone(), convert: Arc::clone(&convert) })
  }
}

impl<M, F> Actor for EventBridge<M, F>
where
  M: Send + 'static,
  F: Fn(&Message) -> Option<M> + Send + Sync + 'static,
{
  fn receive(&mut self, _context: &mut ClassicActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(typed_event) = (self.convert)(&message) {
      self.target.tell(typed_event);
    }
    Ok(())
  }
}
