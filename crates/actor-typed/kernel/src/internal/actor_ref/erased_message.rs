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

//! A typed send across an erased actor reference.

use alloc::boxed::Box;
use core::any::{type_name, Any};

use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef as ClassicActorRef, message::Message};

use crate::internal::{adapter::carried::ErasedCarriedMessage, context::erased::ErasedContextView};

/// A message and the Rust type name that `dyn Any` cannot recover after boxing.
pub struct ErasedMessage {
  payload: Box<dyn Any + Send>,
  name: &'static str,
  /// The dead letter that the message was made from.
  event: Option<Message>,
}

impl ErasedMessage {
  /// Captures the message type before erasing it.
  ///
  /// Of a `Box<dyn Any + Send>` it can only capture the name of the box. Whoever boxes a message
  /// passes its own type here instead, as [`ActorRef::tell_erased`](crate::actor_ref::ActorRef::tell_erased) does.
  pub fn new<T: Send + 'static>(message: T) -> Self {
    Self { payload: ErasedContextView::<T>::erase_message(message), name: type_name::<T>(), event: None }
  }

  /// Marks the message as made from the dead letter `event`.
  pub(crate) fn made_from(self, event: Message) -> Self {
    Self { event: Some(event), ..self }
  }

  /// Takes the payload and the dead letter that it was made from.
  pub fn into_parts(self) -> (Box<dyn Any + Send>, Option<Message>) {
    (self.payload, self.event)
  }

  pub(crate) fn deliver(self, target: &ClassicActorRef) {
    let message = ErasedCarriedMessage::erased(self.payload, self.name).into_message();
    target.tell(message.made_from(self.event), target.no_sender());
  }
}
