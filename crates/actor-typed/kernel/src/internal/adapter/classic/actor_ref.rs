// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A typed reference to an actor of the kernel.

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  message::Message,
};

use crate::internal::{
  actor_ref::{ActorRefImpl, ErasedMessage},
  adapter::carried::CarriedMessage,
};

/// Puts `message` in the envelope that carries it to an actor of the kernel.
pub(crate) fn carry<T: Send + 'static>(message: T) -> Message {
  CarriedMessage::new(message).into_message()
}

/// The typed reference to an actor that runs in a kernel system.
///
/// Mirrors `ActorRefAdapter`. A message is sent in a [`CarriedMessage`]
/// without a sender, as a typed `tell` sends with `Actor.noSender`.
pub(crate) struct ClassicRef<T> {
  target: ClassicActorRef,
  carry: fn(T) -> Message,
}

impl<T: Send + 'static> ClassicRef<T> {
  /// Wraps `target`.
  pub(crate) const fn new(target: ClassicActorRef) -> Self {
    Self { target, carry: carry::<T> }
  }
}

impl<T: 'static> ActorRefImpl<T> for ClassicRef<T> {
  fn tell(&self, message: T) {
    self.target.tell((self.carry)(message), self.target.no_sender());
  }

  fn envelope(&self, message: T) -> Option<Message> {
    Some((self.carry)(message))
  }

  fn envelope_boxed(&self, message: ErasedMessage) -> Option<Message> {
    Some(message.into_message())
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    Some(message.into_message())
  }

  fn tell_boxed(&self, message: ErasedMessage) {
    message.deliver(&self.target);
  }

  fn tell_any(&self, message: ErasedMessage) {
    message.deliver(&self.target);
  }

  fn path(&self) -> &ActorPath {
    self.target.path_ref()
  }

  fn uid(&self) -> i32 {
    self.target.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    Some(self.target.clone())
  }
}
