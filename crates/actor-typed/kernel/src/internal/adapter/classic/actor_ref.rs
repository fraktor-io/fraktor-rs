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

use fraktor_actor_kernel::kernel::actor::{
  actor_path::ActorPath,
  actor_ref::{ActorRef as ClassicActorRef, ErasedClassicRefHandle},
};

use crate::internal::{
  actor_ref::{ActorRefImpl, ErasedMessage},
  adapter::carried::CarriedMessage,
};

/// Sends `message` wrapped in [`CarriedMessage<T>`] to `target` with no sender.
pub(crate) fn tell_carried<T: Send + 'static>(target: &ErasedClassicRefHandle, message: T) {
  target.tell_no_sender(CarriedMessage::new(message).into_message());
}

/// The typed reference to an actor that runs in a kernel system.
///
/// Mirrors `ActorRefAdapter`. A message is sent in a [`CarriedMessage`]
/// without a sender, as a typed `tell` sends with `Actor.noSender`.
pub(crate) struct ClassicRef<T> {
  target: ClassicActorRef,
  tell: fn(&ClassicActorRef, T),
}

impl<T: Send + 'static> ClassicRef<T> {
  /// Wraps `target`.
  pub(crate) const fn new(target: ClassicActorRef) -> Self {
    Self { target, tell: tell_carried_classic::<T> }
  }
}

fn tell_carried_classic<T: Send + 'static>(target: &ClassicActorRef, message: T) {
  target.tell(CarriedMessage::new(message).into_message(), target.no_sender());
}

impl<T: 'static> ActorRefImpl<T> for ClassicRef<T> {
  fn tell(&self, message: T) {
    (self.tell)(&self.target, message);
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
