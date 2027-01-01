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

//! The reference a test probe hands out.

use core::any::{Any, TypeId};

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  drop_one_by_one::DropOneByOne,
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  internal::actor_ref::{ActorRefImpl, ErasedMessage},
};

use crate::test_probe::probe_command::ProbeCommand;

/// The `ActorRef[M]` of a test probe: it sends each message to the probe's
/// actor as a [`ProbeCommand::Message`].
pub(crate) struct ProbeRef<M: 'static> {
  actor: ActorRef<ProbeCommand<M>>,
}

impl<M: Send + 'static> ProbeRef<M> {
  /// Wraps `actor`, the probe's actor in the kernel system.
  pub(crate) fn new(actor: ActorRef<ProbeCommand<M>>) -> Self {
    Self { actor }
  }

  /// Takes the message of the probe out of `message`.
  ///
  /// # Panics
  ///
  /// Panics when `message` is not an `M`.
  fn typed(message: ErasedMessage) -> M {
    let message = message.into_payload();
    if TypeId::of::<M>() == TypeId::of::<Box<dyn Any + Send>>() {
      let wrapped: Box<dyn Any + Send> = Box::new(message);
      return *wrapped.downcast::<M>().expect("M is Box<dyn Any + Send>");
    }
    match message.downcast::<M>() {
      | Ok(typed) => *typed,
      | Err(other) => {
        // The drop of the message may panic, too, and must not meet the panic
        // below.
        drop(DropOneByOne(Some(other)));
        panic!("ProbeRef expecting {} received a message of an incompatible type", core::any::type_name::<M>())
      },
    }
  }
}

impl<M: Send + 'static> ActorRefImpl<M> for ProbeRef<M> {
  fn tell(&self, message: M) {
    self.actor.tell(ProbeCommand::Message(message));
  }

  fn envelope(&self, message: M) -> Option<Message> {
    self.actor.envelope(ProbeCommand::Message(message))
  }

  fn tell_any(&self, message: ErasedMessage) {
    self.tell(Self::typed(message));
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    self.envelope(Self::typed(message))
  }

  fn path(&self) -> &ActorPath {
    self.actor.path()
  }

  fn uid(&self) -> i32 {
    self.actor.uid()
  }

  fn classic_ref(&self) -> Option<ClassicActorRef> {
    self.actor.classic_ref()
  }
}
