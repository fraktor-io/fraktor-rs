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

use fraktor_actor_kernel::kernel::{
  actor::{actor_path::ActorPath, actor_ref::ActorRef as ClassicActorRef},
  message::Message,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  internal::actor_ref::{ActorRefImpl, ErasedMessage},
};

use crate::test_probe::{probe_command::ProbeCommand, probe_message::ProbeMessage};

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
}

impl<M: Send + 'static> ActorRefImpl<M> for ProbeRef<M> {
  fn tell(&self, message: M) {
    self.actor.tell(ProbeCommand::Message(ProbeMessage::Typed(message)));
  }

  fn envelope(&self, message: M) -> Option<Message> {
    self.actor.envelope(ProbeCommand::Message(ProbeMessage::Typed(message)))
  }

  fn tell_any(&self, message: ErasedMessage) {
    self.actor.tell(ProbeCommand::Message(ProbeMessage::from_erased(message)));
  }

  fn envelope_any(&self, message: ErasedMessage) -> Option<Message> {
    self.actor.envelope(ProbeCommand::Message(ProbeMessage::from_erased(message)))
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
