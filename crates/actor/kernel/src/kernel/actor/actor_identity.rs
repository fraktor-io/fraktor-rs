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

//! The automatic reply to an `Identify` request.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// The reply to [`Identify`](super::Identify).
///
/// Mirrors `org.apache.pekko.actor.ActorIdentity(correlationId, ref)`: it
/// carries the identifier the request attached and the actor that answered,
/// or `None` when no actor was found.
use core::any::Any;
#[derive(Clone, Debug)]
pub struct ActorIdentity {
  correlation_id: Message,
  actor_ref: Option<ActorRef>,
}

impl ActorIdentity {
  /// Creates the reply to `correlation_id`, naming `actor_ref` as the
  /// identified actor, or `None` when nothing matched.
  pub fn new<T: Any + Send + Sync>(correlation_id: T, actor_ref: Option<ActorRef>) -> Self {
    Self { correlation_id: Message::new(correlation_id), actor_ref }
  }

  /// Creates the reply from an already wrapped `correlation_id`.
  pub fn from_message(correlation_id: Message, actor_ref: Option<ActorRef>) -> Self {
    Self { correlation_id, actor_ref }
  }

  /// Returns the identifier copied from the `Identify` request.
  pub fn correlation_id(&self) -> &Message {
    &self.correlation_id
  }

  /// Returns the identified actor, or `None` when no actor matched.
  pub fn actor_ref(&self) -> Option<&ActorRef> {
    self.actor_ref.as_ref()
  }
}
