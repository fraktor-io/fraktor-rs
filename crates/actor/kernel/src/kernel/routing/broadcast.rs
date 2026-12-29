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

//! Router envelope that delivers its inner message to all routees.

use core::any::Any;

use crate::kernel::message::Message;

/// Envelope telling a [`Router`](crate::kernel::routing::Router) to deliver
/// the inner message to every routee regardless of the router's routing logic.
///
/// Mirrors `org.apache.pekko.routing.Broadcast`.
#[derive(Clone, Debug)]
pub struct Broadcast(pub Message);

impl Broadcast {
  /// Wraps `message` in a broadcast router envelope.
  pub fn new<M: Any + Send + Sync>(message: M) -> Self {
    Self(Message::new(message))
  }

  /// Wraps an existing [`Message`] in a broadcast router envelope.
  pub fn from_message(message: Message) -> Self {
    Self(message)
  }

  /// Returns a reference to the wrapped [`Message`].
  pub fn message(&self) -> &Message {
    &self.0
  }

  /// Consumes this envelope and returns the wrapped [`Message`].
  pub fn into_message(self) -> Message {
    self.0
  }
}
