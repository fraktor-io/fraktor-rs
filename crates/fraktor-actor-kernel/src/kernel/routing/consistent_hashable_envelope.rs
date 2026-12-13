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

//! Envelope that attaches a consistent hash key to a wrapped message.

use crate::kernel::message::Message;
use crate::kernel::routing::{ConsistentHashKey, ConsistentHashable};

/// Wraps a message with a consistent hash key; the router strips the envelope
/// before delivering the inner message to the selected routee.
///
/// Mirrors `org.apache.pekko.routing.ConsistentHashingRouter.ConsistentHashableEnvelope`
/// (`ConsistentHashing.scala:64-72`).
#[derive(Clone)]
pub struct ConsistentHashableEnvelope {
  message: Message,
  hash_key: ConsistentHashKey,
}

impl ConsistentHashableEnvelope {
  /// Creates an envelope wrapping `payload` with `hash_key`.
  #[must_use]
  pub fn new<M: Send + Sync + 'static>(payload: M, hash_key: impl Into<ConsistentHashKey>) -> Self {
    Self { message: Message::new(payload), hash_key: hash_key.into() }
  }

  /// Creates an envelope wrapping an existing [`Message`] with `hash_key`.
  #[must_use]
  pub fn from_message(message: Message, hash_key: impl Into<ConsistentHashKey>) -> Self {
    Self { message, hash_key: hash_key.into() }
  }

  /// Returns the wrapped message.
  #[must_use]
  pub fn message(&self) -> &Message {
    &self.message
  }

  /// Returns the consistent hash key.
  #[must_use]
  pub fn hash_key(&self) -> &ConsistentHashKey {
    &self.hash_key
  }
}

impl ConsistentHashable for ConsistentHashableEnvelope {
  fn consistent_hash_key(&self) -> ConsistentHashKey {
    self.hash_key.clone()
  }
}
