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

//! Conversion between domain events and their journal form.

use alloc::{string::String, vec::Vec};

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

/// Converts domain events of type `E` to and from the messages that the journal stores.
///
/// Mirrors `EventAdapter[E, P]` of Pekko's `persistence-typed`. The actor system's serialization
/// registry turns the message into bytes, so only the journal form needs a serializer and has to be
/// `Sync`; `E` itself does not.
pub trait EventAdapter<E>: Send + Sync + 'static {
  /// Returns the journal form of `event`.
  fn adapt_to_journal(&self, event: &E) -> Message;

  /// Returns the manifest stored next to the journal form of `event`.
  fn manifest(&self, _event: &E) -> String {
    String::new()
  }

  /// Returns the domain events that a stored `payload` stands for: none, one, or several.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when `payload` is not a form this adapter wrote. Recovery then fails.
  fn adapt_from_journal(&self, payload: &Message, manifest: &str) -> Result<Vec<E>, ActorError>;
}
