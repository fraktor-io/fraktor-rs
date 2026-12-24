// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Conversion between domain state and its snapshot store form.

use fraktor_actor_kernel::kernel::{actor::supervision::ActorError, message::Message};

/// Converts aggregate state `S` to and from the [`Message`] payload stored by a snapshot store.
///
/// Mirrors `org.apache.pekko.persistence.typed.SnapshotAdapter[State]` (`SnapshotAdapter.scala:22-35`).
/// Because [`adapt_to_journal`](Self::adapt_to_journal) borrows `&S`, the aggregate state `S`
/// does not need to implement `Clone` or `Sync`.
pub trait SnapshotAdapter<S>: Send + Sync + 'static {
  /// Returns the snapshot store payload form of `state`.
  fn adapt_to_journal(&self, state: &S) -> Message;

  /// Converts a stored snapshot `payload` back into the domain state `S`.
  ///
  /// # Errors
  ///
  /// Returns [`ActorError`] when `payload` cannot be converted into `S`. Recovery then fails.
  fn adapt_from_journal(&self, payload: &Message) -> Result<S, ActorError>;
}
