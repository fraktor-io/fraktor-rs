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

//! Overflow strategy for a classic persistent actor's internal stash
//! (`Eventsourced.scala:222-235`, `Persistence.scala:253-261`, `reference.conf:23`).

use core::fmt;

use fraktor_actor_kernel::kernel::message::Message;

/// Action taken when a classic persistent actor's internal stash exceeds its capacity.
///
/// Mirrors Pekko's `StashOverflowStrategy`:
/// - `ThrowOverflowExceptionStrategy` (default in `reference.conf:23`),
/// - `DiscardToDeadLetterStrategy`, and
/// - `ReplyToStrategy(response)`.
#[derive(Clone)]
pub enum InternalStashOverflowStrategy {
  /// Fails the actor with `StashError::Overflow`.
  ThrowOverflowException,
  /// Discards the overflowing message to `deadLetters` and keeps the actor running.
  DiscardToDeadLetter,
  /// Replies to the sender of the overflowing message with the configured response and keeps the
  /// actor running.
  ReplyTo(Message),
}

impl fmt::Debug for InternalStashOverflowStrategy {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ThrowOverflowException => f.write_str("ThrowOverflowException"),
      | Self::DiscardToDeadLetter => f.write_str("DiscardToDeadLetter"),
      | Self::ReplyTo(_) => f.write_str("ReplyTo(..)"),
    }
  }
}
