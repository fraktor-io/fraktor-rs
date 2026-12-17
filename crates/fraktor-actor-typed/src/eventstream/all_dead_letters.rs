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

//! Supertype covering every dead-letter event on the typed event stream.

use crate::eventstream::{DeadLetter, Dropped, SuppressedDeadLetter, UnhandledMessage};

/// Supertype of every dead-letter event delivered on the typed event stream.
///
/// Mirrors `org.apache.pekko.actor.AllDeadLetters`, the sealed trait extended
/// by [`DeadLetter`], [`Dropped`], [`SuppressedDeadLetter`], and
/// [`UnhandledMessage`]. A subscriber of `AllDeadLetters` receives all four
/// event kinds without declaring subclass links manually.
#[derive(Clone, Debug)]
pub enum AllDeadLetters {
  /// A message that could not be delivered to its recipient.
  DeadLetter(DeadLetter),
  /// A message that an actor discarded.
  Dropped(Dropped),
  /// A suppressed undeliverable message kept out of the dead-letter log.
  SuppressedDeadLetter(SuppressedDeadLetter),
  /// A message that an actor left unhandled.
  UnhandledMessage(UnhandledMessage),
}

impl From<DeadLetter> for AllDeadLetters {
  fn from(event: DeadLetter) -> Self {
    Self::DeadLetter(event)
  }
}

impl From<Dropped> for AllDeadLetters {
  fn from(event: Dropped) -> Self {
    Self::Dropped(event)
  }
}

impl From<SuppressedDeadLetter> for AllDeadLetters {
  fn from(event: SuppressedDeadLetter) -> Self {
    Self::SuppressedDeadLetter(event)
  }
}

impl From<UnhandledMessage> for AllDeadLetters {
  fn from(event: UnhandledMessage) -> Self {
    Self::UnhandledMessage(event)
  }
}
