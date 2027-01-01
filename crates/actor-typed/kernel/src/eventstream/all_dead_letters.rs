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

use core::any::Any;

use fraktor_actor_kernel::kernel::message::Message;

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

impl AllDeadLetters {
  /// Returns the kernel event of `event`, a typed view of a dead letter or of a suppressed one.
  ///
  /// Both are one class in Pekko, so the mailbox that turns away an event of the typed stream
  /// knows it as well.
  pub(crate) fn kernel_dead_letter(event: &dyn Any) -> Option<Message> {
    let letter = |letter: &DeadLetter| Message::new(letter.classic().clone());
    let suppressed = |letter: &SuppressedDeadLetter| Message::new(letter.classic().clone());
    match event.downcast_ref::<Self>() {
      | Some(Self::DeadLetter(event)) => Some(letter(event)),
      | Some(Self::SuppressedDeadLetter(event)) => Some(suppressed(event)),
      | Some(Self::Dropped(_) | Self::UnhandledMessage(_)) => None,
      | None => event.downcast_ref().map(letter).or_else(|| event.downcast_ref().map(suppressed)),
    }
  }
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
