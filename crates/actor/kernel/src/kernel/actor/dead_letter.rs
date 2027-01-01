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

//! Dead letter events, their settings, and the shared routing state.

mod all_dead_letters;
mod any_dead_letter;
mod dead_letter_log_limit;
mod dead_letter_settings;
mod dead_letter_suppression;
mod dead_letters_shared;
mod letter_stream;
mod publication;
mod suppressed_dead_letter;

pub use all_dead_letters::AllDeadLetters;
pub use any_dead_letter::AnyDeadLetter;
pub use dead_letter_log_limit::DeadLetterLogLimit;
pub use dead_letter_settings::DeadLetterSettings;
pub use dead_letter_suppression::DeadLetterSuppression;
pub(crate) use dead_letters_shared::DeadLettersShared;
pub use suppressed_dead_letter::SuppressedDeadLetter;

use core::any::Any;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// The event that reports a message which was not delivered.
///
/// Mirrors `org.apache.pekko.actor.DeadLetter`: it carries the message that
/// was not delivered, the actor that sent it, and the actor it was addressed
/// to. The event stream publishes it on the `DeadLetter` channel, which is
/// also a channel of [`AllDeadLetters`].
#[derive(Clone)]
pub struct DeadLetter {
  message: Message,
  sender: ActorRef,
  recipient: ActorRef,
}

impl DeadLetter {
  /// Creates the report of `message`, sent by `sender` to `recipient`.
  pub fn new<M: Any + Send + Sync>(message: M, sender: ActorRef, recipient: ActorRef) -> Self {
    Self { message: Message::new(message), sender, recipient }
  }

  /// Creates the report of an already wrapped `message`.
  ///
  /// Used when a delivery that never reached its actor is handed to the dead
  /// letters handle with its payload intact, as the mailbox clean-up does
  /// with the messages left in a stopped actor's stash or queue.
  pub fn from_message(message: Message, sender: ActorRef, recipient: ActorRef) -> Self {
    Self { message, sender, recipient }
  }

  /// Returns the message that was not delivered.
  pub fn message(&self) -> &Message {
    &self.message
  }

  /// Returns the actor that sent the message.
  pub fn sender(&self) -> &ActorRef {
    &self.sender
  }

  /// Returns the actor the message was addressed to.
  pub fn recipient(&self) -> &ActorRef {
    &self.recipient
  }

  /// Returns the recipient's log class for the test logger's warning.
  #[cfg(feature = "test-support")]
  #[doc(hidden)]
  pub fn recipient_log_class(&self) -> i32 {
    self.recipient.unhandled_log_class()
  }
}
