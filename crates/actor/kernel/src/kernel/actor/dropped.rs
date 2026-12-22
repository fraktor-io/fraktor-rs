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

//! A message that an actor received and chose to drop.

use alloc::string::String;
use core::any::Any;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// The event that reports a message an actor dropped on purpose.
///
/// Mirrors `org.apache.pekko.actor.Dropped`: it carries the message, the
/// reason the actor gives for dropping it, the sender, and the actor that
/// dropped it. A report without a sender has no sender, as Pekko's
/// `ActorRef.noSender` (`null`) is, and the log line the dead letter listener
/// writes for it names none.
#[derive(Clone)]
pub struct Dropped {
  message: Message,
  reason: String,
  sender: Option<ActorRef>,
  recipient: ActorRef,
}

impl Dropped {
  /// Creates the report of `message`, sent by `sender` (`None` when it was
  /// sent without one) and dropped by `recipient` for `reason`.
  pub fn new<M: Any + Send + Sync>(message: M, reason: &str, sender: Option<ActorRef>, recipient: ActorRef) -> Self {
    Self { message: Message::new(message), reason: String::from(reason), sender, recipient }
  }

  /// Returns the message that was dropped.
  pub fn message(&self) -> &Message {
    &self.message
  }

  /// Returns why the actor dropped the message.
  pub fn reason(&self) -> &str {
    &self.reason
  }

  /// Returns the actor that sent the message, or `None` when it was sent
  /// without a sender.
  pub fn sender(&self) -> Option<&ActorRef> {
    self.sender.as_ref()
  }

  /// Returns the actor that dropped the message.
  pub fn recipient(&self) -> &ActorRef {
    &self.recipient
  }
}
