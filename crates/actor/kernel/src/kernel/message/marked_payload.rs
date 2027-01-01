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

//! A payload that says more about its message than the message itself does.

use alloc::boxed::Box;
use core::any::{Any, TypeId};
use core::fmt;

use super::{Message, MessageKind, MessageTransport, Payload};
use crate::kernel::routing::consistent_hashing::ConsistentHashKey;
#[cfg(target_has_atomic = "ptr")]
use crate::kernel::sync::Arc;

/// What a [`MarkedPayload`] says about the message inside.
pub(super) enum Mark {
  /// The check of a management message read it back, and it is no management message itself.
  ///
  /// Only the router asks for it: `RoutedActorCell.sendMessage` classifies the message before the
  /// cell of the head reads it back (`routing/RoutedActorCell.scala:145-150`). It holds for that one
  /// send, and [the next one](Message::without_routing_head) takes it off (#3738).
  RoutingHead,
  /// It was made from this dead letter, the event that its subscriber listens to.
  ///
  /// Only the dead letters ask for it: in Pekko the refused message is the event itself
  /// (`event/EventStream.scala:51-54`, `dispatch/Mailbox.scala:436-450`, `dispatch/Mailboxes.scala:69-72`).
  DeadLetterEvent(Message),
}

/// A message with a mark. It answers as the message inside, so nobody else sees it.
pub(super) struct MarkedPayload {
  message: Message,
  mark: Mark,
}

impl MarkedPayload {
  pub(super) const fn new(message: Message, mark: Mark) -> Self {
    Self { message, mark }
  }
}

impl Payload for MarkedPayload {
  fn is_for_routing_head(&self) -> bool {
    matches!(self.mark, Mark::RoutingHead) || self.message.is_for_routing_head()
  }

  fn without_routing_head(&self) -> Option<Message> {
    match &self.mark {
      | Mark::RoutingHead => Some(self.message.clone().without_routing_head()),
      | Mark::DeadLetterEvent(event) => {
        let message = self.message.payload.without_routing_head()?;
        Some(message.marked(Mark::DeadLetterEvent(event.clone())))
      },
    }
  }

  fn dead_letter_event(&self) -> Option<&Message> {
    match &self.mark {
      | Mark::DeadLetterEvent(event) => Some(event),
      | Mark::RoutingHead => self.message.payload.dead_letter_event(),
    }
  }

  fn payload_type_id(&self) -> TypeId {
    self.message.payload.payload_type_id()
  }

  fn transport(&self) -> Option<&dyn MessageTransport> {
    self.message.payload.transport()
  }

  fn kind(&self) -> MessageKind {
    self.message.payload.kind()
  }

  fn marker_type_id(&self) -> TypeId {
    self.message.payload.marker_type_id()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    self.message.payload.receive_timeout_type_id()
  }

  fn type_name(&self) -> &'static str {
    self.message.payload.type_name()
  }

  fn unwrapped_type_name(&self) -> &'static str {
    self.message.payload.unwrapped_type_name()
  }

  fn as_any(&self) -> Option<&dyn Any> {
    self.message.payload.as_any()
  }

  fn as_any_mut(&mut self) -> Option<&mut dyn Any> {
    self.message.payload_mut().and_then(Payload::as_any_mut)
  }

  #[cfg(target_has_atomic = "ptr")]
  fn into_erased(self: Arc<Self>) -> Result<Box<dyn Any + Send + Sync>, Arc<dyn Payload>> {
    if Arc::strong_count(&self.message.payload) != 1 {
      return Err(self);
    }
    match Arc::try_unwrap(self) {
      | Ok(Self { message, mark }) => {
        message.payload.into_erased().map_err(|payload| Arc::new(Self { message: Message { payload }, mark }) as _)
      },
      | Err(shared) => Err(shared),
    }
  }

  fn take_into(&mut self, slot: &mut dyn Any) -> bool {
    self.message.payload_mut().is_some_and(|payload| payload.take_into(slot))
  }

  fn take_erased(&mut self) -> Option<Box<dyn Any + Send + Sync>> {
    self.message.payload_mut().and_then(Payload::take_erased)
  }

  fn fmt_display(&self, formatter: &mut fmt::Formatter<'_>) -> Option<fmt::Result> {
    self.message.payload.fmt_display(formatter)
  }

  fn has_display(&self) -> bool {
    self.message.payload.has_display()
  }

  fn consistent_hash_key(&self) -> Option<ConsistentHashKey> {
    self.message.payload.consistent_hash_key()
  }
}
