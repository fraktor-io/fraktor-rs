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

//! A user message on its way to the encoder (`OutboundEnvelope.scala`).

use fraktor_actor_kernel::kernel::sync::Arc;

/// A user message with the paths of its sender and recipient in serialization format
/// (`toSerializationFormat`). A path is shared, so sending to the same actor again copies nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutboundEnvelope<M> {
  sender: Option<Arc<str>>,
  recipient: Option<Arc<str>>,
  message: M,
}

impl<M> OutboundEnvelope<M> {
  /// An envelope without a sender or recipient.
  #[must_use]
  pub const fn new(message: M) -> Self {
    Self { sender: None, recipient: None, message }
  }

  /// This envelope from `sender`.
  #[must_use]
  pub fn with_sender(mut self, sender: Arc<str>) -> Self {
    self.sender = Some(sender);
    self
  }

  /// This envelope to `recipient`.
  #[must_use]
  pub fn with_recipient(mut self, recipient: Arc<str>) -> Self {
    self.recipient = Some(recipient);
    self
  }

  /// The path of the sender; `None` is `noSender`.
  #[must_use]
  pub fn sender(&self) -> Option<&str> {
    self.sender.as_deref()
  }

  /// The path of the recipient.
  #[must_use]
  pub fn recipient(&self) -> Option<&str> {
    self.recipient.as_deref()
  }

  /// The message.
  #[must_use]
  pub const fn message(&self) -> &M {
    &self.message
  }

  pub(crate) fn into_message(self) -> M {
    self.message
  }
}
