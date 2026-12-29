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

//! A message that a durable queue stores.

use core::fmt;

use super::ConfirmationQualifier;
use crate::delivery::{ChunkedMessage, MessageOrChunk};

/// The fact that a message, or one chunk of it, is to be sent
/// (`DurableProducerQueue.scala:144-196`).
#[derive(Clone, PartialEq)]
pub struct MessageSent<T> {
  /// Sequence number of the message or chunk.
  pub seq_nr: u64,
  /// The message of the producer, or one chunk of it.
  pub message: MessageOrChunk<T>,
  /// Whether the producer wants a reply for this message.
  pub ack: bool,
  /// Qualifier of the consumer that has to confirm the message.
  pub confirmation_qualifier: ConfirmationQualifier,
  /// Milliseconds since the Unix epoch, or 0 on a host without a wall clock.
  pub timestamp_millis: i64,
}

impl<T> MessageSent<T> {
  /// Creates the fact for a message that is not chunked.
  #[must_use]
  pub fn new(
    seq_nr: u64,
    message: T,
    ack: bool,
    confirmation_qualifier: impl Into<ConfirmationQualifier>,
    timestamp_millis: i64,
  ) -> Self {
    let confirmation_qualifier = confirmation_qualifier.into();
    Self { seq_nr, message: MessageOrChunk::Message(message), ack, confirmation_qualifier, timestamp_millis }
  }

  /// Creates the fact for one chunk of a message.
  #[must_use]
  pub fn from_chunked(
    seq_nr: u64,
    chunk: ChunkedMessage,
    ack: bool,
    confirmation_qualifier: impl Into<ConfirmationQualifier>,
    timestamp_millis: i64,
  ) -> Self {
    let confirmation_qualifier = confirmation_qualifier.into();
    Self { seq_nr, message: MessageOrChunk::Chunk(chunk), ack, confirmation_qualifier, timestamp_millis }
  }

  /// Whether the message begins with this part. A message that is not chunked is its own first and
  /// last chunk.
  #[must_use]
  pub const fn is_first_chunk(&self) -> bool {
    self.message.is_first_chunk()
  }

  /// Whether the message ends with this part.
  #[must_use]
  pub const fn is_last_chunk(&self) -> bool {
    self.message.is_last_chunk()
  }

  /// Returns the same message with `qualifier`.
  #[must_use]
  pub fn with_confirmation_qualifier(self, qualifier: impl Into<ConfirmationQualifier>) -> Self {
    Self { confirmation_qualifier: qualifier.into(), ..self }
  }

  /// Returns the same message with `timestamp_millis`.
  #[must_use]
  pub fn with_timestamp_millis(self, timestamp_millis: i64) -> Self {
    Self { timestamp_millis, ..self }
  }
}

/// The text of Pekko's `toString`.
impl<T: fmt::Debug> fmt::Debug for MessageSent<T> {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { seq_nr, message, ack, confirmation_qualifier, timestamp_millis } = self;
    write!(formatter, "MessageSent({seq_nr},{message:?},{ack},{confirmation_qualifier},{timestamp_millis})")
  }
}
