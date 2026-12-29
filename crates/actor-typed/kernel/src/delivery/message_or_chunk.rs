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

//! What a sequenced message carries.

use super::ChunkedMessage;

/// A message of the producer, or one chunk of it (`ConsumerController.scala:142-144`).
///
/// A durable queue stores it in a [`MessageSent`](super::durable_producer_queue::MessageSent).
#[derive(Clone, Debug, PartialEq)]
pub enum MessageOrChunk<T> {
  /// The message itself.
  Message(T),
  /// A part of the serialized message.
  Chunk(ChunkedMessage),
}

impl<T> MessageOrChunk<T> {
  pub(super) const fn is_first_chunk(&self) -> bool {
    match self {
      | Self::Message(_) => true,
      | Self::Chunk(chunk) => chunk.first_chunk,
    }
  }

  pub(super) const fn is_last_chunk(&self) -> bool {
    match self {
      | Self::Message(_) => true,
      | Self::Chunk(chunk) => chunk.last_chunk,
    }
  }
}
