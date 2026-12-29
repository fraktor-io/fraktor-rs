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

//! The chunks of a message that a producer controller has not sent yet.

use alloc::{collections::VecDeque, vec::Vec};

use super::MessageOrChunk;

/// The first part stays here while a durable queue stores it. A message that is not chunked is one
/// part.
pub(super) struct RemainingChunks<T> {
  parts: VecDeque<MessageOrChunk<T>>,
  /// The message is the first one for the consumer controller.
  first: bool,
  /// The producer wants a reply once the message is confirmed.
  ack: bool,
}

impl<T> RemainingChunks<T> {
  pub(super) fn new(parts: impl IntoIterator<Item = MessageOrChunk<T>>, first: bool, ack: bool) -> Self {
    Self { parts: parts.into_iter().collect(), first, ack }
  }

  pub(super) const fn none() -> Self {
    Self { parts: VecDeque::new(), first: false, ack: false }
  }

  pub(super) fn len(&self) -> usize {
    self.parts.len()
  }

  pub(super) fn is_empty(&self) -> bool {
    self.parts.is_empty()
  }

  /// The next part, and whether it asks for an `Ack`. Only the last one does
  /// (`ProducerControllerImpl.scala:763`).
  pub(super) fn next(&self) -> Option<(&MessageOrChunk<T>, bool)> {
    self.parts.front().map(|part| (part, self.ack && part.is_last_chunk()))
  }

  /// Takes the next part, whether it is the first one for the consumer controller, and whether it
  /// asks for an `Ack`. Only the first chunk of a message can be marked
  /// (`ProducerControllerImpl.scala:762`).
  pub(super) fn pop_next(&mut self) -> Option<(MessageOrChunk<T>, bool, bool)> {
    let ack = self.next()?.1;
    self.parts.pop_front().map(|part| {
      let first = self.first && part.is_first_chunk();
      (part, first, ack)
    })
  }

  /// Puts the parts that were sent already before the others again.
  pub(super) fn put_back(&mut self, sent: Vec<MessageOrChunk<T>>, first: bool) {
    for part in sent.into_iter().rev() {
      self.parts.push_front(part);
    }
    self.first = first;
  }
}
