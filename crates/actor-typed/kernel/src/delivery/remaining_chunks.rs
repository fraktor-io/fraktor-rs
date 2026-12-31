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

use fraktor_actor_kernel::kernel::collections::drop_one_by_one::DropOneByOne;

use super::MessageOrChunk;

/// The first part stays here while a durable queue stores it. A message that is not chunked is one
/// part.
pub(super) struct RemainingChunks<T> {
  parts: DropOneByOne<VecDeque<MessageOrChunk<T>>>,
  /// The producer wants a reply once the message is confirmed.
  ack: bool,
}

impl<T> RemainingChunks<T> {
  pub(super) fn new(parts: impl IntoIterator<Item = MessageOrChunk<T>>, ack: bool) -> Self {
    let mut remaining = Self { ack, ..Self::none() };
    remaining.parts.extend(parts);
    remaining
  }

  pub(super) const fn none() -> Self {
    Self { parts: DropOneByOne(VecDeque::new()), ack: false }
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

  /// Takes the next part and its acknowledgement flag.
  pub(super) fn pop_next(&mut self) -> Option<(MessageOrChunk<T>, bool)> {
    let ack = self.next()?.1;
    self.parts.pop_front().map(|part| (part, ack))
  }

  /// Puts the parts that were sent already before the others again.
  pub(super) fn put_back(&mut self, sent: Vec<MessageOrChunk<T>>) {
    for part in sent.into_iter().rev() {
      self.parts.push_front(part);
    }
  }
}
