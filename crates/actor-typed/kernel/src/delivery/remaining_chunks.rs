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

use super::ChunkedMessage;

pub(super) struct RemainingChunks {
  chunks: VecDeque<ChunkedMessage>,
  /// The producer wants a reply once the message is confirmed.
  ack: bool,
}

impl RemainingChunks {
  pub(super) fn new(chunks: Vec<ChunkedMessage>, ack: bool) -> Self {
    Self { chunks: chunks.into(), ack }
  }

  pub(super) const fn none() -> Self {
    Self { chunks: VecDeque::new(), ack: false }
  }

  pub(super) fn len(&self) -> usize {
    self.chunks.len()
  }

  pub(super) fn is_empty(&self) -> bool {
    self.chunks.is_empty()
  }

  /// Takes the next chunk, and whether it asks for an `Ack`. Only the last one does
  /// (`ProducerControllerImpl.scala:763`).
  pub(super) fn pop_next(&mut self) -> Option<(ChunkedMessage, bool)> {
    self.chunks.pop_front().map(|chunk| {
      let ack = self.ack && chunk.last_chunk;
      (chunk, ack)
    })
  }
}
