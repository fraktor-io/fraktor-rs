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

use alloc::{sync::Arc, vec::Vec};

use super::ChunkedMessage;

/// Shares the chunks, because every command clones the state of the controller.
#[derive(Clone)]
pub(super) struct RemainingChunks {
  chunks: Arc<[ChunkedMessage]>,
  sent: usize,
  /// The producer wants a reply once the message is confirmed.
  ack: bool,
}

impl RemainingChunks {
  pub(super) fn new(chunks: Vec<ChunkedMessage>, ack: bool) -> Self {
    Self { chunks: chunks.into(), sent: 0, ack }
  }

  pub(super) fn none() -> Self {
    Self::new(Vec::new(), false)
  }

  pub(super) fn len(&self) -> usize {
    self.chunks.len() - self.sent
  }

  pub(super) fn is_empty(&self) -> bool {
    self.len() == 0
  }

  /// The next chunk, and whether it asks for an `Ack`. Only the last one does
  /// (`ProducerControllerImpl.scala:763`).
  pub(super) fn next(&self) -> Option<(ChunkedMessage, bool)> {
    self.chunks.get(self.sent).map(|chunk| (chunk.clone(), self.ack && chunk.last_chunk))
  }

  /// Leaves the next chunk out, and frees all of them after the last one.
  pub(super) fn advance(&mut self) {
    self.sent += 1;
    if self.is_empty() {
      *self = Self::none();
    }
  }
}
