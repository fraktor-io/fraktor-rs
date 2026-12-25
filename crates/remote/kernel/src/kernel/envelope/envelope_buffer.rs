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

//! One reusable buffer of an [`EnvelopeBufferPool`](super::EnvelopeBufferPool)
//! (`EnvelopeBufferPool.scala:394-398`).

use alloc::vec::Vec;

/// The bytes of one outgoing frame.
#[derive(Debug)]
pub struct EnvelopeBuffer {
  bytes: Vec<u8>,
  allocated: usize,
}

impl EnvelopeBuffer {
  pub(super) fn allocate(size: usize) -> Self {
    let bytes = Vec::with_capacity(size);
    let allocated = bytes.capacity();
    Self { bytes, allocated }
  }

  /// The bytes written so far.
  #[must_use]
  pub fn bytes(&self) -> &[u8] {
    &self.bytes
  }

  /// The bytes, to append to. Whoever appends keeps to the frame limit of the stream; what goes beyond
  /// the size of the buffer lasts until the buffer is released.
  pub const fn bytes_mut(&mut self) -> &mut Vec<u8> {
    &mut self.bytes
  }

  /// Empties the buffer and gives it the size its pool made it with, as a Pekko buffer never grows.
  pub(super) fn restore(&mut self) {
    self.bytes.clear();
    self.bytes.shrink_to(self.allocated);
  }
}
