// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Ownership of a framed Artery message across stream boundaries.

use super::{EnvelopeBuffer, EnvelopeBufferPool};
use alloc::vec::Vec;
use fraktor_actor_kernel::kernel::sync::Arc;

/// A length-prefixed frame. Dropping it returns its storage to the originating pool.
pub struct PooledFrame {
  pool: Arc<EnvelopeBufferPool>,
  buffer: Option<EnvelopeBuffer>,
}

impl PooledFrame {
  /// Takes ownership of a buffer from this pool, including its current contents.
  #[must_use]
  pub fn new(pool: Arc<EnvelopeBufferPool>, buffer: EnvelopeBuffer) -> Self {
    Self { pool, buffer: Some(buffer) }
  }

  /// The length prefix, Artery header and serialized payload.
  #[must_use]
  pub fn bytes(&self) -> &[u8] {
    self.buffer.as_ref().map_or(&[], EnvelopeBuffer::bytes)
  }

  pub(crate) fn bytes_mut(&mut self) -> &mut Vec<u8> {
    self.buffer.as_mut().expect("only Drop takes the buffer").bytes_mut()
  }

  pub(crate) fn copy_for_lane(&self) -> Self {
    let mut copy = Self::new(Arc::clone(&self.pool), self.pool.acquire());
    copy.bytes_mut().extend_from_slice(self.bytes());
    copy
  }
}

impl Drop for PooledFrame {
  fn drop(&mut self) {
    if let Some(buffer) = self.buffer.take() {
      self.pool.release(buffer);
    }
  }
}
