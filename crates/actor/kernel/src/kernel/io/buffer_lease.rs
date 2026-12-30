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

//! A buffer that is out of its pool.

use alloc::boxed::Box;
use core::fmt;
use core::mem::take;
use core::ops::{Deref, DerefMut};

use super::buffer_pool::BufferPool;

/// A buffer that is out of its [`BufferPool`], and goes back once, by [`release`](Self::release) or by
/// its drop.
///
/// Pekko asks the caller of `acquire` to call `release(buf)`. The lease owns the buffer, so it can go
/// back neither twice nor while it is still in use. A reused buffer keeps the bytes that the last lease
/// left, as in Pekko, which resets only the positions.
pub struct BufferLease {
  buffer: Box<[u8]>,
  pool: BufferPool,
}

impl BufferLease {
  pub(super) const fn new(buffer: Box<[u8]>, pool: BufferPool) -> Self {
    Self { buffer, pool }
  }

  /// Gives the buffer back to its pool.
  pub fn release(self) {
    drop(self);
  }
}

impl Deref for BufferLease {
  type Target = [u8];

  fn deref(&self) -> &[u8] {
    &self.buffer
  }
}

impl DerefMut for BufferLease {
  fn deref_mut(&mut self) -> &mut [u8] {
    &mut self.buffer
  }
}

impl Drop for BufferLease {
  fn drop(&mut self) {
    self.pool.take_back(take(&mut self.buffer));
  }
}

impl fmt::Debug for BufferLease {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("BufferLease").field("len", &self.buffer.len()).finish_non_exhaustive()
  }
}
