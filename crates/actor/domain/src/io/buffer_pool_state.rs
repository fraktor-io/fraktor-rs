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

//! The counts by which a buffer pool decides to reuse, allocate, cache or free.

use super::{BufferReturn, BufferSource};

#[cfg(test)]
#[path = "buffer_pool_state_test.rs"]
mod tests;

/// The counts of a buffer pool.
///
/// Mirrors the decisions of `org.apache.pekko.io.DirectByteBufferPool`. The limit bounds the idle
/// buffers only, not the leases that are out. The pool holds the buffers and carries out what these
/// methods answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferPoolState {
  limit: usize,
  idle: usize,
  checked_out: u64,
  is_shutdown: bool,
}

impl BufferPoolState {
  /// A pool that keeps at most `limit` idle buffers and has none yet.
  #[must_use]
  pub const fn new(limit: usize) -> Self {
    Self { limit, idle: 0, checked_out: 0, is_shutdown: false }
  }

  /// Counts a new lease and answers where its buffer comes from.
  pub const fn acquire(&mut self) -> BufferSource {
    self.checked_out = self.checked_out.saturating_add(1);
    if self.idle > 0 {
      self.idle -= 1;
      BufferSource::Reuse
    } else {
      BufferSource::Allocate
    }
  }

  /// Takes back the lease of an [`acquire`](Self::acquire) whose allocation failed.
  pub const fn allocation_failed(&mut self) {
    self.checked_out = self.checked_out.saturating_sub(1);
  }

  /// Ends a lease and answers what happens to its buffer.
  pub const fn release(&mut self) -> BufferReturn {
    self.checked_out = self.checked_out.saturating_sub(1);
    if !self.is_shutdown && self.idle < self.limit {
      self.idle += 1;
      BufferReturn::Cache
    } else {
      BufferReturn::Drop
    }
  }

  /// Ends the pool and answers how many idle buffers it frees. The leases that are out stay valid.
  pub const fn shutdown(&mut self) -> usize {
    let freed = self.idle;
    self.is_shutdown = true;
    self.idle = 0;
    freed
  }

  /// How many buffers are idle.
  #[must_use]
  pub const fn idle(&self) -> usize {
    self.idle
  }

  /// How many leases are out.
  #[must_use]
  pub const fn checked_out(&self) -> u64 {
    self.checked_out
  }
}
