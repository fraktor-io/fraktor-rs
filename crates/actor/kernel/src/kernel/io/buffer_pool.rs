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

//! A pool of byte buffers of one size.

use alloc::boxed::Box;
use alloc::vec::Vec;
use core::fmt;
use core::mem::take;

use fraktor_actor_domain::io::{BufferPoolState, BufferReturn, BufferSource};
use fraktor_actor_port::sync::LockFactory;

use super::buffer_allocation_error::BufferAllocationError;
use super::buffer_lease::BufferLease;
use crate::kernel::sync::{Arc, LockCell};

/// The idle buffers, the one released last at the end, and the counts that decide about them.
struct Shelf {
  state: BufferPoolState,
  idle: Vec<Box<[u8]>>,
}

struct Inner {
  buffer_size: usize,
  shelf: LockCell<Shelf>,
}

/// Keeps released buffers for the next lease.
///
/// Mirrors `org.apache.pekko.io.DirectByteBufferPool`. The buffer released last is reused first. The
/// limit, `pekko.io.tcp.direct-buffer-pool-limit` for TCP, bounds the idle buffers and not the leases:
/// [`acquire`](Self::acquire) never waits for a buffer. Clones share one pool.
///
/// Buffers are allocated and freed outside the lock of the pool.
#[derive(Clone)]
pub struct BufferPool {
  inner: Arc<Inner>,
}

impl BufferPool {
  /// Makes an empty pool of buffers of `buffer_size` bytes that keeps at most `limit` idle ones.
  #[must_use]
  pub fn new(buffer_size: usize, limit: usize, locks: &dyn LockFactory) -> Self {
    // Pekko allocates the array of the pool with its full length too, so no release grows it.
    let shelf = Shelf { state: BufferPoolState::new(limit), idle: Vec::with_capacity(limit) };
    Self { inner: Arc::new(Inner { buffer_size, shelf: LockCell::new(locks.new_lock(), "BufferPool::shelf", shelf) }) }
  }

  /// Leases the idle buffer that was released last, or a new one of zeros.
  ///
  /// # Errors
  ///
  /// Returns [`BufferAllocationError`] when no buffer is idle and the memory for a new one is refused.
  /// The pool is then as before the call.
  pub fn acquire(&self) -> Result<BufferLease, BufferAllocationError> {
    let reused = self.inner.shelf.with(|shelf| match shelf.state.acquire() {
      | BufferSource::Reuse => shelf.idle.pop(),
      | BufferSource::Allocate => None,
    });
    let buffer = match reused {
      | Some(buffer) => buffer,
      | None => self.allocate()?,
    };
    Ok(BufferLease::new(buffer, self.clone()))
  }

  /// Ends the pool: frees the idle buffers, and from now on each buffer whose lease ends.
  ///
  /// Pekko leaves both to the garbage collector. The leases that are out stay valid, and a later
  /// [`acquire`](Self::acquire) still allocates. A second call does nothing.
  pub fn shutdown(&self) {
    let idle = self.inner.shelf.with(|shelf| {
      shelf.state.shutdown();
      take(&mut shelf.idle)
    });
    drop(idle);
  }

  /// The size of each buffer in bytes.
  #[must_use]
  pub fn buffer_size(&self) -> usize {
    self.inner.buffer_size
  }

  /// How many buffers are idle.
  #[must_use]
  pub fn idle(&self) -> usize {
    self.inner.shelf.with(|shelf| shelf.state.idle())
  }

  /// How many leases are out.
  #[must_use]
  pub fn checked_out(&self) -> u64 {
    self.inner.shelf.with(|shelf| shelf.state.checked_out())
  }

  /// Takes the buffer of a lease that ends.
  pub(super) fn take_back(&self, buffer: Box<[u8]>) {
    let refused = self.inner.shelf.with(|shelf| match shelf.state.release() {
      | BufferReturn::Cache => {
        shelf.idle.push(buffer);
        None
      },
      | BufferReturn::Drop => Some(buffer),
    });
    drop(refused);
  }

  fn allocate(&self) -> Result<Box<[u8]>, BufferAllocationError> {
    let size = self.inner.buffer_size;
    let mut buffer = Vec::new();
    if buffer.try_reserve_exact(size).is_err() {
      self.inner.shelf.with(|shelf| shelf.state.allocation_failed());
      return Err(BufferAllocationError::new(size));
    }
    buffer.resize(size, 0);
    Ok(buffer.into_boxed_slice())
  }
}

impl fmt::Debug for BufferPool {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter
      .debug_struct("BufferPool")
      .field("buffer_size", &self.inner.buffer_size)
      .field("state", &self.inner.shelf.with(|shelf| shelf.state))
      .finish()
  }
}
