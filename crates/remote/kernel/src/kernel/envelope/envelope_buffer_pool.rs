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

//! The pool of outgoing envelope buffers (`EnvelopeBufferPool.scala:34-58`).

use alloc::{boxed::Box, collections::VecDeque};

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_remote_kernel_domain::framing::{FrameLength, FrameLimits, StreamId};

use super::EnvelopeBuffer;
use crate::kernel::sync::LockCell;

/// Keeps up to a fixed number of buffers for reuse. Connections share it through an `Arc`.
///
/// [`Self::acquire`] never waits for a buffer: it allocates one when none is left. Buffers beyond the
/// limit are freed when they come back.
///
/// A stream frame keeps its originating pool until deserialization, cancellation or rejection.
/// Standalone connection decoders can also lend their own storage (`TcpFraming.scala:134-140`).
pub struct EnvelopeBufferPool {
  buffer_size: usize,
  maximum_buffers: usize,
  available: LockCell<VecDeque<EnvelopeBuffer>>,
}

impl EnvelopeBufferPool {
  pub(crate) const fn payload_limit(&self) -> usize {
    self.buffer_size.saturating_sub(FrameLength::WIDTH)
  }

  /// Number of reusable buffers currently held by the pool.
  #[must_use]
  pub fn available(&self) -> usize {
    self.available.with(|buffers| buffers.len())
  }

  /// `buffer-pool-size` of `reference.conf:894`.
  pub const DEFAULT_BUFFERS: usize = 128;
  /// `large-buffer-pool-size` of `reference.conf:910`.
  pub const DEFAULT_LARGE_BUFFERS: usize = 32;

  /// An empty pool of at most `maximum_buffers` buffers, behind a spin lock. Each buffer has room for an
  /// envelope of `maximum_payload` bytes and for the length that precedes it on the wire.
  #[must_use]
  pub fn new(maximum_payload: usize, maximum_buffers: usize) -> Self {
    Self::with_lock(maximum_payload, maximum_buffers, SpinLockFactory.new_lock())
  }

  /// As [`Self::new`], behind `lock`. A transport with several threads passes a lock of its adaptor.
  #[must_use]
  pub fn with_lock(maximum_payload: usize, maximum_buffers: usize, lock: Box<dyn RawLock>) -> Self {
    Self {
      buffer_size: maximum_payload.saturating_add(FrameLength::WIDTH),
      maximum_buffers,
      available: LockCell::new(lock, VecDeque::with_capacity(maximum_buffers)),
    }
  }

  /// The pool that Pekko creates for connections of `stream` (`ArteryTransport.scala:366-372`).
  #[must_use]
  pub fn for_stream(stream: StreamId, limits: FrameLimits) -> Self {
    let buffers = match stream {
      | StreamId::Large => Self::DEFAULT_LARGE_BUFFERS,
      | StreamId::Control | StreamId::Ordinary => Self::DEFAULT_BUFFERS,
    };
    Self::new(limits.limit_for(stream).min(i32::MAX as u32) as usize, buffers)
  }

  /// An empty buffer: a returned one if there is any, otherwise a new one.
  pub fn acquire(&self) -> EnvelopeBuffer {
    let reused = self.available.with(VecDeque::pop_front);
    reused.unwrap_or_else(|| EnvelopeBuffer::allocate(self.buffer_size))
  }

  /// Takes `buffer` back and empties it, or frees it when the pool is full.
  pub fn release(&self, mut buffer: EnvelopeBuffer) {
    buffer.restore();
    let refused = self.available.with(|available| {
      if available.len() < self.maximum_buffers {
        available.push_back(buffer);
        None
      } else {
        Some(buffer)
      }
    });
    // Freed here, outside the lock.
    drop(refused);
  }
}
