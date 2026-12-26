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

//! Bounded permit pool between `asOutputStream`'s writer and its stage (`Semaphore` of
//! `OutputStreamSourceStage.scala:53`).

use core::{
  mem,
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel_domain::converters::{OutputStreamPermits, PermitAcquisition};

use crate::kernel::{
  error::{StreamDetachedError, StreamError},
  sync::LockCell,
};

struct PermitState {
  permits: OutputStreamPermits,
  waiter: Option<Waker>,
}

/// Counts unfulfilled downstream demand up to `max_buffer` and wakes a waiting writer on release
/// or stage termination.
pub(super) struct PermitPool {
  state: LockCell<PermitState>,
}

impl PermitPool {
  /// Creates a pool initialized with `max_buffer` available permits.
  pub(super) fn new(max_buffer: usize) -> Self {
    Self { state: LockCell::new(PermitState { permits: OutputStreamPermits::new(max_buffer), waiter: None }) }
  }

  /// Acquires one permit or registers `cx.waker()` to be woken when a permit is released or the
  /// stage stops (`tryAcquire`, `OutputStreamSourceStage.scala:85`).
  pub(super) fn poll_acquire(&self, cx: &mut Context<'_>) -> Poll<Result<(), StreamError>> {
    let mut fresh = Some(cx.waker().clone());
    let (ready, previous) = self.state.with(|state| {
      let (permits, acquisition) = state.permits.acquire();
      state.permits = permits;
      match acquisition {
        | PermitAcquisition::Detached => (Some(Err(StreamError::from_error(StreamDetachedError))), None),
        | PermitAcquisition::Acquired => (Some(Ok(())), None),
        | PermitAcquisition::Exhausted => (None, mem::replace(&mut state.waiter, fresh.take())),
      }
    });
    drop(previous);
    drop(fresh);
    ready.map_or(Poll::Pending, Poll::Ready)
  }

  /// Releases one permit after a buffered chunk was pushed downstream (`semaphore.release()`,
  /// `OutputStreamSourceStage.scala:63`).
  pub(super) fn release(&self) {
    let waker = self.state.with(|state| {
      state.permits = state.permits.release();
      state.waiter.take()
    });
    if let Some(waker) = waker {
      waker.wake();
    }
  }

  /// Marks the stage stopped and wakes any waiting writer with [`StreamDetachedError`].
  pub(super) fn stop(&self) {
    let waker = self.state.with(|state| {
      state.permits = state.permits.stop();
      state.waiter.take()
    });
    if let Some(waker) = waker {
      waker.wake();
    }
  }
}
