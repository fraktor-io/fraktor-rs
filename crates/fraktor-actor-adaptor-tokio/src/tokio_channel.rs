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

//! A channel between the shards of a system, backed by tokio's unbounded
//! queue.

use core::time::Duration;
use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex, MutexGuard,
};

use fraktor_actor_port::{Transport, WakeSignal};
use tokio::sync::{
  mpsc::{self, UnboundedReceiver, UnboundedSender},
  Notify,
};

use crate::{
  wait::{block_until, deadline_after},
  TokioSignal,
};

#[cfg(test)]
#[path = "tokio_channel_test.rs"]
mod tests;

/// Carries values over a tokio unbounded queue, without looking inside them.
///
/// The channel also owns the signal that wakes a thread waiting for work for
/// its system: a post raises it.
///
/// The receiving end sits behind a `Mutex` that a poll holds only while it
/// takes a value. A poll that waits for a value waits on a [`Notify`] outside
/// the lock, so a long `poll_within` on one thread does not hold up a `poll`
/// or a shorter `poll_within` on another, and each keeps its own `max`.
///
/// `poll_within` blocks the calling thread and needs no runtime. Do not call
/// it from a worker thread of a runtime: it would stop that worker's tasks.
///
/// The value type stays generic, so this crate knows nothing of the kernel's
/// envelopes (design §2.5).
pub struct TokioChannel<E> {
  sender: UnboundedSender<E>,
  receiver: Mutex<UnboundedReceiver<E>>,
  arrived: Notify,
  pending: AtomicUsize,
  signal: Arc<TokioSignal>,
}

impl<E> TokioChannel<E> {
  /// Creates a channel whose two ends are held by this one object.
  pub fn new() -> Self {
    let (sender, receiver) = mpsc::unbounded_channel();
    Self {
      sender,
      receiver: Mutex::new(receiver),
      arrived: Notify::new(),
      pending: AtomicUsize::new(0),
      signal: Arc::new(TokioSignal::new()),
    }
  }

  /// Returns the signal a post raises, which wakes a thread waiting for work.
  pub fn wake_signal(&self) -> Arc<dyn WakeSignal> {
    self.signal()
  }

  /// Returns the channel's signal for use by an asynchronous waiter.
  pub fn signal(&self) -> Arc<TokioSignal> {
    Arc::clone(&self.signal)
  }

  // A poisoned lock still yields the receiver: a panic while taking a value
  // must not lose the values still queued.
  fn lock_receiver(&self) -> MutexGuard<'_, UnboundedReceiver<E>> {
    self.receiver.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn take(&self) -> Option<E> {
    let item = self.lock_receiver().try_recv().ok();
    if item.is_some() {
      self.pending.fetch_sub(1, Ordering::AcqRel);
    }
    item
  }
}

impl<E> Default for TokioChannel<E> {
  fn default() -> Self {
    Self::new()
  }
}

impl<E: Send> Transport<E> for TokioChannel<E> {
  // The count rises before the send, so a poll that takes the value never
  // sees it at zero. A send refused by a closed channel takes it back.
  fn post(&self, item: E) {
    self.pending.fetch_add(1, Ordering::AcqRel);
    if let Err(rejected) = self.sender.send(item) {
      self.pending.fetch_sub(1, Ordering::AcqRel);
      drop(rejected);
      return;
    }
    self.arrived.notify_waiters();
    self.signal.notify();
  }

  fn poll(&self) -> Option<E> {
    self.take()
  }

  // A value that arrives as the wait times out is still taken.
  fn poll_within(&self, max: Duration) -> Option<E> {
    let deadline = deadline_after(max);
    loop {
      // Created before the queue is read, so a post between the read and the
      // block still completes it.
      let arrived = self.arrived.notified();
      if let Some(item) = self.take() {
        return Some(item);
      }
      if block_until(arrived, deadline).is_none() {
        return self.take();
      }
    }
  }

  fn has_pending(&self) -> bool {
    self.pending.load(Ordering::Acquire) > 0
  }

  fn close(&self) {
    self.lock_receiver().close();
  }
}
