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

//! A shard boundary backed by a standard-library queue.

use core::time::Duration;
use std::collections::VecDeque;
use std::io::{self, Write};
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;

use fraktor_actor_port::{Clock, Transport, WakeSignal};

use crate::{condvar::CondvarSignal, drop_one_by_one::DropOneByOne, SystemClock};

use std::process;
use std::sync::MutexGuard;

#[cfg(test)]
#[path = "channel_boundary_test.rs"]
mod tests;

/// Carries the values that have no mailbox to go to over a standard-library
/// queue, without looking inside them.
///
/// The boundary also owns the signal that wakes a thread waiting for work for
/// its system: a post raises it, and so do the system's mailboxes and
/// function references. The values wait in a queue behind a `Mutex`; a
/// poisoned lock still yields its data, because a panic while posting must not
/// lose the values already queued.
///
/// A poll that waits for a value waits on a `Condvar`, which gives the lock up
/// while it waits. A long `poll_within` on one thread therefore does not hold
/// up a `poll` or a shorter `poll_within` on another, and each keeps its own
/// `max` (#1015).
///
/// A counter of the values that were posted but not yet taken answers
/// `has_pending`. It is raised inside the lock that guards `open`, so a post
/// that observes an open boundary and the close that follows cannot interleave
/// and leave a stale count.
///
/// The value type stays generic, so this crate knows nothing of the kernel's
/// envelopes; the crate that assembles the actor system carries them through it
/// (#946, design §2.5).
pub struct ChannelBoundary<E> {
  queue: Mutex<DropOneByOne<VecDeque<E>>>,
  arrived: Condvar,
  open: Mutex<bool>,
  pending: AtomicUsize,
  clock: SystemClock,
  signal: Arc<CondvarSignal>,
}

impl<E> ChannelBoundary<E> {
  /// Creates a boundary whose two ends are held by this one object.
  pub fn new() -> Self {
    Self {
      queue: Mutex::new(DropOneByOne::default()),
      arrived: Condvar::new(),
      open: Mutex::new(true),
      pending: AtomicUsize::new(0),
      clock: SystemClock::new(),
      signal: Arc::new(CondvarSignal::new()),
    }
  }

  /// Returns the signal a post raises, which wakes a thread waiting for work.
  pub fn wake_signal(&self) -> Arc<dyn WakeSignal> {
    let signal: Arc<dyn WakeSignal> = self.signal.clone();
    signal
  }

  /// Returns the platform's monotonic time.
  pub fn monotonic_time(&self) -> Duration {
    self.clock.monotonic()
  }

  /// Exits the process after a fatal failure of the actor system, as the
  /// platform does with a fatal error.
  pub fn exit_on_fatal_error(&self) -> ! {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    process::exit(-1)
  }

  fn lock_queue(&self) -> MutexGuard<'_, DropOneByOne<VecDeque<E>>> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn lock_open(&self) -> MutexGuard<'_, bool> {
    self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn take(&self, item: Option<E>) -> Option<E> {
    if item.is_some() {
      self.pending.fetch_sub(1, Ordering::AcqRel);
    }
    item
  }
}

impl<E> Default for ChannelBoundary<E> {
  fn default() -> Self {
    Self::new()
  }
}

impl<E: Send> Transport<E> for ChannelBoundary<E> {
  fn post(&self, item: E) {
    let open = self.lock_open();
    if !*open {
      return;
    }
    self.pending.fetch_add(1, Ordering::AcqRel);
    self.lock_queue().push_back(item);
    self.arrived.notify_one();
    drop(open);
    self.signal.notify();
  }

  fn poll(&self) -> Option<E> {
    let item = self.lock_queue().pop_front();
    self.take(item)
  }

  // A value that arrives as the wait times out is still taken.
  fn poll_within(&self, max: Duration) -> Option<E> {
    let (mut queue, _) = self
      .arrived
      .wait_timeout_while(self.lock_queue(), max, |queue| queue.is_empty())
      .unwrap_or_else(|poisoned| poisoned.into_inner());
    let item = queue.pop_front();
    drop(queue);
    self.take(item)
  }

  fn has_pending(&self) -> bool {
    self.pending.load(Ordering::Acquire) > 0
  }

  fn close(&self) {
    *self.lock_open() = false;
  }
}
