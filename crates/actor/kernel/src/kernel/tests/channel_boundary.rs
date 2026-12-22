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

//! The kernel tests' shard boundary on a standard-library queue.
//!
//! The kernel does not depend on the adaptor, not even in its tests (#931), so
//! the tests carry their own copy of the standard boundary.

extern crate std;

use crate::kernel::tests::dilated;
use core::time::Duration;
use std::{
  collections::VecDeque,
  io::{self, Write},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc, Condvar, Mutex,
  },
  thread,
  time::Instant,
};

use super::{CondvarSignal, UnwindCatcher};
use crate::kernel::{
  actor::actor_system::ActorSystem,
  executor::ShardBoundary,
  message::{Envelope, Message},
};
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::WakeSignal;

/// Carries the messages that have no mailbox to go to over a
/// standard-library queue, as the standard boundary does.
///
/// A poll that waits for an envelope releases the queue lock while it waits.
///
/// The boundary owns the signal that wakes a thread waiting for work for its
/// system: a post raises it, and so do the system's mailboxes and function
/// references. A poisoned lock still yields its data, because a panic while
/// posting must not lose the messages already queued.
///
/// A counter of the envelopes that were posted but not yet taken answers
/// `has_pending`. It is raised inside the lock that guards `open`, so a post
/// that observes an open boundary and the close that follows cannot interleave
/// and leave a stale count.
use std::process;
use std::sync::MutexGuard;
pub(crate) struct ChannelBoundary {
  queue: Mutex<VecDeque<Envelope>>,
  arrived: Condvar,
  wait_started: Option<mpsc::SyncSender<()>>,
  open: Mutex<bool>,
  pending: AtomicUsize,
  epoch: Instant,
  signal: Arc<CondvarSignal>,
}

impl ChannelBoundary {
  /// Creates an open boundary with an empty queue.
  pub(crate) fn new() -> Self {
    Self {
      queue: Mutex::new(VecDeque::new()),
      arrived: Condvar::new(),
      wait_started: None,
      open: Mutex::new(true),
      pending: AtomicUsize::new(0),
      epoch: Instant::now(),
      signal: Arc::new(CondvarSignal::new()),
    }
  }

  fn lock_queue(&self) -> MutexGuard<'_, VecDeque<Envelope>> {
    self.queue.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn lock_open(&self) -> MutexGuard<'_, bool> {
    self.open.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }

  fn take(&self, envelope: Option<Envelope>) -> Option<Envelope> {
    if envelope.is_some() {
      self.pending.fetch_sub(1, Ordering::AcqRel);
    }
    envelope
  }
}

impl ShardBoundary for ChannelBoundary {
  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    Some(Arc::new(UnwindCatcher))
  }

  fn exit_on_fatal_error(&self) {
    let mut stderr = io::stderr().lock();
    drop(writeln!(stderr, "fraktor: exiting the process after a fatal actor system failure"));
    drop(stderr.flush());
    process::exit(-1);
  }

  fn monotonic_time(&self) -> Option<Duration> {
    Some(self.epoch.elapsed())
  }

  fn post(&self, envelope: Envelope) {
    let open = self.lock_open();
    if !*open {
      return;
    }
    self.pending.fetch_add(1, Ordering::AcqRel);
    self.lock_queue().push_back(envelope);
    self.arrived.notify_one();
    drop(open);
    self.signal.notify();
  }

  fn poll(&self) -> Option<Envelope> {
    let envelope = self.lock_queue().pop_front();
    self.take(envelope)
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    let queue = self.lock_queue();
    if let Some(wait_started) = &self.wait_started {
      wait_started.try_send(()).ok();
    }
    let (mut queue, _) = self
      .arrived
      .wait_timeout_while(queue, max, |queue| queue.is_empty())
      .unwrap_or_else(|poisoned| poisoned.into_inner());
    let envelope = queue.pop_front();
    drop(queue);
    self.take(envelope)
  }

  fn has_pending(&self) -> bool {
    self.pending.load(Ordering::Acquire) > 0
  }

  fn wake_signal(&self) -> Option<Arc<dyn WakeSignal>> {
    let signal: Arc<dyn WakeSignal> = self.signal.clone();
    Some(signal)
  }

  fn close(&self) {
    *self.lock_open() = false;
  }
}

fn poll_while_another_thread_waits(poll: impl FnOnce(&ChannelBoundary) -> Option<Envelope> + Send) {
  const DEADLINE: Duration = Duration::from_secs(10);
  let system = ActorSystem::new("ChannelBoundarySpec", Arc::new(ChannelBoundary::new()));
  let recipient = system.dead_letters();
  let (wait_started, waiting) = mpsc::sync_channel(1);
  let boundary = &ChannelBoundary { wait_started: Some(wait_started), ..ChannelBoundary::new() };

  thread::scope(|scope| {
    let waiter = scope.spawn(|| boundary.poll_within(dilated(Duration::from_secs(60))));
    waiting.recv_timeout(dilated(DEADLINE)).expect("the waiting poll acquires the queue lock");

    let (polled_tx, polled_rx) = mpsc::channel();
    let poller = scope.spawn(move || {
      polled_tx.send(poll(boundary)).expect("the test waits for the poll result");
    });
    let polled = polled_rx.recv_timeout(dilated(DEADLINE));

    boundary.post(Envelope::new(recipient.clone(), Message::new(7_u32), recipient));
    let waited = waiter.join().expect("the waiting thread does not panic");
    poller.join().expect("the polling thread does not panic");

    assert!(polled.expect("the second poll returns within the deadline while the first one waits").is_none());
    let envelope = waited.expect("the waiting poll receives the envelope posted to wake it");
    assert_eq!(envelope.message().downcast_ref::<u32>(), Some(&7));
  });
}

#[test]
fn a_short_poll_within_keeps_its_max_while_another_thread_waits_long() {
  const MAX: Duration = Duration::from_millis(50);

  poll_while_another_thread_waits(|boundary| {
    let started = Instant::now();
    let polled = boundary.poll_within(dilated(MAX));
    assert!(started.elapsed() >= dilated(MAX), "the short poll waits its whole max");
    polled
  });
}

#[test]
fn a_poll_does_not_wait_for_another_thread_that_waits_long() {
  poll_while_another_thread_waits(ChannelBoundary::poll);
}
