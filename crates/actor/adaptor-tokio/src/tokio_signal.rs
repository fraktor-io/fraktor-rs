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

//! Tokio's wake signal: a flag and a `Notify`.

use core::time::Duration;
use std::sync::atomic::{AtomicBool, Ordering};

use fraktor_actor_port::timed_wait::{CannotBlock, WaitOutcome};
use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Notify;
use tokio::task::block_in_place;

use crate::wait::{deadline_after, poll_within};

use tokio::time::timeout;

#[cfg(test)]
#[path = "tokio_signal_test.rs"]
mod tests;

/// A [`WakeSignal`] whose waiter sleeps on a tokio [`Notify`].
///
/// The flag stays raised until a wait takes it, so a `notify` before the wait
/// is not lost. A `notify` wakes every waiter, and the first to take the flag
/// returns `true`.
///
/// `wait` blocks the calling thread and needs no runtime. Do not call it from
/// a worker thread of a runtime: it would stop that worker's tasks. There,
/// `wait_timeout` hands them to another thread first.
#[derive(Debug, Default)]
pub struct TokioSignal {
  raised: AtomicBool,
  notify: Notify,
}

impl TokioSignal {
  /// Creates a signal that is not raised.
  pub fn new() -> Self {
    Self::default()
  }

  async fn next_notification(&self) {
    loop {
      let notified = self.notify.notified();
      if self.raised.swap(false, Ordering::SeqCst) {
        return;
      }
      notified.await;
    }
  }
}

impl WakeSignal for TokioSignal {
  fn notify(&self) {
    self.raised.store(true, Ordering::SeqCst);
    self.notify.notify_waiters();
  }

  fn wait(&self, max: Duration) -> bool {
    poll_within(&self.notify, deadline_after(max), || self.raised.swap(false, Ordering::SeqCst).then_some(())).is_some()
  }

  /// Waits inside [`block_in_place`] on a multi-thread runtime, so another
  /// thread runs the tasks of a worker that waits here. A current-thread
  /// runtime has no other thread for them, so its handle is refused. A signal
  /// that is already raised is taken on any thread.
  ///
  /// # Panics
  ///
  /// Panics inside a `LocalSet` on a multi-thread runtime when the signal is
  /// not raised, as [`block_in_place`] does.
  fn wait_timeout(&self, limit: Duration) -> Result<WaitOutcome, CannotBlock> {
    if self.raised.swap(false, Ordering::SeqCst) {
      return Ok(WaitOutcome::Signaled);
    }
    let raised = match Handle::try_current().map(|handle| handle.runtime_flavor()) {
      | Ok(RuntimeFlavor::CurrentThread) => return Err(CannotBlock),
      | Ok(_) => block_in_place(|| self.wait(limit)),
      | Err(_) => self.wait(limit),
    };
    Ok(if raised { WaitOutcome::Signaled } else { WaitOutcome::TimedOut })
  }
}

impl AsyncWakeSignal for TokioSignal {
  async fn wait_async(&self, limit: Option<Duration>) {
    if let Some(limit) = limit {
      // The wait ends at the signal or at the limit, and the caller reads what is due after both.
      match timeout(limit, self.next_notification()).await {
        | Ok(()) | Err(_) => {},
      }
    } else {
      self.next_notification().await;
    }
  }
}
