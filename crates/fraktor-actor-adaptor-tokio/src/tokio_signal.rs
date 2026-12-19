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

use fraktor_actor_port::{AsyncWakeSignal, WakeSignal};
use tokio::sync::Notify;

use crate::wait::{block_until, deadline_after};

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
/// a worker thread of a runtime: it would stop that worker's tasks.
use tokio::time::timeout;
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
    let deadline = deadline_after(max);
    loop {
      // Created before the flag is read, so a notify between the read and
      // the block still completes it.
      let notified = self.notify.notified();
      if self.raised.swap(false, Ordering::SeqCst) {
        return true;
      }
      if block_until(notified, deadline).is_none() {
        return self.raised.swap(false, Ordering::SeqCst);
      }
    }
  }
}

impl AsyncWakeSignal for TokioSignal {
  async fn wait_async(&self, limit: Option<Duration>) {
    if let Some(limit) = limit {
      timeout(limit, self.next_notification()).await.ok();
    } else {
      self.next_notification().await;
    }
  }
}
