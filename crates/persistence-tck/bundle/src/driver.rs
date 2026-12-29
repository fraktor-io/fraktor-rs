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

//! Shared synchronous poll and asynchronous await driver for Plugin TCK suites.

use std::{
  env,
  sync::{Arc, Condvar, Mutex},
  task::{Wake, Waker},
  time::{Duration, Instant},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::PortFuture;

use crate::TckMode;

#[cfg(test)]
#[path = "driver_test.rs"]
mod tests;

const PENDING_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
const TEST_TIME_FACTOR_ENV: &str = "FRAKTOR_TEST_TIME_FACTOR";

/// Scales `duration` by `FRAKTOR_TEST_TIME_FACTOR`. A missing, malformed, or smaller factor counts as `1.0`.
fn dilated(duration: Duration) -> Duration {
  let factor = env::var(TEST_TIME_FACTOR_ENV)
    .ok()
    .and_then(|raw| raw.parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor >= 1.0)
    .unwrap_or(1.0);
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

#[derive(Default)]
struct WakeLatch {
  notified: Mutex<bool>,
  condvar: Condvar,
}

impl WakeLatch {
  fn notify(&self) {
    {
      let mut notified = self.notified.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
      *notified = true;
    }
    self.condvar.notify_one();
  }

  fn wait_until(&self, deadline: Option<Instant>) -> bool {
    if deadline.is_some_and(|limit| Instant::now() >= limit) {
      return false;
    }
    let mut notified = self.notified.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    while !*notified {
      match deadline {
        | Some(limit) => {
          let remaining = limit.saturating_duration_since(Instant::now());
          if remaining.is_zero() {
            return false;
          }
          let (guard, result) =
            self.condvar.wait_timeout(notified, remaining).unwrap_or_else(|poisoned| poisoned.into_inner());
          notified = guard;
          if result.timed_out() && !*notified {
            return false;
          }
        },
        | None => {
          notified = self.condvar.wait(notified).unwrap_or_else(|poisoned| poisoned.into_inner());
        },
      }
    }
    if deadline.is_some_and(|limit| Instant::now() >= limit) {
      return false;
    }
    *notified = false;
    true
  }
}

impl Wake for WakeLatch {
  fn wake(self: Arc<Self>) {
    self.notify();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.notify();
  }
}

/// Drives a [`PortFuture`] to completion synchronously on the current thread up to `timeout`,
/// returning `None` if the deadline elapses before completion.
#[must_use]
pub fn drive_port_future<F: PortFuture>(future: F, timeout: Duration) -> Option<F::Output> {
  let latch = Arc::new(WakeLatch::default());
  let waker = Waker::from(Arc::clone(&latch));
  let deadline = Instant::now().checked_add(timeout);
  let wait = || if latch.wait_until(deadline) { Ok(()) } else { Err(()) };
  drive(future, &waker, wait).ok()
}

async fn await_port_future<F: PortFuture>(future: F) -> F::Output {
  future.await
}

pub(crate) fn drive_mode<F: PortFuture>(mode: TckMode, future: F) -> F::Output {
  drive_mode_with_timeout(mode, future, dilated(PENDING_WAIT_TIMEOUT))
}

fn drive_mode_with_timeout<F: PortFuture>(mode: TckMode, future: F, timeout: Duration) -> F::Output {
  let latch = Arc::new(WakeLatch::default());
  let waker = Waker::from(Arc::clone(&latch));
  let deadline = Instant::now().checked_add(timeout);
  let wait = || {
    assert!(latch.wait_until(deadline), "pending PortFuture timed out after {timeout:?} before completing");
    Ok::<(), ()>(())
  };
  let output =
    if mode.uses_async_await() { drive(await_port_future(future), &waker, wait) } else { drive(future, &waker, wait) };
  output.expect("TckMode wait closure never fails")
}
