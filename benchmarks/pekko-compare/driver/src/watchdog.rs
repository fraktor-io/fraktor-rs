// SPDX-License-Identifier: Apache-2.0
//! Detects a trial that hangs. `Watchdog.scala` is the same for the JVM.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering::Relaxed},
    Arc,
  },
  thread::{sleep, spawn},
  time::{Duration, Instant},
};

/// A trial may take as long as it needs, as long as the time between two calls of `progress` stays
/// below the limit.
pub(super) struct Watchdog {
  limit: Duration,
  start: Instant,
  /// The nanoseconds from `start` to the latest progress.
  latest: AtomicU64,
}

impl Watchdog {
  pub fn new(limit: Duration) -> Self {
    Self { limit, start: Instant::now(), latest: AtomicU64::new(0) }
  }

  pub fn progress(&self) {
    self.progress_at(self.start.elapsed());
  }

  fn progress_at(&self, elapsed: Duration) {
    self.latest.store(elapsed.as_nanos() as u64, Relaxed);
  }

  /// The time until the trial counts as stalled, which is zero once it does.
  fn remaining_at(&self, elapsed: Duration) -> Duration {
    let latest = Duration::from_nanos(self.latest.load(Relaxed));
    self.limit.saturating_sub(elapsed.saturating_sub(latest))
  }

  /// Calls `on_stall` once, from a thread of its own, when the trial has stalled.
  pub fn watch(self: &Arc<Self>, on_stall: impl FnOnce() + Send + 'static) {
    let watchdog = Arc::clone(self);
    spawn(move || {
      loop {
        let left = watchdog.remaining_at(watchdog.start.elapsed());
        if left.is_zero() {
          break;
        }
        // Sleeping until the deadline keeps the thread from disturbing the measurement.
        sleep(left);
      }
      on_stall();
    });
  }
}

#[cfg(test)]
#[path = "watchdog_test.rs"]
mod tests;
