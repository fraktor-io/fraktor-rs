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

use core::time::Duration;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

#[cfg(test)]
#[path = "known_ops_in_timespan_timer_test.rs"]
mod tests;

struct KnownOpsInTimespanTimerInner {
  expected_ops: i64,
  started: Instant,
  started_epoch_nanos: i64,
  stopped_elapsed_nanos: Mutex<Option<i64>>,
}

/// Timer measuring elapsed duration and throughput for a known number of operations.
#[derive(Clone)]
pub struct KnownOpsInTimespanTimer {
  inner: Arc<KnownOpsInTimespanTimerInner>,
}

impl KnownOpsInTimespanTimer {
  /// Starts a new timer expecting `expected_ops` operations.
  pub fn new(expected_ops: i64) -> Self {
    let started = Instant::now();
    let started_epoch_nanos = epoch_nanos_at(SystemTime::now());
    Self {
      inner: Arc::new(KnownOpsInTimespanTimerInner {
        expected_ops,
        started,
        started_epoch_nanos,
        stopped_elapsed_nanos: Mutex::new(None),
      }),
    }
  }

  /// Stops the timer once, capturing the elapsed nanoseconds.
  ///
  /// Returns `true` on the first stop call and `false` on subsequent calls.
  pub fn stop(&self) -> bool {
    let mut stopped = self.inner.stopped_elapsed_nanos.lock().unwrap_or_else(|e| e.into_inner());
    if stopped.is_some() {
      return false;
    }
    let elapsed = duration_nanos_saturating(self.inner.started.elapsed());
    *stopped = Some(elapsed);
    true
  }

  /// Returns the expected operation count.
  pub fn count(&self) -> i64 {
    self.inner.expected_ops
  }

  /// Returns the captured elapsed nanoseconds when stopped, or the negated start epoch
  /// nanoseconds when still running.
  pub fn elapsed(&self) -> i64 {
    let stopped = self.inner.stopped_elapsed_nanos.lock().unwrap_or_else(|e| e.into_inner());
    match *stopped {
      | Some(elapsed) => elapsed,
      | None => 0_i64.wrapping_sub(self.inner.started_epoch_nanos),
    }
  }

  /// Returns the average duration per operation in nanoseconds.
  pub fn avg_duration_nanos(&self) -> i64 {
    average_nanos(self.elapsed(), self.inner.expected_ops)
  }

  /// Returns the throughput in operations per second.
  pub fn ops_per_second(&self) -> f64 {
    operations_per_second(self.elapsed(), self.inner.expected_ops)
  }

  pub(super) fn snapshot_fields(&self) -> (i64, i64, f64, i64) {
    let elapsed = self.elapsed();
    let ops = self.inner.expected_ops;
    (ops, elapsed, operations_per_second(elapsed, ops), average_nanos(elapsed, ops))
  }
}

fn epoch_nanos_at(time: SystemTime) -> i64 {
  match time.duration_since(UNIX_EPOCH) {
    | Ok(duration) => duration_nanos_saturating(duration),
    | Err(_) => 0,
  }
}

fn duration_nanos_saturating(duration: Duration) -> i64 {
  i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
}

fn average_nanos(elapsed: i64, ops: i64) -> i64 {
  (elapsed as f64 / ops as f64) as i64
}

pub(super) fn operations_per_second(elapsed: i64, ops: i64) -> f64 {
  (ops as f64) / ((elapsed as f64) / 1_000_000_000.0)
}
