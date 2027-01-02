// SPDX-License-Identifier: Apache-2.0
//
// Copyright 2024-2026 IDEO PLUS LLC
// Copyright 2026 The Fraktor Project Authors
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.

use alloc::sync::Arc;
use core::time::Duration;
use std::sync::Mutex;

use fraktor_actor_port::Clock as RealTime;

use super::NanoClock;
use crate::kernel::timing::clock::Clock;

#[derive(Default)]
struct HandClock(Mutex<Duration>);

impl RealTime for HandClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

fn clock_at(time: Duration) -> (Arc<HandClock>, NanoClock) {
  let real_time = Arc::new(HandClock(Mutex::new(time)));
  let clock = NanoClock::new(real_time.clone());
  (real_time, clock)
}

#[test]
fn each_call_reads_the_real_time() {
  let (real_time, clock) = clock_at(Duration::from_nanos(7));
  assert_eq!([clock.current_time(), clock.current_time()], [7, 7]);

  *real_time.0.lock().unwrap() = Duration::from_secs(2);
  assert_eq!(clock.current_time(), 2_000_000_000);
}

#[test]
fn an_earlier_time_may_lie_before_the_first_one() {
  let (_, clock) = clock_at(Duration::from_secs(1));
  assert_eq!(clock.earlier_time(Duration::ZERO), 1_000_000_000);
  assert_eq!(clock.earlier_time(Duration::from_secs(3)), -2_000_000_000);
  assert_eq!(clock.earlier_time(Duration::MAX), 1_000_000_000 - i64::MAX);
}

#[test]
fn the_time_turns_to_the_least_number_after_the_greatest() {
  let (_, clock) = clock_at(Duration::from_nanos(i64::MAX as u64 + 1));
  assert_eq!(clock.current_time(), i64::MIN);
  assert_eq!(clock.earlier_time(Duration::from_nanos(1)), i64::MAX);
}
