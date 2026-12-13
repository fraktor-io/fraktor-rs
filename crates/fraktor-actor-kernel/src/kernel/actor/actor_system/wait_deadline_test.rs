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

//! Unit tests for the limit of a blocking wait.

use core::cell::Cell;
use core::time::Duration;

use fraktor_actor_port::WakeSignal;
use spin::Mutex;

use super::WaitDeadline;

/// A signal that is never raised and records how long each wait asked for.
use alloc::vec::Vec;
struct RecordingSignal {
  waits: Mutex<Vec<Duration>>,
}

impl WakeSignal for RecordingSignal {
  fn notify(&self) {}

  fn wait(&self, max: Duration) -> bool {
    self.waits.lock().push(max);
    false
  }
}

#[test]
fn a_limit_is_the_wait_clock_reading_plus_the_wait() {
  assert_eq!(
    WaitDeadline::from_reading(Some(Duration::from_secs(5)), Duration::from_secs(2)),
    WaitDeadline::At(Duration::from_secs(7))
  );
}

#[test]
fn a_limit_passes_when_the_wait_clock_reaches_it() {
  let deadline = WaitDeadline::At(Duration::from_secs(7));

  assert!(!deadline.passed_at(Some(Duration::from_millis(6_999))));
  assert!(deadline.passed_at(Some(Duration::from_secs(7))));
}

#[test]
fn a_limit_beyond_the_clock_s_range_never_passes() {
  let deadline = WaitDeadline::from_reading(Some(Duration::MAX), Duration::from_nanos(1));

  assert_eq!(deadline, WaitDeadline::Unbounded);
  assert!(!deadline.passed_at(Some(Duration::MAX)));
}

#[test]
fn a_host_without_a_wait_clock_counts_the_limit_as_passed() {
  let deadline = WaitDeadline::from_reading(None, Duration::from_secs(60));

  assert_eq!(deadline, WaitDeadline::NoClock);
  assert!(deadline.passed_at(None));
  assert!(!deadline.drive(|| panic!("a wait that cannot measure its limit does not step"), || false));
}

#[test]
fn a_drive_steps_until_the_wait_completes() {
  let steps = Cell::new(0);

  let completed = WaitDeadline::after(Duration::from_secs(5)).drive(
    || {
      steps.set(steps.get() + 1);
      true
    },
    || steps.get() == 3,
  );

  assert!(completed);
  assert_eq!(steps.get(), 3);
}

#[test]
fn a_drive_that_finds_no_work_ends_when_the_limit_passes() {
  let completed = WaitDeadline::after(Duration::from_millis(10)).drive(|| false, || false);

  assert!(!completed);
}

#[test]
fn a_sleep_toward_a_far_limit_lasts_at_most_a_second() {
  let signal = RecordingSignal { waits: Mutex::new(Vec::new()) };

  WaitDeadline::At(Duration::from_secs(u64::MAX - 10)).pause(Some(&signal), Duration::MAX);
  WaitDeadline::Unbounded.pause(Some(&signal), Duration::MAX);
  WaitDeadline::At(Duration::from_secs(u64::MAX - 10)).pause(Some(&signal), Duration::from_millis(1));

  assert_eq!(*signal.waits.lock(), [Duration::from_secs(1), Duration::from_secs(1), Duration::from_millis(1)]);
}
