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

use core::{num::NonZeroU32, time::Duration};

use super::{JournalFailureBackoff, JournalFailurePolicy, PendingRestart};

fn backoff(min: Duration, max: Duration) -> JournalFailureBackoff {
  JournalFailureBackoff::new(min, max).expect("valid delays")
}

#[test]
fn a_backoff_accepts_only_ordered_positive_delays() {
  let millis = Duration::from_millis;
  assert_eq!(JournalFailureBackoff::new(Duration::ZERO, millis(1)), None);
  assert_eq!(JournalFailureBackoff::new(millis(2), millis(1)), None);
  assert!(JournalFailureBackoff::new(millis(1), millis(1)).is_some());
}

#[test]
fn backoff_delays_double_between_the_minimum_and_the_maximum() {
  let nanos = Duration::from_nanos;
  let ranges =
    [(nanos(1), nanos(1)), (nanos(1), Duration::MAX), (nanos(300), nanos(1_000)), (Duration::MAX, Duration::MAX)];
  for (min, max) in ranges {
    let backoff = backoff(min, max);
    assert_eq!([0, 1].map(|attempt| backoff.delay(attempt)), [min; 2]);
    for attempt in 1..=130 {
      let doubled = backoff.delay(attempt).saturating_mul(2).min(max);
      assert_eq!(backoff.delay(attempt + 1), doubled, "{min:?} {max:?} {attempt}");
    }
    assert_eq!(backoff.delay(u32::MAX), max);
  }
}

#[test]
fn a_backoff_reaches_a_maximum_far_above_the_minimum() {
  let max = Duration::from_secs(10);
  let backoff = backoff(Duration::from_nanos(1), max);
  assert_eq!(backoff.delay(34), Duration::from_nanos(1 << 33));
  assert_eq!([35, 36, u32::MAX].map(|attempt| backoff.delay(attempt)), [max; 3]);
}

#[test]
fn a_failed_write_restarts_only_with_a_backoff_that_allows_it() {
  let second = Duration::from_secs(1);
  let unlimited = backoff(second, second * 3);
  let limited = |max| JournalFailurePolicy::RestartWithBackoff(unlimited.with_max_restarts(max));
  let twice = limited(NonZeroU32::MIN.saturating_add(1));
  let restart = |attempt, delay| Some(PendingRestart { attempt, delay });
  assert_eq!(JournalFailurePolicy::default().next_restart(0, false), None);
  assert_eq!(twice.next_restart(0, true), None);
  assert_eq!(
    [0, 1, 2].map(|restarts| twice.next_restart(restarts, false)),
    [restart(1, second), restart(2, second * 2), None]
  );
  assert_eq!(limited(NonZeroU32::MAX).next_restart(u32::MAX, false), None);
  let forever = JournalFailurePolicy::RestartWithBackoff(unlimited);
  assert_eq!(forever.next_restart(u32::MAX, false), restart(u32::MAX, second * 3));
}
