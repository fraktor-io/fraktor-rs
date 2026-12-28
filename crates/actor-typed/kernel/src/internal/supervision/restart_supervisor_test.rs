// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::time::Duration;

use super::RestartSupervisor;
use crate::{
  behavior::{BackoffSupervisorStrategy, Behaviors},
  internal::supervision::{FailureMatcher, SupervisorDecision},
};

fn backoff(min_backoff: Duration, max_backoff: Duration, random_factor: f64) -> RestartSupervisor<()> {
  let strategy = BackoffSupervisorStrategy::new(min_backoff, max_backoff, random_factor);
  RestartSupervisor::backoff(Behaviors::empty(), FailureMatcher::any(), &strategy)
}

fn base_nanos(restart_count: u32, min_backoff: Duration, max_backoff: Duration) -> u64 {
  SupervisorDecision::capped_exponential_backoff_nanos(
    restart_count,
    u64::try_from(min_backoff.as_nanos()).unwrap_or(u64::MAX),
    u64::try_from(max_backoff.as_nanos()).unwrap_or(u64::MAX),
  )
}

#[test]
fn a_zero_random_factor_keeps_the_base_delay() {
  let (min, max) = (Duration::from_millis(100), Duration::from_secs(10));
  let supervisor = backoff(min, max, 0.0);
  for jitter in [0.0, 0.5, 0.999] {
    assert_eq!(supervisor.calculate_backoff_delay(2, jitter), Duration::from_nanos(base_nanos(2, min, max)));
  }
}

#[test]
fn the_jittered_delay_is_never_below_the_base_delay() {
  let (min, max) = (Duration::from_millis(100), Duration::from_secs(10));
  for random_factor in [0.2, 2.0, 23.0] {
    let supervisor = backoff(min, max, random_factor);
    for restart_count in [0, 3, 10] {
      let base = base_nanos(restart_count, min, max);
      for jitter in [0.0, 0.25, 0.5, 0.999] {
        let delay = supervisor.calculate_backoff_delay(restart_count, jitter);
        assert!(delay >= Duration::from_nanos(base), "{delay:?} < {base} ns at factor {random_factor}");
      }
    }
  }
}

#[test]
fn the_jitter_multiplies_the_base_delay_and_may_exceed_the_max_backoff() {
  // `Supervision.scala:194-195` multiplies after `maxBackoff.min(..)`.
  let (min, max) = (Duration::from_millis(100), Duration::from_secs(1));
  let supervisor = backoff(min, max, 2.0);
  assert_eq!(supervisor.calculate_backoff_delay(10, 0.5), Duration::from_secs(2));
  let supervisor = backoff(min, max, 23.0);
  assert_eq!(supervisor.calculate_backoff_delay(0, 0.5), Duration::from_millis(1250));
}

#[test]
fn a_delay_that_overflows_falls_back_to_the_max_backoff() {
  // 2^63 ns times 1 + 0.5 * 4.0 does not fit in u64 nanoseconds.
  let (min, max) = (Duration::from_nanos(1 << 63), Duration::from_nanos(u64::MAX - 1));
  let supervisor = backoff(min, max, 4.0);
  assert_eq!(supervisor.calculate_backoff_delay(0, 0.5), max);
}
