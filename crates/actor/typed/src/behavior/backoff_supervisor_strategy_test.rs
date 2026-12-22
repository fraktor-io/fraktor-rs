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

use super::BackoffSupervisorStrategy;

fn strategy(random_factor: f64) -> BackoffSupervisorStrategy {
  BackoffSupervisorStrategy::new(Duration::from_millis(10), Duration::from_secs(1), random_factor)
}

#[test]
fn accepts_any_non_negative_finite_random_factor() {
  // Pekko puts no upper bound on `randomFactor` (`SupervisorStrategy.scala:85`).
  for random_factor in [0.0, 0.2, 1.0, 2.0, 23.0] {
    assert_eq!(strategy(random_factor).random_factor(), random_factor);
  }
}

#[test]
#[should_panic(expected = "random_factor must be a non-negative finite number")]
fn rejects_a_negative_random_factor() {
  strategy(-0.1);
}

#[test]
#[should_panic(expected = "random_factor must be a non-negative finite number")]
fn rejects_a_nan_random_factor() {
  strategy(f64::NAN);
}

#[test]
#[should_panic(expected = "random_factor must be a non-negative finite number")]
fn rejects_an_infinite_random_factor() {
  strategy(f64::INFINITY);
}

#[test]
#[should_panic(expected = "random_factor must be a non-negative finite number")]
fn rejects_a_negative_infinite_random_factor() {
  strategy(f64::NEG_INFINITY);
}
