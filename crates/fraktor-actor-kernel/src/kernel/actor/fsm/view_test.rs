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

//! Unit tests for the text of the timer lines a `LoggingFSM` logs
//! (`FSM.scala:596-598`): the delay prints as Scala's
//! `FiniteDuration.toString` does.

use core::time::Duration;

use super::finite_duration_text;

#[test]
fn a_duration_prints_in_the_largest_unit_that_divides_it() {
  assert_eq!(finite_duration_text(Duration::from_millis(1500)), "1500 milliseconds");
  assert_eq!(finite_duration_text(Duration::from_secs(1)), "1 second");
  assert_eq!(finite_duration_text(Duration::from_secs(10)), "10 seconds");
  assert_eq!(finite_duration_text(Duration::from_secs(60)), "1 minute");
  assert_eq!(finite_duration_text(Duration::from_secs(7_200)), "2 hours");
  assert_eq!(finite_duration_text(Duration::from_secs(86_400)), "1 day");
  assert_eq!(finite_duration_text(Duration::from_micros(1)), "1 microsecond");
  assert_eq!(finite_duration_text(Duration::from_nanos(1_001)), "1001 nanoseconds");
}

#[test]
fn a_zero_duration_prints_as_zero_days() {
  assert_eq!(finite_duration_text(Duration::ZERO), "0 days");
}
