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
// Scala (https://www.scala-lang.org)
//
// Copyright EPFL and Lightbend, Inc.
//
// Licensed under Apache License 2.0
// (http://www.apache.org/licenses/LICENSE-2.0).
//
// See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Pure UTC time-of-day decomposition for `pekkoTimestamp` formatting.

/// The signed UTC time-of-day components derived from epoch milliseconds.
///
/// Mirrors the arithmetic of `org.apache.pekko.util.Helpers.currentTimeMillisToUTCString`
/// (`actor/src/main/scala/org/apache/pekko/util/Helpers.scala:82-88`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct UtcTimeOfDay {
  hours: i64,
  minutes: i64,
  seconds: i64,
  millis: i64,
}

impl UtcTimeOfDay {
  /// Splits `timestamp` (milliseconds since the Unix epoch) into signed
  /// hours, minutes, seconds, and milliseconds within the UTC day.
  pub const fn from_epoch_millis(timestamp: i64) -> Self {
    let time_of_day = timestamp % 86_400_000;
    let hours = time_of_day / 3_600_000;
    let minutes = (time_of_day / 60_000) % 60;
    let seconds = (time_of_day / 1_000) % 60;
    let millis = time_of_day % 1_000;
    Self { hours, minutes, seconds, millis }
  }

  /// Returns the signed hour part (`-23..=23`; `0..=23` for non-negative timestamps).
  pub const fn hours(&self) -> i64 {
    self.hours
  }

  /// Returns the signed minute part (`-59..=59`; `0..=59` for non-negative timestamps).
  pub const fn minutes(&self) -> i64 {
    self.minutes
  }

  /// Returns the signed second part (`-59..=59`; `0..=59` for non-negative timestamps).
  pub const fn seconds(&self) -> i64 {
    self.seconds
  }

  /// Returns the signed millisecond part (`-999..=999`; `0..=999` for non-negative timestamps).
  pub const fn millis(&self) -> i64 {
    self.millis
  }
}
