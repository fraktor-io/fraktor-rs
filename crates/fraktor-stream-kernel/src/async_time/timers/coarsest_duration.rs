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

//! Scala's `FiniteDuration.toCoarsest.toString`, used in the timeout messages.

use alloc::{format, string::String};
use core::time::Duration;

const UNITS: [(u128, &str); 7] = [
  (86_400_000_000_000, "day"),
  (3_600_000_000_000, "hour"),
  (60_000_000_000, "minute"),
  (1_000_000_000, "second"),
  (1_000_000, "millisecond"),
  (1_000, "microsecond"),
  (1, "nanosecond"),
];

/// Formats `duration` in the coarsest unit that represents it exactly, as `"1 second"` or
/// `"100 milliseconds"` (`FiniteDuration.toCoarsest`, `FiniteDuration.toString`).
pub(crate) fn coarsest_duration(duration: Duration) -> String {
  let nanos = duration.as_nanos();
  if nanos == 0 {
    return String::from("0 days");
  }
  let (unit, name) = UNITS.iter().copied().find(|(unit, _)| nanos.is_multiple_of(*unit)).unwrap_or((1, "nanosecond"));
  let length = nanos / unit;
  let plural = if length == 1 { "" } else { "s" };
  format!("{length} {name}{plural}")
}
