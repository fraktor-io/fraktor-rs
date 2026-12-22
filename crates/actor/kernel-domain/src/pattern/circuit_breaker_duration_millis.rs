// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Configuration duration conversion for identified circuit breakers.

/// Truncates the input to whole milliseconds, if the result fits the
/// nanosecond range of Pekko's Scala finite duration.
pub const fn circuit_breaker_duration_millis(nanos: u128) -> Option<u64> {
  let millis = nanos / 1_000_000;
  if millis <= i64::MAX as u128 / 1_000_000 {
    Some(millis as u64)
  } else {
    None
  }
}
