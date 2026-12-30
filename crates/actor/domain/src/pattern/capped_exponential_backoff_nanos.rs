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

//! Pure capped exponential back-off delay calculation in nanoseconds.

#[cfg(test)]
#[path = "capped_exponential_backoff_nanos_test.rs"]
mod tests;

/// Computes the deterministic base exponential back-off delay in nanoseconds,
/// `min(max_nanos, min_nanos * 2^restart_count)`, without overflow or `u64`
/// truncation.
///
/// Mirrors the unjittered base of `org.apache.pekko.pattern.RetrySupport.calculateDelay`
/// (`RetrySupport.scala:404-415`) and `RestartSupervisor.calculateDelay`
/// (`Supervision.scala:189-200`).
#[must_use]
pub fn capped_exponential_backoff_nanos(restart_count: u32, min_nanos: u128, max_nanos: u128) -> u128 {
  if min_nanos == 0 {
    0
  } else if restart_count >= 128 {
    max_nanos
  } else {
    match min_nanos.checked_mul(1_u128 << restart_count) {
      | Some(scaled) => {
        if scaled < max_nanos {
          scaled
        } else {
          max_nanos
        }
      },
      | None => max_nanos,
    }
  }
}
