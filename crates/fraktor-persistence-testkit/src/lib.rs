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

//! In-memory persistence plugins, deterministic fault-injection hooks, and reusable
//! third-party Plugin TCK conformance suites for `fraktor-rs` persistence (#886, #944).

#![deny(
  missing_docs,
  clippy::missing_safety_doc,
  clippy::missing_errors_doc,
  clippy::missing_panics_doc,
  clippy::doc_markdown,
  clippy::empty_docs,
  clippy::doc_lazy_continuation,
  clippy::suspicious_doc_comments,
  clippy::needless_doctest_main
)]

use std::{env, time::Duration};

pub mod fault;
pub mod memory;
pub mod tck;

const TEST_TIME_FACTOR_ENV: &str = "FRAKTOR_TEST_TIME_FACTOR";

/// Returns the `FRAKTOR_TEST_TIME_FACTOR` multiplier clamped to at least `1.0`.
#[must_use]
pub fn test_time_factor() -> f64 {
  env::var(TEST_TIME_FACTOR_ENV)
    .ok()
    .and_then(|raw| raw.parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor >= 1.0)
    .unwrap_or(1.0)
}

/// Scales `duration` by [`test_time_factor`] so test deadlines adapt to slower runners.
#[must_use]
pub fn dilated(duration: Duration) -> Duration {
  duration.checked_mul(1).map_or(Duration::MAX, |base| {
    let scaled = base.as_secs_f64() * test_time_factor();
    if !scaled.is_finite() || scaled <= 0.0 {
      Duration::ZERO
    } else if scaled >= Duration::MAX.as_secs_f64() {
      Duration::MAX
    } else {
      Duration::from_secs_f64(scaled)
    }
  })
}
