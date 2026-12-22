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

//! Uniform draws for the backoff jitter (`ThreadLocalRandom.nextDouble()` in `calculateDelay`).

use fraktor_stream_kernel_domain::async_time::BackoffDelay;

/// A xorshift generator of draws in parts per million, `[0, 10^6)`.
///
/// The kernel has no platform random source; each restarting or retrying stage owns one
/// generator, seeded by its settings, so a test can pin the jitter.
#[derive(Debug, Clone, Copy)]
pub(crate) struct JitterDraw {
  state: u64,
}

impl JitterDraw {
  pub(crate) const fn new(seed: u64) -> Self {
    Self { state: if seed == 0 { 0x9E37_79B9_7F4A_7C15 } else { seed } }
  }

  /// Returns the next draw in parts per million.
  pub(crate) fn next_ppm(&mut self) -> u64 {
    let mut x = self.state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.state = x;
    x % BackoffDelay::PPM
  }

  /// Converts a random factor to parts per million, saturating at the domain's bound.
  pub(crate) fn factor_ppm(random_factor: f64) -> u64 {
    if random_factor.is_nan() || random_factor <= 0.0 {
      return 0;
    }
    let scaled = random_factor * BackoffDelay::PPM as f64;
    if scaled >= BackoffDelay::MAX_FACTOR_PPM as f64 {
      BackoffDelay::MAX_FACTOR_PPM
    } else {
      scaled as u64
    }
  }
}
