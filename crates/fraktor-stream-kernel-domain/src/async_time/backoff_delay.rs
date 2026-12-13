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

//! Exponential backoff with jitter (`RetrySupport.calculateDelay`, `RetrySupport.scala:404-415`).

/// The backoff delay of the restart and retry operators, in integer nanoseconds.
///
/// Pekko computes `min(maxBackoff, minBackoff * 2^restartCount) * (1 + random * randomFactor)`
/// with `random` uniform in `[0, 1)` and falls back to `maxBackoff` when the product
/// overflows. Here the random factor and the random draw are parts per million, so the
/// jitter is `base * factor_ppm * draw_ppm / 10^12` and stays within
/// `base * factor_ppm / 10^6`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackoffDelay;

impl BackoffDelay {
  /// One million: the scale of a factor or a draw in parts per million.
  pub const PPM: u64 = 1_000_000;
  /// The largest random factor read, in parts per million: a factor of one million, which
  /// keeps the jitter product inside `u128`.
  pub const MAX_FACTOR_PPM: u64 = 1_000_000_000_000;

  /// Returns `min(max_nanos, min_nanos * 2^restart_count)`, doubling without overflow.
  #[must_use]
  pub fn exponential(min_nanos: u64, max_nanos: u64, restart_count: u32) -> u64 {
    let mut base = if min_nanos < max_nanos { min_nanos } else { max_nanos };
    let mut doublings = 0_u32;
    while doublings < restart_count && base < max_nanos {
      base = if base > max_nanos / 2 { max_nanos } else { base * 2 };
      doublings += 1;
    }
    base
  }

  /// Returns `base_nanos` stretched by `factor_ppm * draw_ppm / 10^12`, or `max_nanos`
  /// when the stretched delay does not fit (`Try(...).getOrElse(maxBackoff)`).
  ///
  /// `draw_ppm` above one million is read as one million, and `factor_ppm` above
  /// [`MAX_FACTOR_PPM`](Self::MAX_FACTOR_PPM) as that bound.
  #[must_use]
  pub fn with_jitter(base_nanos: u64, max_nanos: u64, factor_ppm: u64, draw_ppm: u64) -> u64 {
    let draw = if draw_ppm > Self::PPM { Self::PPM } else { draw_ppm };
    let factor = if factor_ppm > Self::MAX_FACTOR_PPM { Self::MAX_FACTOR_PPM } else { factor_ppm };
    let scaled = (base_nanos as u128) * (factor as u128) * (draw as u128);
    let extra = scaled / ((Self::PPM as u128) * (Self::PPM as u128));
    let total = (base_nanos as u128) + extra;
    if total > u64::MAX as u128 {
      max_nanos
    } else {
      total as u64
    }
  }

  /// Returns the delay before restart number `restart_count + 1` (`calculateDelay`).
  #[must_use]
  pub fn calculate(restart_count: u32, min_nanos: u64, max_nanos: u64, factor_ppm: u64, draw_ppm: u64) -> u64 {
    Self::with_jitter(Self::exponential(min_nanos, max_nanos, restart_count), max_nanos, factor_ppm, draw_ppm)
  }
}
