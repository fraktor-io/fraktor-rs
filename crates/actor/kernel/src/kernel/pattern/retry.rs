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

//! Mirrors Pekko's `org.apache.pekko.pattern.RetrySupport` for Rust futures.

use core::future::{ready, Future};
use core::num::NonZeroUsize;
use core::time::Duration;

use portable_atomic::{AtomicU64, Ordering};

#[cfg(test)]
#[path = "retry_test.rs"]
mod tests;

static DELAY_RNG_STATE: AtomicU64 = AtomicU64::new(0x9E37_79B9_7F4A_7C15);

/// Seeds the random source that [`calculate_delay`] draws its jitter from.
///
/// Pekko draws the jitter from `ThreadLocalRandom`, which every process seeds
/// on its own, so processes that fail together still retry at different
/// times. The kernel has no source of entropy in `no_std`, so a runtime that
/// has one seeds the jitter through this call; `fraktor-actor`'s standard
/// library boundary seeds it once per process. The same seed gives the same
/// sequence of delays, and a `random_factor` of `0.0` never reads the source.
pub fn seed_calculate_delay(seed: u64) {
  DELAY_RNG_STATE.store(seed, Ordering::Relaxed);
}

fn next_unit_f64() -> f64 {
  let prev = DELAY_RNG_STATE.fetch_add(0x9E37_79B9_7F4A_7C15, Ordering::Relaxed);
  let mut z = prev.wrapping_add(0x9E37_79B9_7F4A_7C15);
  z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
  z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
  z ^= z >> 31;
  // 53 random bits in [0.0, 1.0)
  ((z >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
}

fn duration_from_nanos_u128(nanos: u128) -> Option<Duration> {
  let secs = u64::try_from(nanos / 1_000_000_000).ok()?;
  let subsec = (nanos % 1_000_000_000) as u32;
  Some(Duration::new(secs, subsec))
}

/// Calculates an exponential back-off delay capped at `max_backoff`, with an
/// optional random jitter factor in `[0.0, 1.0]`.
///
/// Mirrors `org.apache.pekko.pattern.RetrySupport.calculateDelay`:
/// `min(max_backoff, min_backoff * 2^restart_count) * (1.0 + random * random_factor)`.
/// Overflow or non-finite intermediate values fall back to `max_backoff`.
pub fn calculate_delay(
  restart_count: u32,
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
) -> Duration {
  let min_ns = min_backoff.as_nanos();
  let max_ns = max_backoff.as_nanos();
  let capped_ns = if min_ns == 0 {
    0
  } else if restart_count >= 128 {
    max_ns
  } else {
    min_ns.checked_mul(1u128 << restart_count).map_or(max_ns, |v| v.min(max_ns))
  };

  if random_factor == 0.0 {
    return duration_from_nanos_u128(capped_ns).unwrap_or(max_backoff);
  }

  let rnd = 1.0 + next_unit_f64() * random_factor;
  let scaled = (capped_ns as f64) * rnd;
  if !scaled.is_finite() || scaled < 0.0 || scaled > (u128::MAX as f64) {
    return max_backoff;
  }
  duration_from_nanos_u128(scaled as u128).unwrap_or(max_backoff)
}

/// Runs an attempt and retries failures immediately up to `additional_attempts` times.
///
/// The first attempt starts on the first poll. Both errors from the attempt
/// factory and failed attempt futures count as failures.
pub async fn retry<T, E, F>(attempt: impl FnMut() -> Result<F, E>, additional_attempts: usize) -> Result<T, E>
where
  F: Future<Output = Result<T, E>>,
{
  retry_with(attempt, additional_attempts, Result::is_err, |_| ready(())).await
}

/// Runs an attempt, then waits and retries when `should_retry` accepts the result.
///
/// The first attempt starts on the first poll. Each factory error counts as an
/// attempt result. While the budget allows another attempt, the predicate can
/// retry an `Ok` value or an `Err` cause. When the predicate declines or the
/// budget is exhausted, the future returns the latest result.
///
/// The wait callback receives the retry number starting at one. The next
/// attempt starts after its wait future completes. Return [`ready(())`](ready)
/// for immediate retries. Dropping the retry drops the active attempt or wait.
pub async fn retry_with<T, E, F, W>(
  mut attempt: impl FnMut() -> Result<F, E>,
  additional_attempts: usize,
  mut should_retry: impl FnMut(&Result<T, E>) -> bool,
  mut wait_before_retry: impl FnMut(NonZeroUsize) -> W,
) -> Result<T, E>
where
  F: Future<Output = Result<T, E>>,
  W: Future<Output = ()>,
{
  let mut retry_numbers = (1..=additional_attempts).filter_map(NonZeroUsize::new);
  loop {
    let number = {
      let result = match attempt() {
        | Ok(future) => future.await,
        | Err(cause) => Err(cause),
      };
      match retry_numbers.next() {
        | Some(number) if should_retry(&result) => number,
        | _ => return result,
      }
    };
    wait_before_retry(number).await;
  }
}
