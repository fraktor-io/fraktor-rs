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

use fraktor_actor_domain::pattern::capped_exponential_backoff_nanos;
use portable_atomic::{AtomicU32, Ordering};

use crate::kernel::draw_count::DrawCount;

#[cfg(test)]
#[path = "retry_test.rs"]
mod tests;

const INITIAL_SEED: u64 = 0x9E37_79B9_7F4A_7C15;

/// The seed of the jitter in two halves. A context that draws while another
/// one seeds may read half of each seed, which is a seed as good as either.
/// Two contexts that seed at once may leave half of each, for the same reason.
static SEED_HIGH: AtomicU32 = AtomicU32::new((INITIAL_SEED >> 32) as u32);
static SEED_LOW: AtomicU32 = AtomicU32::new(INITIAL_SEED as u32);
static DRAWN: DrawCount = DrawCount::new();

/// Seeds the random source that [`calculate_delay`] draws its jitter from.
///
/// Pekko draws the jitter from `ThreadLocalRandom`, which every process seeds
/// on its own, so processes that fail together still retry at different
/// times. The kernel has no source of entropy in `no_std`, so a runtime that
/// has one seeds the jitter through this call; `fraktor-actor`'s standard
/// library boundary seeds it once per process. The same seed gives the same
/// sequence of delays, and a `random_factor` of `0.0` never reads the source.
pub fn seed_calculate_delay(seed: u64) {
  SEED_HIGH.store((seed >> 32) as u32, Ordering::Relaxed);
  SEED_LOW.store(seed as u32, Ordering::Relaxed);
  DRAWN.restart();
}

fn next_unit_f64() -> f64 {
  let seed = (u64::from(SEED_HIGH.load(Ordering::Relaxed)) << 32) | u64::from(SEED_LOW.load(Ordering::Relaxed));
  // 53 random bits in [0.0, 1.0)
  ((DRAWN.next_u64(seed) >> 11) as f64) * (1.0 / ((1u64 << 53) as f64))
}

fn duration_from_nanos_u128(nanos: u128) -> Option<Duration> {
  let secs = u64::try_from(nanos / 1_000_000_000).ok()?;
  let subsec = (nanos % 1_000_000_000) as u32;
  Some(Duration::new(secs, subsec))
}

fn calculate_delay_with_jitter(
  restart_count: u32,
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
  jitter_unit: f64,
) -> Duration {
  let capped_ns = capped_exponential_backoff_nanos(restart_count, min_backoff.as_nanos(), max_backoff.as_nanos());

  if random_factor == 0.0 {
    return duration_from_nanos_u128(capped_ns).unwrap_or(max_backoff);
  }

  let rnd = 1.0 + jitter_unit * random_factor;
  let scaled = (capped_ns as f64) * rnd;
  if !scaled.is_finite() || scaled < 0.0 || scaled > (u128::MAX as f64) {
    return max_backoff;
  }
  duration_from_nanos_u128(scaled as u128).unwrap_or(max_backoff)
}

/// Calculates an exponential back-off delay capped at `max_backoff`, with an
/// optional random jitter factor in `[0.0, 1.0]`.
///
/// Mirrors `org.apache.pekko.pattern.RetrySupport.calculateDelay`
/// (`RetrySupport.scala:404-415`) and `RestartSupervisor.calculateDelay`
/// (`Supervision.scala:189-200`):
/// `min(max_backoff, min_backoff * 2^restart_count) * (1.0 + random * random_factor)`.
/// Overflow or non-finite intermediate values fall back to `max_backoff`.
pub fn calculate_delay(
  restart_count: u32,
  min_backoff: Duration,
  max_backoff: Duration,
  random_factor: f64,
) -> Duration {
  if random_factor == 0.0 {
    let capped_ns = capped_exponential_backoff_nanos(restart_count, min_backoff.as_nanos(), max_backoff.as_nanos());
    return duration_from_nanos_u128(capped_ns).unwrap_or(max_backoff);
  }
  calculate_delay_with_jitter(restart_count, min_backoff, max_backoff, random_factor, next_unit_f64())
}

/// Runs an attempt and retries failures immediately up to `additional_attempts` times.
///
/// The first attempt starts on the first poll. Both errors from the attempt
/// factory and failed attempt futures count as failures.
///
/// # Errors
///
/// Returns the error of the last attempt when that attempt and every retry
/// before it failed.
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
///
/// # Errors
///
/// Returns the error of the latest attempt when `should_retry` declines it or
/// no further attempt is allowed.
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
