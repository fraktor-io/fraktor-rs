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

//! Rounds positive delays up to the next multiple of the scheduler tick duration.

use core::time::Duration;

#[cfg(test)]
#[path = "round_up_test.rs"]
mod tests;

const NANOS_PER_SEC: u128 = 1_000_000_000;

/// Rounds `delay` up to a multiple of `tick_duration` so a task never fires
/// earlier than requested.
///
/// Mirrors `LightArrayRevolverScheduler.roundUp`: returns `Duration::ZERO` when
/// `delay` is zero, and otherwise returns the smallest multiple `r` of
/// `tick_duration` such that `r >= delay` and `r - delay < tick_duration`
/// (saturating at [`Duration::MAX`] on overflow).
pub(crate) fn round_up(delay: Duration, tick_duration: Duration) -> Duration {
  if delay.is_zero() || tick_duration.is_zero() {
    return delay;
  }
  let delay_nanos = delay.as_nanos();
  let tick_nanos = tick_duration.as_nanos();
  let rounded_nanos = delay_nanos.div_ceil(tick_nanos).saturating_mul(tick_nanos);
  let secs = rounded_nanos / NANOS_PER_SEC;
  let subsec_nanos = (rounded_nanos % NANOS_PER_SEC) as u32;
  match u64::try_from(secs) {
    | Ok(secs) => Duration::new(secs, subsec_nanos),
    | Err(_) => Duration::MAX,
  }
}

/// Computes the firing deadline for `ticks` wheel steps from `at` relative to
/// `origin_nanos`, mirroring Pekko's `LightArrayRevolverScheduler.checkQueue`:
/// `futureTick = ceil((at - origin) / tick) + ticks`.
///
/// Returns `Some(at)` when `ticks == 0` (immediate execution in `checkQueue`),
/// and `None` when the resulting deadline overflows `Duration`.
pub(crate) fn wheel_deadline_for_ticks(
  origin_nanos: i128,
  at: Duration,
  ticks: u128,
  tick_duration: Duration,
) -> Option<Duration> {
  if ticks == 0 || tick_duration.is_zero() {
    return Some(at);
  }
  let tick_nanos = i128::try_from(tick_duration.as_nanos()).ok()?;
  let at_nanos = i128::try_from(at.as_nanos()).ok()?;
  let elapsed = at_nanos.checked_sub(origin_nanos)?;
  let base_tick = elapsed.div_euclid(tick_nanos).checked_add(i128::from(elapsed.rem_euclid(tick_nanos) != 0))?;
  let ticks_i128 = i128::try_from(ticks).ok()?;
  let future_tick = base_tick.checked_add(ticks_i128)?;
  let deadline_nanos = origin_nanos.checked_add(future_tick.checked_mul(tick_nanos)?)?;
  let nanos_u128 = u128::try_from(deadline_nanos).ok()?;
  let secs = u64::try_from(nanos_u128 / NANOS_PER_SEC).ok()?;
  let subsec_nanos = (nanos_u128 % NANOS_PER_SEC) as u32;
  Some(Duration::new(secs, subsec_nanos))
}

/// Computes the wheel-aligned firing deadline after applying `round_up` to a
/// positive `delay`.
pub(crate) fn wheel_deadline_rounded(
  origin_nanos: i128,
  at: Duration,
  delay: Duration,
  tick_duration: Duration,
) -> Option<Duration> {
  if delay.is_zero() {
    return Some(at);
  }
  if tick_duration.is_zero() {
    return at.checked_add(delay);
  }
  let ticks = delay.as_nanos().div_ceil(tick_duration.as_nanos());
  wheel_deadline_for_ticks(origin_nanos, at, ticks, tick_duration)
}

/// Computes the next `(deadline, expected_run_nanos)` for a `FixedRate` timer
/// firing at `now`, mirroring Pekko's `LightArrayRevolverScheduler.schedule`:
/// `drift = now - prev_expected`, `next_delay = max(delay - drift, 1 ns)`
/// (without `roundUp`). An interval shorter than a tick uses that positive
/// delay directly, so the executor needs a later clock reading to fire again.
/// Intervals at least one tick long use `ticks = next_delay / tick_duration` (truncating).
pub(crate) fn fixed_rate_next_deadline(
  origin_nanos: i128,
  now: Duration,
  delay: Duration,
  prev_expected_nanos: i128,
  tick_duration: Duration,
) -> Option<(Duration, i128)> {
  let delay_nanos = i128::try_from(delay.as_nanos()).ok()?;
  let next_expected = prev_expected_nanos.checked_add(delay_nanos)?;
  let now_nanos = i128::try_from(now.as_nanos()).ok()?;
  let drift_nanos = now_nanos.saturating_sub(prev_expected_nanos);
  let raw_next_delay_nanos = delay_nanos.saturating_sub(drift_nanos).max(1) as u128;
  if delay < tick_duration {
    let next_delay = Duration::from_nanos(u64::try_from(raw_next_delay_nanos).ok()?);
    return now.checked_add(next_delay).map(|deadline| (deadline, next_expected));
  }
  let ticks = if tick_duration.is_zero() { 0 } else { raw_next_delay_nanos / tick_duration.as_nanos() };
  let deadline = wheel_deadline_for_ticks(origin_nanos, now, ticks, tick_duration)?;
  Some((deadline, next_expected))
}
