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

//! The scheduler settings of an actor system.

use alloc::string::String;
use core::time::Duration;
use fraktor_actor_domain::actor::CatchUpTickBudget;

#[cfg(test)]
#[path = "scheduler_settings_test.rs"]
mod tests;

use crate::kernel::actor::setup::Setup;
use alloc::format;

/// The values the scheduler runs with.
///
/// Mirrors the scheduler section of Pekko's configuration: the port has
/// no configuration layer, so the tick duration is handed in as a value
/// and placed in the system's setup, where
/// [`ActorSystem::with_setup`](crate::kernel::actor::actor_system::ActorSystem::with_setup)
/// reads it before any actor starts.
///
/// The tick duration bounds every timer the system arms. Pekko's
/// `LightArrayRevolverScheduler` rejects a timer whose delay does not
/// fit in `Int.MaxValue` ticks, so the longest delay is the tick
/// duration times `i32::MAX`. With the default tick of 10 ms the limit
/// is [`FSM_TIMER_MAX_DELAY`](crate::kernel::actor::fsm::FSM_TIMER_MAX_DELAY).
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SchedulerSettings {
  tick_duration: Duration,
  ticks_per_wheel: u32,
  shutdown_timeout: Duration,
  error_on_tick_duration_verification_failed: bool,
  catch_up_tick_budget: Option<CatchUpTickBudget>,
}

const WINDOWS_TICK_REQUIREMENT: &str =
  "requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms";
const TICK_REQUIREMENT: &str = "requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms";

impl Setup for SchedulerSettings {}

impl SchedulerSettings {
  /// The tick duration Pekko's `reference.conf` gives by default: 10 ms.
  pub const DEFAULT_TICK_DURATION: Duration = Duration::from_millis(10);

  /// The number of wheel buckets Pekko's `reference.conf` gives by default: 512.
  pub const DEFAULT_TICKS_PER_WHEEL: u32 = 512;

  /// The shutdown timeout Pekko's `reference.conf` gives by default: 5 s.
  pub const DEFAULT_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

  /// Returns the settings with [`DEFAULT_TICK_DURATION`](Self::DEFAULT_TICK_DURATION),
  /// [`DEFAULT_TICKS_PER_WHEEL`](Self::DEFAULT_TICKS_PER_WHEEL), and
  /// [`DEFAULT_SHUTDOWN_TIMEOUT`](Self::DEFAULT_SHUTDOWN_TIMEOUT).
  pub fn defaults() -> Self {
    Self {
      tick_duration: Self::DEFAULT_TICK_DURATION,
      ticks_per_wheel: Self::DEFAULT_TICKS_PER_WHEEL,
      shutdown_timeout: Self::DEFAULT_SHUTDOWN_TIMEOUT,
      error_on_tick_duration_verification_failed: true,
      catch_up_tick_budget: None,
    }
  }

  /// Creates settings whose scheduler ticks every `tick_duration`.
  ///
  /// The tick is checked when a scheduler is created from these settings, as
  /// Pekko's `LightArrayRevolverScheduler` checks `pekko.scheduler.tick-duration`;
  /// see [`with_error_on_tick_duration_verification_failed`](Self::with_error_on_tick_duration_verification_failed).
  pub fn new(tick_duration: Duration) -> Self {
    Self {
      tick_duration,
      ticks_per_wheel: Self::DEFAULT_TICKS_PER_WHEEL,
      shutdown_timeout: Self::DEFAULT_SHUTDOWN_TIMEOUT,
      error_on_tick_duration_verification_failed: true,
      catch_up_tick_budget: None,
    }
  }

  /// Returns a copy of these settings that decides what a scheduler does with
  /// a tick below 1 ms, or below 10 ms on Windows.
  ///
  /// Mirrors `pekko.scheduler.error-on-tick-duration-verification-failed`
  /// (default `on`): when on, creating the scheduler panics; when off, the
  /// scheduler warns and ticks every 1 ms, or every 10 ms on Windows.
  pub fn with_error_on_tick_duration_verification_failed(mut self, error: bool) -> Self {
    self.error_on_tick_duration_verification_failed = error;
    self
  }

  /// Returns whether a tick below the supported minimum fails scheduler creation.
  pub fn error_on_tick_duration_verification_failed(&self) -> bool {
    self.error_on_tick_duration_verification_failed
  }

  /// Returns the settings a scheduler runs with, the tick duration in signed
  /// nanoseconds, and the warning to log when the tick was raised to the
  /// supported minimum.
  ///
  /// Mirrors `LightArrayRevolverScheduler.TickDuration`.
  ///
  /// # Panics
  ///
  /// Panics when the tick is below the minimum and
  /// [`error_on_tick_duration_verification_failed`](Self::error_on_tick_duration_verification_failed)
  /// is on, or when the tick exceeds `i64::MAX` nanoseconds.
  pub(crate) fn verified(self) -> (Self, i64, Option<String>) {
    let (minimum, requirement) = if cfg!(windows) {
      (Duration::from_millis(10), WINDOWS_TICK_REQUIREMENT)
    } else {
      (Duration::from_millis(1), TICK_REQUIREMENT)
    };
    let (adjusted, warning) = if self.tick_duration >= minimum {
      (self, None)
    } else {
      assert!(!self.error_on_tick_duration_verification_failed, "{requirement}");
      let adjusted = Self { tick_duration: minimum, ..self };
      let millis = minimum.as_millis();
      (adjusted, Some(format!("{requirement}, adjusted to {millis}ms now.")))
    };
    let Ok(tick_nanos) = i64::try_from(adjusted.tick_duration.as_nanos()) else {
      panic!("requirement failed: pekko.scheduler.tick-duration must fit in i64 nanoseconds");
    };
    (adjusted, tick_nanos, warning)
  }

  /// Returns a copy of these settings with `ticks_per_wheel` buckets in the
  /// revolving wheel.
  ///
  /// # Panics
  ///
  /// Panics when `ticks_per_wheel` is not a positive power of two, matching
  /// Pekko's `LightArrayRevolverScheduler` requirement.
  pub fn with_ticks_per_wheel(mut self, ticks_per_wheel: u32) -> Self {
    assert!(ticks_per_wheel.is_power_of_two(), "ticks-per-wheel must be a power of 2");
    self.ticks_per_wheel = ticks_per_wheel;
    self
  }

  /// Returns a copy of these settings with `shutdown_timeout` as the shutdown
  /// wait limit.
  pub fn with_shutdown_timeout(mut self, shutdown_timeout: Duration) -> Self {
    self.shutdown_timeout = shutdown_timeout;
    self
  }

  /// Returns a copy of these settings whose system steps at most `budget`
  /// wheel ticks per drive turn while its scheduler catches up with its
  /// clock (#1710).
  ///
  /// An extension of the original, off by default: Pekko's scheduler steps
  /// every elapsed tick on a thread of its own
  /// (`LightArrayRevolverScheduler.scala:331-369`), and without a budget the
  /// system does the same. A host that cannot preempt a turn, such as a
  /// browser main thread, sets it so that the first turn after a long clock
  /// jump does not block the host. A turn of `ActorSystem::run_one`,
  /// `WeakActorSystem::run_one` or `SystemDriver::step` then steps at most
  /// `budget` ticks, and `SystemDriver::step` returns `DriveStep::Ready` so
  /// the next turn runs without waiting for a wake until the wheel has caught
  /// up. `run_until_idle` and
  /// `terminate_and_run` still run every due task before they return
  /// (`docs/pekko-differences/1710-scheduler-catch-up-tick-budget.yaml`).
  ///
  /// Tasks scheduled while the wheel is behind are taken in once it has
  /// caught up. A budget whose ticks pass faster than a turn steps them
  /// never catches up, so pick one that a turn steps in well under
  /// `budget` times the tick duration.
  pub fn with_catch_up_tick_budget(mut self, budget: CatchUpTickBudget) -> Self {
    self.catch_up_tick_budget = Some(budget);
    self
  }

  /// Returns the most wheel ticks a drive turn steps, or `None` when a turn
  /// steps every elapsed tick.
  pub fn catch_up_tick_budget(&self) -> Option<CatchUpTickBudget> {
    self.catch_up_tick_budget
  }

  /// Returns the tick duration.
  pub fn tick_duration(&self) -> Duration {
    self.tick_duration
  }

  /// Returns the number of buckets in the revolving wheel.
  pub fn ticks_per_wheel(&self) -> u32 {
    self.ticks_per_wheel
  }

  /// Returns the shutdown timeout.
  pub fn shutdown_timeout(&self) -> Duration {
    self.shutdown_timeout
  }

  /// Returns the longest delay the scheduler arms: the tick duration
  /// times `i32::MAX`, saturating at the largest `Duration`.
  pub fn max_delay(&self) -> Duration {
    self.tick_duration.saturating_mul(i32::MAX as u32)
  }
}

/// Rejects a delay the scheduler cannot arm, answering with Pekko's
/// `checkMaxDelay` text.
///
/// The delay is counted in ticks of `tick_duration`, rounded up, as
/// Pekko's `roundUp` runs before `checkMaxDelay` reads the delay. A
/// delay whose ticks fit in `i32::MAX` is accepted; a longer one is
/// answered with the text naming the delay rounded up to the tick and
/// the longest delay, both in whole seconds.
pub(crate) fn check_max_delay(tick_duration: Duration, delay: Duration) -> Result<(), String> {
  let tick_nanos: u128 = tick_duration.as_nanos();
  let ticks: u128 = if tick_nanos == 0 { 0 } else { delay.as_nanos().div_ceil(tick_nanos) };
  if ticks <= i32::MAX as u128 {
    return Ok(());
  }
  let delay_seconds = ticks.saturating_mul(tick_nanos) / 1_000_000_000;
  let max_seconds = (tick_nanos.saturating_mul(i32::MAX as u128) / 1_000_000_000).saturating_sub(1);
  Err(format!(
    "Task scheduled with [{delay_seconds}] seconds delay, which is too far in future, maximum delay is [{max_seconds}] seconds"
  ))
}

/// Rejects a delay the scheduler cannot arm, answering with Pekko's
/// `checkMaxDelay` text; [`Ok`] when the delay is accepted.
#[doc(hidden)]
pub fn scheduler_check_max_delay(tick_duration: Duration, delay: Duration) -> Result<(), String> {
  check_max_delay(tick_duration, delay)
}
