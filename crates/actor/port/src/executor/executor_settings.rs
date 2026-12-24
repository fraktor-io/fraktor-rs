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

//! Executor and throughput settings of a dispatcher configuration section.

use core::num::NonZeroUsize;
use core::time::Duration;

use super::core_size_source::CoreSizeSource;
use super::{ExecutorKind, FixedPoolSize};

#[cfg(test)]
#[path = "executor_settings_test.rs"]
mod tests;

const DEFAULT_FORK_JOIN_MIN: usize = 8;
const DEFAULT_FORK_JOIN_FACTOR: f64 = 1.0;
const DEFAULT_FORK_JOIN_MAX: usize = 64;
const DEFAULT_THREAD_POOL_MIN: usize = 8;
const DEFAULT_THREAD_POOL_FACTOR: f64 = 3.0;
const DEFAULT_THREAD_POOL_MAX: usize = 64;

/// Executor kind, the settings of the executor, `throughput`, and
/// `attempt-teamwork` of a dispatcher configuration section, including
/// deployment `pool-dispatcher` sections.
///
/// Mirrors the executor and throughput keys merged by Pekko's
/// `Dispatchers.config` (`appConfig.withFallback(defaultDispatcherConfig)`,
/// `Dispatchers.scala:218-232`) and read by `ExecutorServiceConfigurator`
/// (`AbstractDispatcher.scala`). Every field is optional so a dispatcher
/// section overrides only the keys it specifies and inherits the rest from
/// `default-dispatcher`.
#[derive(Clone, Copy, Debug, Default)]
pub struct ExecutorSettings {
  /// The `executor` kind (`default-executor`, `fork-join-executor`, or
  /// `thread-pool-executor`).
  pub executor: Option<ExecutorKind>,
  /// `fork-join-executor.parallelism-min`.
  pub parallelism_min: Option<usize>,
  /// `fork-join-executor.parallelism-factor`.
  pub parallelism_factor: Option<f64>,
  /// `fork-join-executor.parallelism-max`.
  pub parallelism_max: Option<usize>,
  /// `thread-pool-executor.keep-alive-time`, read in whole milliseconds.
  pub keep_alive_time: Option<Duration>,
  /// `thread-pool-executor.allow-core-timeout`.
  pub allow_core_timeout: Option<bool>,
  /// `thread-pool-executor.fixed-pool-size`.
  pub fixed_pool_size: Option<FixedPoolSize>,
  /// `thread-pool-executor.core-pool-size-min`.
  pub core_pool_size_min: Option<usize>,
  /// `thread-pool-executor.core-pool-size-factor`.
  pub core_pool_size_factor: Option<f64>,
  /// `thread-pool-executor.core-pool-size-max`.
  pub core_pool_size_max: Option<usize>,
  /// `throughput` (messages handled per mailbox run; 0 counts as 1).
  pub throughput: Option<u32>,
  /// `attempt-teamwork` of a balancing dispatcher: whether a message for a
  /// busy actor wakes an idle one.
  pub attempt_teamwork: Option<bool>,
}

impl ExecutorSettings {
  /// Creates empty settings with no overrides.
  #[must_use]
  pub const fn empty() -> Self {
    Self {
      executor: None,
      parallelism_min: None,
      parallelism_factor: None,
      parallelism_max: None,
      keep_alive_time: None,
      allow_core_timeout: None,
      fixed_pool_size: None,
      core_pool_size_min: None,
      core_pool_size_factor: None,
      core_pool_size_max: None,
      throughput: None,
      attempt_teamwork: None,
    }
  }

  /// Sets the `executor` kind.
  #[must_use]
  pub const fn with_executor(mut self, executor: ExecutorKind) -> Self {
    self.executor = Some(executor);
    self
  }

  /// Sets `fork-join-executor.parallelism-min`.
  #[must_use]
  pub const fn with_parallelism_min(mut self, min: usize) -> Self {
    self.parallelism_min = Some(min);
    self
  }

  /// Sets `fork-join-executor.parallelism-factor`.
  #[must_use]
  pub const fn with_parallelism_factor(mut self, factor: f64) -> Self {
    self.parallelism_factor = Some(factor);
    self
  }

  /// Sets `fork-join-executor.parallelism-max`.
  #[must_use]
  pub const fn with_parallelism_max(mut self, max: usize) -> Self {
    self.parallelism_max = Some(max);
    self
  }

  /// Sets `thread-pool-executor.keep-alive-time`, how long a thread stays idle
  /// before it ends.
  #[must_use]
  pub const fn with_keep_alive_time(mut self, keep_alive_time: Duration) -> Self {
    self.keep_alive_time = Some(keep_alive_time);
    self
  }

  /// Sets `thread-pool-executor.allow-core-timeout`, whether the core threads
  /// end too while they are idle.
  #[must_use]
  pub const fn with_allow_core_timeout(mut self, allow_core_timeout: bool) -> Self {
    self.allow_core_timeout = Some(allow_core_timeout);
    self
  }

  /// Sets `thread-pool-executor.fixed-pool-size`.
  #[must_use]
  pub const fn with_fixed_pool_size(mut self, size: FixedPoolSize) -> Self {
    self.fixed_pool_size = Some(size);
    self
  }

  /// Sets `thread-pool-executor.core-pool-size-min`.
  #[must_use]
  pub const fn with_core_pool_size_min(mut self, min: usize) -> Self {
    self.core_pool_size_min = Some(min);
    self
  }

  /// Sets `thread-pool-executor.core-pool-size-factor`.
  #[must_use]
  pub const fn with_core_pool_size_factor(mut self, factor: f64) -> Self {
    self.core_pool_size_factor = Some(factor);
    self
  }

  /// Sets `thread-pool-executor.core-pool-size-max`.
  #[must_use]
  pub const fn with_core_pool_size_max(mut self, max: usize) -> Self {
    self.core_pool_size_max = Some(max);
    self
  }

  /// Sets `throughput`.
  #[must_use]
  pub const fn with_throughput(mut self, throughput: u32) -> Self {
    self.throughput = Some(throughput);
    self
  }

  /// Sets `attempt-teamwork`. Only a balancing dispatcher reads it, and its
  /// default is on (`reference.conf:627-630`).
  #[must_use]
  pub const fn with_attempt_teamwork(mut self, attempt_teamwork: bool) -> Self {
    self.attempt_teamwork = Some(attempt_teamwork);
    self
  }

  /// Merges `self` ahead of `fallback` key-by-key, matching Pekko's
  /// `appConfig.withFallback(defaultDispatcherConfig)` (`Dispatchers.scala:218-232`).
  #[must_use]
  pub fn with_fallback(self, fallback: Self) -> Self {
    Self {
      executor: self.executor.or(fallback.executor),
      parallelism_min: self.parallelism_min.or(fallback.parallelism_min),
      parallelism_factor: self.parallelism_factor.or(fallback.parallelism_factor),
      parallelism_max: self.parallelism_max.or(fallback.parallelism_max),
      keep_alive_time: self.keep_alive_time.or(fallback.keep_alive_time),
      allow_core_timeout: self.allow_core_timeout.or(fallback.allow_core_timeout),
      fixed_pool_size: self.fixed_pool_size.or(fallback.fixed_pool_size),
      core_pool_size_min: self.core_pool_size_min.or(fallback.core_pool_size_min),
      core_pool_size_factor: self.core_pool_size_factor.or(fallback.core_pool_size_factor),
      core_pool_size_max: self.core_pool_size_max.or(fallback.core_pool_size_max),
      throughput: self.throughput.or(fallback.throughput),
      attempt_teamwork: self.attempt_teamwork.or(fallback.attempt_teamwork),
    }
  }

  /// Returns whether any setting of the executor is set.
  #[must_use]
  pub const fn has_executor_overrides(&self) -> bool {
    self.executor.is_some()
      || self.has_parallelism()
      || self.fixed_pool_size.is_some()
      || self.has_core_bounds()
      || self.keep_alive_time.is_some()
      || self.allow_core_timeout.is_some()
  }

  const fn has_parallelism(&self) -> bool {
    self.parallelism_min.is_some() || self.parallelism_factor.is_some() || self.parallelism_max.is_some()
  }

  const fn has_core_bounds(&self) -> bool {
    self.core_pool_size_min.is_some() || self.core_pool_size_factor.is_some() || self.core_pool_size_max.is_some()
  }

  /// Returns the number of threads of a `fork-join-executor`, which `scaled`
  /// computes from the `parallelism` keys, but at least 1.
  ///
  /// Returns `None` when `self` names the `thread-pool-executor`, or names no
  /// executor and has none of these keys. The factory then keeps its own number.
  #[must_use]
  pub fn resolve_parallelism(&self, scaled: impl FnOnce(usize, f64, usize) -> usize) -> Option<NonZeroUsize> {
    let applies = self.executor.map_or(self.has_parallelism(), |kind| kind != ExecutorKind::ThreadPool);
    applies.then(|| {
      let threads = scaled(
        self.parallelism_min.unwrap_or(DEFAULT_FORK_JOIN_MIN),
        self.parallelism_factor.unwrap_or(DEFAULT_FORK_JOIN_FACTOR),
        self.parallelism_max.unwrap_or(DEFAULT_FORK_JOIN_MAX),
      );
      NonZeroUsize::new(threads).unwrap_or(NonZeroUsize::MIN)
    })
  }

  /// Returns the number of core threads of a `thread-pool-executor`: its
  /// `fixed-pool-size`, or what `scaled` computes from the `core-pool-size` keys
  /// when that is `off` or not set (`AbstractDispatcher.scala:582-593`).
  ///
  /// Returns `None` when `self` names another executor, or names none and has none
  /// of these keys. The factory then keeps its own number.
  #[must_use]
  pub fn resolve_core_pool_size(&self, scaled: impl FnOnce(usize, f64, usize) -> usize) -> Option<usize> {
    match CoreSizeSource::select(self.executor, self.fixed_pool_size, self.has_core_bounds()) {
      | CoreSizeSource::Factory => None,
      | CoreSizeSource::Fixed(threads) => Some(threads),
      | CoreSizeSource::Bounds => Some(scaled(
        self.core_pool_size_min.unwrap_or(DEFAULT_THREAD_POOL_MIN),
        self.core_pool_size_factor.unwrap_or(DEFAULT_THREAD_POOL_FACTOR),
        self.core_pool_size_max.unwrap_or(DEFAULT_THREAD_POOL_MAX),
      )),
    }
  }
}

impl PartialEq for ExecutorSettings {
  fn eq(&self, other: &Self) -> bool {
    let f64_eq = |a: Option<f64>, b: Option<f64>| a.map(f64::to_bits) == b.map(f64::to_bits);
    self.executor == other.executor
      && self.parallelism_min == other.parallelism_min
      && f64_eq(self.parallelism_factor, other.parallelism_factor)
      && self.parallelism_max == other.parallelism_max
      && self.keep_alive_time == other.keep_alive_time
      && self.allow_core_timeout == other.allow_core_timeout
      && self.fixed_pool_size == other.fixed_pool_size
      && self.core_pool_size_min == other.core_pool_size_min
      && f64_eq(self.core_pool_size_factor, other.core_pool_size_factor)
      && self.core_pool_size_max == other.core_pool_size_max
      && self.throughput == other.throughput
      && self.attempt_teamwork == other.attempt_teamwork
  }
}

impl Eq for ExecutorSettings {}
