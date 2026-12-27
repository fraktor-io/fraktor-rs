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

use core::{num::NonZeroUsize, time::Duration};

use super::{core_size_source::CoreSizeSource, ExecutorKind, FixedPoolSize, TaskPeekingMode, TaskQueueType};

#[cfg(test)]
#[path = "executor_settings_test.rs"]
mod tests;

const DEFAULT_FORK_JOIN_MIN: usize = 8;
const DEFAULT_FORK_JOIN_FACTOR: f64 = 1.0;
const DEFAULT_FORK_JOIN_MAX: usize = 64;
const DEFAULT_AFFINITY_MIN: usize = 4;
const DEFAULT_AFFINITY_FACTOR: f64 = 0.8;
const DEFAULT_AFFINITY_MAX: usize = 64;
const DEFAULT_THREAD_POOL_MIN: usize = 8;
const DEFAULT_THREAD_POOL_FACTOR: f64 = 3.0;
const DEFAULT_THREAD_POOL_MAX: usize = 64;

/// Executor kind, the settings of the executor, `throughput`,
/// `throughput-deadline-time`, and `attempt-teamwork` of a dispatcher configuration section, including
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
  /// The `executor` kind (`default-executor`, `fork-join-executor`,
  /// `thread-pool-executor`, or `affinity-pool-executor`).
  pub executor: Option<ExecutorKind>,
  /// `fork-join-executor.parallelism-min` or `affinity-pool-executor.parallelism-min`.
  pub parallelism_min: Option<usize>,
  /// `fork-join-executor.parallelism-factor` or `affinity-pool-executor.parallelism-factor`.
  pub parallelism_factor: Option<f64>,
  /// `fork-join-executor.parallelism-max` or `affinity-pool-executor.parallelism-max`.
  pub parallelism_max: Option<usize>,
  /// `fork-join-executor.task-peeking-mode`.
  pub task_peeking_mode: Option<TaskPeekingMode>,
  /// `affinity-pool-executor.idle-cpu-level` (1..=10, `reference.conf:435`).
  pub idle_cpu_level: Option<u8>,
  /// `affinity-pool-executor.fair-work-distribution.threshold` (0..=2048,
  /// `reference.conf:471`).
  pub fair_work_distribution_threshold: Option<usize>,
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
  /// `thread-pool-executor.max-pool-size-min`.
  pub max_pool_size_min: Option<usize>,
  /// `thread-pool-executor.max-pool-size-factor`.
  pub max_pool_size_factor: Option<f64>,
  /// `thread-pool-executor.max-pool-size-max`.
  pub max_pool_size_max: Option<usize>,
  /// `thread-pool-executor.task-queue-size` (`< 1` means unbounded).
  pub task_queue_size: Option<i32>,
  /// `thread-pool-executor.task-queue-type` (`linked` or `array`).
  pub task_queue_type: Option<TaskQueueType>,
  /// `throughput` (messages handled per mailbox run; 0 counts as 1).
  pub throughput: Option<u32>,
  /// `throughput-deadline-time` (how long a mailbox run may go on taking
  /// messages; under one millisecond means no deadline).
  pub throughput_deadline_time: Option<Duration>,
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
      task_peeking_mode: None,
      idle_cpu_level: None,
      fair_work_distribution_threshold: None,
      keep_alive_time: None,
      allow_core_timeout: None,
      fixed_pool_size: None,
      core_pool_size_min: None,
      core_pool_size_factor: None,
      core_pool_size_max: None,
      max_pool_size_min: None,
      max_pool_size_factor: None,
      max_pool_size_max: None,
      task_queue_size: None,
      task_queue_type: None,
      throughput: None,
      throughput_deadline_time: None,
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

  /// Sets `fork-join-executor.task-peeking-mode`.
  #[must_use]
  pub const fn with_task_peeking_mode(mut self, mode: TaskPeekingMode) -> Self {
    self.task_peeking_mode = Some(mode);
    self
  }

  /// Sets `affinity-pool-executor.idle-cpu-level` (`1..=10`, `reference.conf:435`).
  #[must_use]
  pub const fn with_idle_cpu_level(mut self, level: u8) -> Self {
    self.idle_cpu_level = Some(level);
    self
  }

  /// Sets `affinity-pool-executor.fair-work-distribution.threshold` (`0..=2048`,
  /// `reference.conf:471`).
  #[must_use]
  pub const fn with_fair_work_distribution_threshold(mut self, threshold: usize) -> Self {
    self.fair_work_distribution_threshold = Some(threshold);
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

  /// Sets `thread-pool-executor.max-pool-size-min`.
  #[must_use]
  pub const fn with_max_pool_size_min(mut self, min: usize) -> Self {
    self.max_pool_size_min = Some(min);
    self
  }

  /// Sets `thread-pool-executor.max-pool-size-factor`.
  #[must_use]
  pub const fn with_max_pool_size_factor(mut self, factor: f64) -> Self {
    self.max_pool_size_factor = Some(factor);
    self
  }

  /// Sets `thread-pool-executor.max-pool-size-max`.
  #[must_use]
  pub const fn with_max_pool_size_max(mut self, max: usize) -> Self {
    self.max_pool_size_max = Some(max);
    self
  }

  /// Sets `thread-pool-executor.task-queue-size` (`< 1` means unbounded).
  #[must_use]
  pub const fn with_task_queue_size(mut self, size: i32) -> Self {
    self.task_queue_size = Some(size);
    self
  }

  /// Sets `thread-pool-executor.task-queue-type`.
  #[must_use]
  pub const fn with_task_queue_type(mut self, queue_type: TaskQueueType) -> Self {
    self.task_queue_type = Some(queue_type);
    self
  }

  /// Sets `throughput`.
  #[must_use]
  pub const fn with_throughput(mut self, throughput: u32) -> Self {
    self.throughput = Some(throughput);
    self
  }

  /// Sets `throughput-deadline-time`: once a mailbox run has lasted this long,
  /// it takes no further message. A message that is being handled is never
  /// interrupted.
  ///
  /// A time under one millisecond means no deadline (`reference.conf:624-625`,
  /// `AbstractDispatcher.scala:372`), also where the default dispatcher has one.
  /// A pinned dispatcher never has a deadline (`PinnedDispatcher.scala:38`).
  #[must_use]
  pub const fn with_throughput_deadline_time(mut self, deadline: Duration) -> Self {
    self.throughput_deadline_time = Some(deadline);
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
      task_peeking_mode: self.task_peeking_mode.or(fallback.task_peeking_mode),
      idle_cpu_level: self.idle_cpu_level.or(fallback.idle_cpu_level),
      fair_work_distribution_threshold: self
        .fair_work_distribution_threshold
        .or(fallback.fair_work_distribution_threshold),
      keep_alive_time: self.keep_alive_time.or(fallback.keep_alive_time),
      allow_core_timeout: self.allow_core_timeout.or(fallback.allow_core_timeout),
      fixed_pool_size: self.fixed_pool_size.or(fallback.fixed_pool_size),
      core_pool_size_min: self.core_pool_size_min.or(fallback.core_pool_size_min),
      core_pool_size_factor: self.core_pool_size_factor.or(fallback.core_pool_size_factor),
      core_pool_size_max: self.core_pool_size_max.or(fallback.core_pool_size_max),
      max_pool_size_min: self.max_pool_size_min.or(fallback.max_pool_size_min),
      max_pool_size_factor: self.max_pool_size_factor.or(fallback.max_pool_size_factor),
      max_pool_size_max: self.max_pool_size_max.or(fallback.max_pool_size_max),
      task_queue_size: self.task_queue_size.or(fallback.task_queue_size),
      task_queue_type: self.task_queue_type.or(fallback.task_queue_type),
      throughput: self.throughput.or(fallback.throughput),
      throughput_deadline_time: self.throughput_deadline_time.or(fallback.throughput_deadline_time),
      attempt_teamwork: self.attempt_teamwork.or(fallback.attempt_teamwork),
    }
  }

  /// Returns whether any setting of the executor is set.
  #[must_use]
  pub const fn has_executor_overrides(&self) -> bool {
    self.executor.is_some()
      || self.has_parallelism()
      || self.task_peeking_mode.is_some()
      || self.idle_cpu_level.is_some()
      || self.fair_work_distribution_threshold.is_some()
      || self.fixed_pool_size.is_some()
      || self.has_core_bounds()
      || self.has_max_bounds()
      || self.task_queue_size.is_some()
      || self.task_queue_type.is_some()
      || self.keep_alive_time.is_some()
      || self.allow_core_timeout.is_some()
  }

  const fn has_parallelism(&self) -> bool {
    self.parallelism_min.is_some() || self.parallelism_factor.is_some() || self.parallelism_max.is_some()
  }

  const fn has_core_bounds(&self) -> bool {
    self.core_pool_size_min.is_some() || self.core_pool_size_factor.is_some() || self.core_pool_size_max.is_some()
  }

  const fn has_max_bounds(&self) -> bool {
    self.max_pool_size_min.is_some() || self.max_pool_size_factor.is_some() || self.max_pool_size_max.is_some()
  }

  /// Returns the number of threads of a `fork-join-executor` or
  /// `affinity-pool-executor`, which `scaled` computes from the `parallelism`
  /// keys, but at least 1.
  ///
  /// Uses Pekko's `affinity-pool-executor` defaults (`4`, `0.8`, `64`,
  /// `reference.conf:408-416`) when `executor` is `AffinityPool`, and
  /// `fork-join-executor` defaults (`8`, `1.0`, `64`) otherwise.
  ///
  /// Returns `None` when `self` names the `thread-pool-executor`, or names no
  /// executor and has none of these keys. The factory then keeps its own number.
  #[must_use]
  pub fn resolve_parallelism(&self, scaled: impl FnOnce(usize, f64, usize) -> usize) -> Option<NonZeroUsize> {
    let applies = self.executor.map_or(self.has_parallelism(), |kind| kind != ExecutorKind::ThreadPool);
    let (default_min, default_factor, default_max) = if self.executor == Some(ExecutorKind::AffinityPool) {
      (DEFAULT_AFFINITY_MIN, DEFAULT_AFFINITY_FACTOR, DEFAULT_AFFINITY_MAX)
    } else {
      (DEFAULT_FORK_JOIN_MIN, DEFAULT_FORK_JOIN_FACTOR, DEFAULT_FORK_JOIN_MAX)
    };
    applies.then(|| {
      let threads = scaled(
        self.parallelism_min.unwrap_or(default_min),
        self.parallelism_factor.unwrap_or(default_factor),
        self.parallelism_max.unwrap_or(default_max),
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

  /// Returns the maximum number of threads of a `thread-pool-executor`: its
  /// `fixed-pool-size`, or what `scaled` computes from the `max-pool-size` keys
  /// when that is `off` or not set (`AbstractDispatcher.scala:582-593`,
  /// `reference.conf:560-571`). When `core-pool-size-*` is set without
  /// `max-pool-size-*` and `fixed-pool-size` is off or unset, scales Pekko's
  /// `reference.conf` defaults (`8`, `3.0`, `64`).
  ///
  /// Returns `None` when `self` names another executor, or names none and has none
  /// of these keys. The factory then keeps its own number.
  #[must_use]
  pub fn resolve_max_pool_size(&self, scaled: impl FnOnce(usize, f64, usize) -> usize) -> Option<usize> {
    match CoreSizeSource::select(self.executor, self.fixed_pool_size, self.has_core_bounds() || self.has_max_bounds()) {
      | CoreSizeSource::Factory => None,
      | CoreSizeSource::Fixed(threads) => Some(threads),
      | CoreSizeSource::Bounds => Some(scaled(
        self.max_pool_size_min.unwrap_or(DEFAULT_THREAD_POOL_MIN),
        self.max_pool_size_factor.unwrap_or(DEFAULT_THREAD_POOL_FACTOR),
        self.max_pool_size_max.unwrap_or(DEFAULT_THREAD_POOL_MAX),
      )),
    }
  }

  /// Returns the resolved `task-queue-size` of a `thread-pool-executor`:
  /// `Some(Some(cap))` for a positive bounded capacity, `Some(None)` for `< 1`
  /// (unbounded, `reference.conf:574`), or `None` when unset or when another
  /// executor is named (`AbstractDispatcher.scala:567-578`).
  #[must_use]
  pub fn resolve_task_queue_size(&self) -> Option<Option<NonZeroUsize>> {
    if matches!(self.executor, Some(ExecutorKind::Default | ExecutorKind::ForkJoin | ExecutorKind::AffinityPool)) {
      return None;
    }
    self.task_queue_size.map(|size| usize::try_from(size).ok().and_then(NonZeroUsize::new))
  }

  /// Returns the resolved bounded per-worker `task-queue-size` of an
  /// `affinity-pool-executor` (`reference.conf:423`), or `None` when unset or
  /// non-positive or when another executor is named.
  #[must_use]
  pub fn resolve_affinity_task_queue_size(&self) -> Option<NonZeroUsize> {
    if matches!(self.executor, Some(ExecutorKind::Default | ExecutorKind::ForkJoin | ExecutorKind::ThreadPool)) {
      return None;
    }
    self.task_queue_size.and_then(|size| usize::try_from(size).ok()).and_then(NonZeroUsize::new)
  }
}

impl PartialEq for ExecutorSettings {
  fn eq(&self, other: &Self) -> bool {
    let f64_eq = |a: Option<f64>, b: Option<f64>| a.map(f64::to_bits) == b.map(f64::to_bits);
    self.executor == other.executor
      && self.parallelism_min == other.parallelism_min
      && f64_eq(self.parallelism_factor, other.parallelism_factor)
      && self.parallelism_max == other.parallelism_max
      && self.task_peeking_mode == other.task_peeking_mode
      && self.idle_cpu_level == other.idle_cpu_level
      && self.fair_work_distribution_threshold == other.fair_work_distribution_threshold
      && self.keep_alive_time == other.keep_alive_time
      && self.allow_core_timeout == other.allow_core_timeout
      && self.fixed_pool_size == other.fixed_pool_size
      && self.core_pool_size_min == other.core_pool_size_min
      && f64_eq(self.core_pool_size_factor, other.core_pool_size_factor)
      && self.core_pool_size_max == other.core_pool_size_max
      && self.max_pool_size_min == other.max_pool_size_min
      && f64_eq(self.max_pool_size_factor, other.max_pool_size_factor)
      && self.max_pool_size_max == other.max_pool_size_max
      && self.task_queue_size == other.task_queue_size
      && self.task_queue_type == other.task_queue_type
      && self.throughput == other.throughput
      && self.throughput_deadline_time == other.throughput_deadline_time
      && self.attempt_teamwork == other.attempt_teamwork
  }
}

impl Eq for ExecutorSettings {}
