// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Configuration for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use std::num::NonZeroUsize;

use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};

use crate::thread_pool::scaled_pool_size;

/// Default `affinity-pool-executor.parallelism-min` (`reference.conf:408`).
const DEFAULT_PARALLELISM_MIN: usize = 4;
/// Default `affinity-pool-executor.parallelism-factor` (`reference.conf:413`).
const DEFAULT_PARALLELISM_FACTOR: f64 = 0.8;
/// Default `affinity-pool-executor.parallelism-max` (`reference.conf:416`).
const DEFAULT_PARALLELISM_MAX: usize = 64;
/// Default `affinity-pool-executor.task-queue-size` (`reference.conf:423`).
const DEFAULT_TASK_QUEUE_SIZE: usize = 512;
/// Default `affinity-pool-executor.idle-cpu-level` (`reference.conf:435`).
const DEFAULT_IDLE_CPU_LEVEL: u8 = 5;
/// Default `affinity-pool-executor.fair-work-distribution.threshold`
/// (`reference.conf:471`).
const DEFAULT_FAIR_WORK_THRESHOLD: usize = 128;
/// Maximum allowed `fair-work-distribution.threshold`
/// (`AffinityPool.scala:425`).
const MAX_FAIR_WORK_THRESHOLD: usize = 2048;

/// Settings of an [`AffinityPoolExecutor`](super::AffinityPoolExecutor).
///
/// Mirrors Pekko v2.0.0's `affinity-pool-executor` configuration
/// (`reference.conf:402-472`, `AffinityPool.scala:315-366`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AffinityPoolConfig {
  parallelism: NonZeroUsize,
  task_queue_size: NonZeroUsize,
  idle_cpu_level: u8,
  fair_work_distribution_threshold: usize,
}

impl AffinityPoolConfig {
  /// Creates an affinity pool configuration with the given `parallelism` and
  /// Pekko v2.0.0 defaults for the remaining keys (`task-queue-size = 512`,
  /// `idle-cpu-level = 5`, `fair-work-distribution.threshold = 128`,
  /// `reference.conf:423-471`).
  #[must_use]
  pub const fn new(parallelism: NonZeroUsize) -> Self {
    Self {
      parallelism,
      task_queue_size: NonZeroUsize::MIN.saturating_add(DEFAULT_TASK_QUEUE_SIZE - 1),
      idle_cpu_level: DEFAULT_IDLE_CPU_LEVEL,
      fair_work_distribution_threshold: DEFAULT_FAIR_WORK_THRESHOLD,
    }
  }

  /// Creates an affinity pool configuration sized by Pekko v2.0.0's
  /// `affinity-pool-executor` defaults (`reference.conf:408-416`:
  /// `parallelism-min = 4`, `parallelism-factor = 0.8`,
  /// `parallelism-max = 64`).
  #[must_use]
  pub fn default_scaled() -> Self {
    let size = scaled_pool_size(DEFAULT_PARALLELISM_MIN, DEFAULT_PARALLELISM_FACTOR, DEFAULT_PARALLELISM_MAX);
    let parallelism = NonZeroUsize::new(size).unwrap_or(NonZeroUsize::MIN);
    Self::new(parallelism)
  }

  /// Sets the bounded per-worker task queue capacity (`task-queue-size`,
  /// `reference.conf:423`).
  #[must_use]
  pub const fn with_task_queue_size(mut self, task_queue_size: NonZeroUsize) -> Self {
    self.task_queue_size = task_queue_size;
    self
  }

  /// Sets the backoff/idle CPU level (`1..=10`, `reference.conf:435`,
  /// `AffinityPool.scala:322-324`).
  ///
  /// # Panics
  ///
  /// Panics if `idle_cpu_level` is not in `1..=10`.
  #[must_use]
  pub const fn with_idle_cpu_level(mut self, idle_cpu_level: u8) -> Self {
    assert!(idle_cpu_level >= 1 && idle_cpu_level <= 10, "idle-cpu-level must be between 1 and 10");
    self.idle_cpu_level = idle_cpu_level;
    self
  }

  /// Sets `fair-work-distribution.threshold` (`0..=2048`,
  /// `reference.conf:471`, `AffinityPool.scala:427-432`).
  ///
  /// # Panics
  ///
  /// Panics if `threshold` exceeds `2048`.
  #[must_use]
  pub const fn with_fair_work_distribution_threshold(mut self, threshold: usize) -> Self {
    assert!(threshold <= MAX_FAIR_WORK_THRESHOLD, "fair-work-distribution.threshold must be between 0 and 2048");
    self.fair_work_distribution_threshold = threshold;
    self
  }

  /// Applies overrides from `settings`, preserving this configuration's values
  /// for any key left unset (`AffinityPool.scala:315-366`).
  ///
  /// When any `parallelism-*` key is set on `settings`, missing bounds default
  /// to Pekko's `affinity-pool-executor` defaults (`4`, `0.8`, `64`,
  /// `reference.conf:408-416`). When no `parallelism-*` key is set, this
  /// configuration's `parallelism` is preserved.
  ///
  /// # Panics
  ///
  /// Panics if `task_queue_size` is explicitly set to `<= 0`, if
  /// `idle_cpu_level` is outside `1..=10`, or if
  /// `fair_work_distribution_threshold` exceeds `2048`.
  #[must_use]
  pub fn with_settings(mut self, settings: &ExecutorSettings) -> Self {
    if matches!(settings.executor, Some(ExecutorKind::Default | ExecutorKind::ForkJoin | ExecutorKind::ThreadPool)) {
      return self;
    }
    let has_parallelism =
      settings.parallelism_min.is_some() || settings.parallelism_factor.is_some() || settings.parallelism_max.is_some();
    if has_parallelism {
      let scaled = scaled_pool_size(
        settings.parallelism_min.unwrap_or(DEFAULT_PARALLELISM_MIN),
        settings.parallelism_factor.unwrap_or(DEFAULT_PARALLELISM_FACTOR),
        settings.parallelism_max.unwrap_or(DEFAULT_PARALLELISM_MAX),
      );
      self.parallelism = NonZeroUsize::new(scaled).unwrap_or(NonZeroUsize::MIN);
    }
    if let Some(size) = settings.task_queue_size {
      assert!(size > 0, "affinity-pool-executor.task-queue-size must be positive, got {size}");
      self.task_queue_size = usize::try_from(size).ok().and_then(NonZeroUsize::new).unwrap_or(NonZeroUsize::MIN);
    }
    if let Some(level) = settings.idle_cpu_level {
      self = self.with_idle_cpu_level(level);
    }
    if let Some(threshold) = settings.fair_work_distribution_threshold {
      self = self.with_fair_work_distribution_threshold(threshold);
    }
    self
  }

  /// Returns the number of worker threads and bounded queues.
  #[must_use]
  pub const fn parallelism(self) -> NonZeroUsize {
    self.parallelism
  }

  /// Returns the bounded per-worker queue capacity.
  #[must_use]
  pub const fn task_queue_size(self) -> NonZeroUsize {
    self.task_queue_size
  }

  /// Returns the idle CPU level (`1..=10`).
  #[must_use]
  pub const fn idle_cpu_level(self) -> u8 {
    self.idle_cpu_level
  }

  /// Returns `fair-work-distribution.threshold` (`0..=2048`).
  #[must_use]
  pub const fn fair_work_distribution_threshold(self) -> usize {
    self.fair_work_distribution_threshold
  }
}
