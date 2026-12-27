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

//! How many threads a thread pool uses, and how long an idle one stays.

use std::{num::NonZeroUsize, time::Duration};

use fraktor_actor_port::executor::{ExecutorSettings, FixedPoolSize, TaskQueueType};

use super::config::scaled_pool_size;

#[cfg(test)]
#[path = "thread_pool_config_test.rs"]
mod tests;

/// The settings of a [`ThreadPoolExecutor`](super::ThreadPoolExecutor).
///
/// Mirrors Pekko's `ThreadPoolConfig` (`ThreadPoolBuilder.scala:42-66`) and
/// `ThreadPoolExecutorConfigurator` (`AbstractDispatcher.scala:558-594`):
/// core and maximum pool sizes, keep-alive timeout, core-thread expiry, and
/// bounded or unbounded task queue settings.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThreadPoolConfig {
  core: usize,
  max_pool_size: usize,
  keep_alive_time: Duration,
  allow_core_timeout: bool,
  task_queue_size: Option<NonZeroUsize>,
  task_queue_type: TaskQueueType,
}

impl ThreadPoolConfig {
  /// A pool of up to `core` threads with an unbounded queue. A thread that stays
  /// idle for 60 seconds ends, as with the defaults of `thread-pool-executor`
  /// (`keep-alive-time` and `allow-core-timeout`, `reference.conf:537`, `581`).
  ///
  /// A `core` of 0 gives a pool of one thread.
  #[must_use]
  pub const fn new(core: usize) -> Self {
    Self {
      core,
      max_pool_size: if core == 0 { 1 } else { core },
      keep_alive_time: Duration::from_secs(60),
      allow_core_timeout: true,
      task_queue_size: None,
      task_queue_type: TaskQueueType::Linked,
    }
  }

  /// The pool of a pinned dispatcher, whose one thread stays: Pekko's
  /// `ThreadPoolConfig()`, which does not let the core time out
  /// (`ThreadPoolBuilder.scala:45`), with one thread (`PinnedDispatcher.scala:41`).
  pub(super) const fn pinned() -> Self {
    Self::new(1).with_allow_core_timeout(false)
  }

  /// This pool with the section `settings` of a pinned dispatcher, and one thread:
  /// `threadPoolConfig.copy(corePoolSize = 1, maxPoolSize = 1)`
  /// (`PinnedDispatcher.scala:41`). The sizes of the section do not count.
  pub(crate) fn pinned_with(self, settings: &ExecutorSettings) -> Self {
    let own = self.with_settings(&ExecutorSettings { fixed_pool_size: None, ..*settings });
    Self { core: 1, max_pool_size: 1, ..own }
  }

  /// Sets how long a thread stays idle before it ends (`keep-alive-time`).
  #[must_use]
  pub const fn with_keep_alive_time(mut self, keep_alive_time: Duration) -> Self {
    self.keep_alive_time = keep_alive_time;
    self
  }

  /// Sets whether the threads of the core end too while they are idle
  /// (`allow-core-timeout`).
  #[must_use]
  pub const fn with_allow_core_timeout(mut self, allow_core_timeout: bool) -> Self {
    self.allow_core_timeout = allow_core_timeout;
    self
  }

  /// Sets the maximum number of threads the pool may grow to when its bounded
  /// task queue is full (`max-pool-size`, `reference.conf:560-571`).
  /// Values below `core` are clamped to `core` at runtime.
  #[must_use]
  pub const fn with_max_pool_size(mut self, max_pool_size: usize) -> Self {
    self.max_pool_size = max_pool_size;
    self
  }

  /// Sets the bounded capacity of the task queue (`task-queue-size`,
  /// `reference.conf:574`), or `None` for an unbounded queue.
  #[must_use]
  pub const fn with_task_queue_size(mut self, task_queue_size: Option<NonZeroUsize>) -> Self {
    self.task_queue_size = task_queue_size;
    self
  }

  /// Sets the task queue type (`task-queue-type`, `reference.conf:576`).
  #[must_use]
  pub const fn with_task_queue_type(mut self, task_queue_type: TaskQueueType) -> Self {
    self.task_queue_type = task_queue_type;
    self
  }

  /// Sets how many threads the pool keeps for its tasks.
  pub(super) const fn with_core(mut self, core: usize) -> Self {
    self.core = core;
    if self.max_pool_size < core {
      self.max_pool_size = core;
    }
    self
  }

  /// The pool that the `settings` of a dispatcher ask for. What they leave out is
  /// as in this configuration. They name the `thread-pool-executor` or none: the
  /// factories make the executor that they name.
  ///
  /// Mirrors `ThreadPoolExecutorConfigurator` (`AbstractDispatcher.scala:558-594`),
  /// which reads `keep-alive-time` in whole milliseconds.
  ///
  /// # Panics
  ///
  /// Panics when `fixed-pool-size` is 0, which the pool behind Pekko's dispatchers
  /// refuses too when it is made.
  pub(super) fn with_settings(mut self, settings: &ExecutorSettings) -> Self {
    if let Some(core) = settings.resolve_core_pool_size(scaled_pool_size) {
      let fixed = settings.fixed_pool_size;
      assert!(fixed != Some(FixedPoolSize::Threads(0)), "a thread pool cannot have a fixed-pool-size of 0");
      self.core = core;
    }
    if let Some(max) = settings.resolve_max_pool_size(scaled_pool_size) {
      self.max_pool_size = max.max(self.core);
    } else if self.max_pool_size < self.core {
      self.max_pool_size = self.core;
    }
    if let Some(queue_size) = settings.resolve_task_queue_size() {
      self.task_queue_size = queue_size;
    }
    if let Some(queue_type) = settings.task_queue_type {
      self.task_queue_type = queue_type;
    }
    if let Some(time) = settings.keep_alive_time {
      self.keep_alive_time = Duration::new(time.as_secs(), time.subsec_millis() * 1_000_000);
    }
    self.allow_core_timeout = settings.allow_core_timeout.unwrap_or(self.allow_core_timeout);
    self
  }

  /// Panics when `maximumPoolSize <= 0` (`AbstractDispatcher.scala:527-537`,
  /// `ThreadPoolBuilder.scala:175-185`), or when the core may end but would not
  /// be idle for any time before it does (`AbstractDispatcher.scala:537`).
  pub(super) const fn check(self) {
    assert!(self.effective_max_pool_size() > 0, "a thread pool needs a maximum pool size above zero");
    assert!(
      !(self.allow_core_timeout && self.keep_alive_time.is_zero()),
      "a thread pool whose core threads time out needs a keep-alive time above zero"
    );
  }

  pub(super) const fn core(self) -> usize {
    self.core
  }

  pub(super) const fn effective_max_pool_size(self) -> usize {
    if self.max_pool_size > self.core {
      self.max_pool_size
    } else {
      self.core
    }
  }

  pub(super) const fn task_queue_size(self) -> Option<NonZeroUsize> {
    self.task_queue_size
  }

  pub(super) const fn keep_alive_time(self) -> Duration {
    self.keep_alive_time
  }

  pub(super) const fn allows_core_timeout(self) -> bool {
    self.allow_core_timeout
  }
}
