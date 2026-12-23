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

use std::time::Duration;

use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings, FixedPoolSize};

use super::config::scaled_pool_size;

#[cfg(test)]
#[path = "thread_pool_config_test.rs"]
mod tests;

/// The settings of a [`ThreadPoolExecutor`](super::ThreadPoolExecutor).
///
/// Mirrors the part of Pekko's `ThreadPoolConfig` (`ThreadPoolBuilder.scala`)
/// that matters while the queue takes every task (`task-queue-size = -1`): the
/// pool then never has more threads than its core.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ThreadPoolConfig {
  core: usize,
  keep_alive_time: Duration,
  allow_core_timeout: bool,
}

impl ThreadPoolConfig {
  /// A pool of up to `core` threads. A thread that stays idle for 60 seconds
  /// ends, as with the defaults of `thread-pool-executor`
  /// (`keep-alive-time` and `allow-core-timeout`, `reference.conf:537`, `581`).
  ///
  /// A `core` of 0 gives a pool of one thread.
  #[must_use]
  pub const fn new(core: usize) -> Self {
    Self { core, keep_alive_time: Duration::from_secs(60), allow_core_timeout: true }
  }

  /// The pool of a pinned dispatcher, whose one thread stays: Pekko's
  /// `ThreadPoolConfig()`, which does not let the core time out
  /// (`ThreadPoolBuilder.scala:45`), with one thread (`PinnedDispatcher.scala:41`).
  pub(super) const fn pinned() -> Self {
    Self::new(1).with_allow_core_timeout(false)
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

  /// Sets how many threads the pool keeps for its tasks.
  pub(super) const fn with_core(mut self, core: usize) -> Self {
    self.core = core;
    self
  }

  /// The pool that the `settings` of a dispatcher ask for. What they leave out is
  /// as in this configuration. So is everything when they name another executor,
  /// because Pekko then reads the section of that one
  /// (`AbstractDispatcher.scala:410-448`).
  ///
  /// Mirrors `ThreadPoolExecutorConfigurator` (`AbstractDispatcher.scala:558-594`),
  /// which reads `keep-alive-time` in whole milliseconds.
  ///
  /// # Panics
  ///
  /// Panics when `fixed-pool-size` is 0, which the pool behind Pekko's dispatchers
  /// refuses too when it is made.
  pub(super) fn with_settings(mut self, settings: &ExecutorSettings) -> Self {
    if matches!(settings.executor, Some(ExecutorKind::Default | ExecutorKind::ForkJoin)) {
      return self;
    }
    if let Some(core) = settings.resolve_core_pool_size(scaled_pool_size) {
      let fixed = settings.fixed_pool_size;
      assert!(fixed != Some(FixedPoolSize::Threads(0)), "a thread pool cannot have a fixed-pool-size of 0");
      self.core = core;
    }
    if let Some(time) = settings.keep_alive_time {
      self.keep_alive_time = Duration::new(time.as_secs(), time.subsec_millis() * 1_000_000);
    }
    self.allow_core_timeout = settings.allow_core_timeout.unwrap_or(self.allow_core_timeout);
    self
  }

  /// Panics when the core may end but would not be idle for any time before it
  /// does, which the pool behind Pekko's dispatchers refuses too when it is made
  /// (`AbstractDispatcher.scala:537`).
  pub(super) const fn check(self) {
    assert!(
      !(self.allow_core_timeout && self.keep_alive_time.is_zero()),
      "a thread pool whose core threads time out needs a keep-alive time above zero"
    );
  }

  pub(super) const fn core(self) -> usize {
    self.core
  }

  pub(super) const fn keep_alive_time(self) -> Duration {
    self.keep_alive_time
  }

  pub(super) const fn allows_core_timeout(self) -> bool {
    self.allow_core_timeout
  }
}
