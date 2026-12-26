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

//! How many threads a fork-join pool uses, how long idle threads stay, and how
//! a worker peeks its own queue.

use std::{num::NonZeroUsize, time::Duration};

use fraktor_actor_port::executor::TaskPeekingMode;

use super::fork_join_decision::default_minimum_runnable;

/// The default keep-alive timeout of Pekko's `PekkoForkJoinPool`
/// (`ForkJoinPoolConstants.scala:22`: `DefaultKeepAliveMillis = 60000`).
const DEFAULT_KEEP_ALIVE: Duration = Duration::from_secs(60);

/// The default maximum pool size of Pekko's `PekkoForkJoinPool`
/// (`ForkJoinPoolConstants.scala:21`: `MaxCap = 0x7FFF`, `reference.conf:499`).
const DEFAULT_MAX_POOL_SIZE: NonZeroUsize = match NonZeroUsize::new(0x7fff) {
  | Some(cap) => cap,
  | None => NonZeroUsize::MIN,
};

/// The settings of a [`ForkJoinExecutor`](super::ForkJoinExecutor).
///
/// Mirrors Pekko's `fork-join-executor` configuration (`reference.conf:476-514`,
/// `ForkJoinExecutorConfigurator.scala:26-59, 108-183`,
/// `ForkJoinPoolConstants.scala:21-22`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkJoinConfig {
  parallelism: NonZeroUsize,
  keep_alive_time: Duration,
  task_peeking_mode: TaskPeekingMode,
  max_pool_size: NonZeroUsize,
  minimum_runnable: usize,
}

impl ForkJoinConfig {
  /// A fork-join pool with up to `parallelism` base worker threads, 60-second
  /// idle keep-alive (`ForkJoinPoolConstants.scala:22`), `FIFO` task peeking
  /// (`reference.conf:488-490`), `maximum-pool-size` of `max(parallelism, 32767)`
  /// (`ForkJoinPoolConstants.scala:21`), and a `minimum-runnable` of
  /// `min(8, max(1, parallelism / 2))`, to which Pekko resolves its default of
  /// `-1` on a current JDK (`reference.conf:505-514`,
  /// `ForkJoinExecutorConfigurator.scala:39-45`).
  #[must_use]
  pub const fn new(parallelism: NonZeroUsize) -> Self {
    let max_pool_size =
      if parallelism.get() > DEFAULT_MAX_POOL_SIZE.get() { parallelism } else { DEFAULT_MAX_POOL_SIZE };
    Self {
      parallelism,
      keep_alive_time: DEFAULT_KEEP_ALIVE,
      task_peeking_mode: TaskPeekingMode::Fifo,
      max_pool_size,
      minimum_runnable: default_minimum_runnable(parallelism.get()),
    }
  }

  /// Sets how long an idle worker thread stays before ending.
  #[must_use]
  pub const fn with_keep_alive_time(mut self, keep_alive_time: Duration) -> Self {
    self.keep_alive_time = keep_alive_time;
    self
  }

  /// Sets how a worker peeks its own local queue (`FIFO` or `LIFO`).
  #[must_use]
  pub const fn with_task_peeking_mode(mut self, task_peeking_mode: TaskPeekingMode) -> Self {
    self.task_peeking_mode = task_peeking_mode;
    self
  }

  /// Sets the maximum total number of worker threads (base plus compensating
  /// threads for [`blocking`](super::blocking)), clamped to at least
  /// [`parallelism`](Self::parallelism) (`reference.conf:492-499`).
  #[must_use]
  pub const fn with_max_pool_size(mut self, max_pool_size: NonZeroUsize) -> Self {
    self.max_pool_size = if max_pool_size.get() < self.parallelism.get() { self.parallelism } else { max_pool_size };
    self
  }

  /// Sets the minimum number of non-blocked (runnable) worker threads the pool
  /// tries to maintain during [`blocking`](super::blocking) sections
  /// (`reference.conf:501-514`). Setting `0` disables compensation entirely.
  #[must_use]
  pub const fn with_minimum_runnable(mut self, minimum_runnable: usize) -> Self {
    self.minimum_runnable = minimum_runnable;
    self
  }

  /// Returns the configured base parallelism.
  #[must_use]
  pub const fn parallelism(self) -> NonZeroUsize {
    self.parallelism
  }

  /// Returns the idle keep-alive duration for worker threads.
  #[must_use]
  pub const fn keep_alive_time(self) -> Duration {
    self.keep_alive_time
  }

  /// Returns the local task peeking mode (`FIFO` or `LIFO`).
  #[must_use]
  pub const fn task_peeking_mode(self) -> TaskPeekingMode {
    self.task_peeking_mode
  }

  /// Returns the maximum total worker thread count including compensating
  /// threads.
  #[must_use]
  pub const fn max_pool_size(self) -> NonZeroUsize {
    self.max_pool_size
  }

  /// Returns the minimum runnable worker count maintained during managed
  /// blocking (`0` disables compensation).
  #[must_use]
  pub const fn minimum_runnable(self) -> usize {
    self.minimum_runnable
  }
}
