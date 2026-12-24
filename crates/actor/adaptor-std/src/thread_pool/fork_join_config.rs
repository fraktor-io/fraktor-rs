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

/// The default keep-alive timeout of Pekko's `PekkoForkJoinPool`
/// (`ForkJoinPoolConstants.scala:22`: `DefaultKeepAliveMillis = 60000`).
const DEFAULT_KEEP_ALIVE: Duration = Duration::from_secs(60);

/// The settings of a [`ForkJoinExecutor`](super::ForkJoinExecutor).
///
/// Mirrors Pekko's `fork-join-executor` configuration (`reference.conf:476-490`,
/// `ForkJoinExecutorConfigurator.scala:50-59, 163-175`,
/// `ForkJoinPoolConstants.scala:22`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkJoinConfig {
  parallelism: NonZeroUsize,
  keep_alive_time: Duration,
  task_peeking_mode: TaskPeekingMode,
}

impl ForkJoinConfig {
  /// A fork-join pool with up to `parallelism` worker threads, 60-second idle
  /// keep-alive (`ForkJoinPoolConstants.scala:22`), and `FIFO` task peeking
  /// (`reference.conf:488-490`).
  #[must_use]
  pub const fn new(parallelism: NonZeroUsize) -> Self {
    Self { parallelism, keep_alive_time: DEFAULT_KEEP_ALIVE, task_peeking_mode: TaskPeekingMode::Fifo }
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

  /// Returns the configured maximum parallelism.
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
}
