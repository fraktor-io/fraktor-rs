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

//! Makes a fixed pool of threads for each dispatcher that asks.

use alloc::boxed::Box;
use core::num::NonZeroUsize;

use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory};

use crate::thread_pool_config::scaled_pool_size;
use crate::thread_pool_executor::ThreadPoolExecutor;

#[cfg(test)]
#[path = "thread_pool_executor_factory_test.rs"]
mod tests;

/// Makes a [`ThreadPoolExecutor`] of a fixed number of threads.
///
/// Mirrors Pekko's `ThreadPoolExecutorConfigurator` with `fixed-pool-size`
/// (`AbstractDispatcher.scala`); [`scaled_pool_size`](crate::scaled_pool_size)
/// gives the number the way `ThreadPoolConfig.scaledPoolSize` does. A
/// pinned dispatcher asks for one thread.
#[derive(Clone, Copy, Debug)]
pub struct ThreadPoolExecutorFactory {
  threads: NonZeroUsize,
}

impl ThreadPoolExecutorFactory {
  /// A factory of pools of `threads` threads.
  #[must_use]
  pub const fn new(threads: NonZeroUsize) -> Self {
    Self { threads }
  }

  /// A factory sized by Pekko v2.0.0's `default-dispatcher`
  /// `fork-join-executor` defaults (`reference.conf`: `parallelism-min = 8`,
  /// `parallelism-factor = 1.0`, `parallelism-max = 64`).
  #[must_use]
  pub fn default_dispatcher() -> Self {
    let size = scaled_pool_size(8, 1.0, 64);
    Self::new(NonZeroUsize::new(size).unwrap_or(NonZeroUsize::MIN))
  }

  /// A factory sized by Pekko v2.0.0's `internal-dispatcher`
  /// `fork-join-executor` defaults (`reference.conf:643-653`:
  /// `parallelism-min = 4`, `parallelism-factor = 1.0`, `parallelism-max = 64`).
  #[must_use]
  pub fn internal_dispatcher() -> Self {
    let size = scaled_pool_size(4, 1.0, 64);
    Self::new(NonZeroUsize::new(size).unwrap_or(NonZeroUsize::MIN))
  }

  /// A factory sized by Pekko v2.0.0's `default-blocking-io-dispatcher`
  /// `thread-pool-executor` defaults (`reference.conf:655-676`:
  /// `fixed-pool-size = 16`).
  #[must_use]
  pub const fn default_blocking_io_dispatcher() -> Self {
    Self::new(NonZeroUsize::MIN.saturating_add(15))
  }

  /// Returns the number of threads each pool this factory creates starts.
  #[must_use]
  pub const fn threads(&self) -> NonZeroUsize {
    self.threads
  }
}

impl DispatcherExecutorFactory for ThreadPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, self.threads))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    let threads = settings.resolve_threads(scaled_pool_size).unwrap_or(self.threads);
    Box::new(ThreadPoolExecutor::new(name, threads))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, NonZeroUsize::MIN))
  }
}
