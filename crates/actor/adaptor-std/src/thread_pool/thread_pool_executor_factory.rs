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

//! Makes a pool of threads for each dispatcher that asks.

use alloc::boxed::Box;
use core::num::NonZeroUsize;

use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory};

use super::{scaled_pool_size, ThreadPoolConfig, ThreadPoolExecutor};

#[cfg(test)]
#[path = "thread_pool_executor_factory_test.rs"]
mod tests;

/// Makes a [`ThreadPoolExecutor`] of up to a given number of threads.
///
/// Mirrors Pekko's `ThreadPoolExecutorConfigurator` with `fixed-pool-size`
/// (`AbstractDispatcher.scala`); [`scaled_pool_size`]
/// gives the number the way `ThreadPoolConfig.scaledPoolSize` does. The threads
/// start with the tasks and end after 60 idle seconds ([`ThreadPoolConfig::new`]).
/// The one thread of a pinned dispatcher stays.
///
/// It takes only the number of threads from a dispatcher's settings and always
/// makes a [`ThreadPoolExecutor`], also when the settings name the
/// `fork-join-executor`. Register a
/// [`ForkJoinExecutorFactory`](super::ForkJoinExecutorFactory) to have the
/// settings choose between the two.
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

  /// A factory sized by Pekko v2.0.0's `default-blocking-io-dispatcher`
  /// `thread-pool-executor` defaults (`reference.conf:655-676`:
  /// `fixed-pool-size = 16`).
  #[must_use]
  pub const fn default_blocking_io_dispatcher() -> Self {
    Self::new(NonZeroUsize::MIN.saturating_add(15))
  }

  /// Returns the most threads that each pool of this factory has.
  #[must_use]
  pub const fn threads(&self) -> NonZeroUsize {
    self.threads
  }
}

impl DispatcherExecutorFactory for ThreadPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, ThreadPoolConfig::new(self.threads.get())))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    let threads = settings.resolve_threads(scaled_pool_size).unwrap_or(self.threads);
    Box::new(ThreadPoolExecutor::new(name, ThreadPoolConfig::new(threads.get())))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, ThreadPoolConfig::pinned()))
  }
}
