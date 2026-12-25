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

/// Makes a [`ThreadPoolExecutor`] with a given [`ThreadPoolConfig`].
///
/// Mirrors Pekko's `ThreadPoolExecutorConfigurator` (`AbstractDispatcher.scala`);
/// [`scaled_pool_size`] gives the number of threads the way
/// `ThreadPoolConfig.scaledPoolSize` does. The one thread of a pinned dispatcher
/// stays, whatever the configuration.
///
/// The settings of a dispatcher go ahead of the configuration, key by key. The
/// factory always makes a [`ThreadPoolExecutor`], also when the settings name the
/// `fork-join-executor`; the pool then has the threads that `parallelism-min`,
/// `parallelism-factor`, and `parallelism-max` give, which live as long as the
/// configuration says. Register a
/// [`ForkJoinExecutorFactory`](super::ForkJoinExecutorFactory) to have the
/// settings choose between the two.
#[derive(Clone, Copy, Debug)]
pub struct ThreadPoolExecutorFactory {
  config: ThreadPoolConfig,
}

impl ThreadPoolExecutorFactory {
  /// A factory of pools of up to `threads` threads, which end after 60 idle
  /// seconds ([`ThreadPoolConfig::new`]).
  #[must_use]
  pub const fn new(threads: NonZeroUsize) -> Self {
    Self::with_config(ThreadPoolConfig::new(threads.get()))
  }

  /// A factory of pools as `config` describes them.
  #[must_use]
  pub const fn with_config(config: ThreadPoolConfig) -> Self {
    Self { config }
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
    let limit = match self.config.task_queue_size() {
      | Some(_) => self.config.effective_max_pool_size(),
      | None => self.config.core(),
    };
    match NonZeroUsize::new(limit) {
      | Some(threads) => threads,
      | None => NonZeroUsize::MIN,
    }
  }
}

impl DispatcherExecutorFactory for ThreadPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, self.config))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    let parallelism = settings.resolve_parallelism(scaled_pool_size);
    let config = parallelism.map_or(self.config, |threads| self.config.with_core(threads.get()));
    Box::new(ThreadPoolExecutor::new(name, config.with_settings(settings)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, ThreadPoolConfig::pinned()))
  }
}
