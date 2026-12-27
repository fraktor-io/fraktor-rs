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
use std::sync::Arc;

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  thread::ThreadNumbers,
  DispatcherExecutor, DispatcherExecutorFactory,
};

use super::{scaled_pool_size, ForkJoinExecutorFactory, ThreadPoolConfig, ThreadPoolExecutor};
use crate::thread_numbers::{NumberedExecutors, NumberedFactory, OwnThreadNumbers};

#[cfg(test)]
#[path = "thread_pool_executor_factory_test.rs"]
mod tests;

/// Makes a [`ThreadPoolExecutor`] with a given [`ThreadPoolConfig`].
///
/// Mirrors Pekko's `ThreadPoolExecutorConfigurator` (`AbstractDispatcher.scala`);
/// [`scaled_pool_size`] gives the number of threads the way
/// `ThreadPoolConfig.scaledPoolSize` does. A pinned dispatcher takes the
/// configuration too, but for the sizes, unless its settings name another executor
/// (`Dispatchers.scala:383-393`).
///
/// The settings of a dispatcher go ahead of the configuration, key by key. When
/// they name another executor, the dispatcher gets that one, as from a
/// [`ForkJoinExecutorFactory`], and the configuration does not count
/// (`AbstractDispatcher.scala:410-448`).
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

impl NumberedExecutors for ThreadPoolExecutorFactory {
  fn make(
    &self,
    name: &str,
    settings: Option<&ExecutorSettings>,
    numbers: Arc<dyn ThreadNumbers>,
  ) -> Box<dyn DispatcherExecutor> {
    let config = match settings {
      | None => self.config,
      | Some(settings) if settings.executor.is_some_and(|named| named != ExecutorKind::ThreadPool) => {
        return ForkJoinExecutorFactory::default_dispatcher().make(name, Some(settings), numbers);
      },
      | Some(settings) => {
        let parallelism = settings.resolve_parallelism(scaled_pool_size);
        let config = parallelism.map_or(self.config, |threads| self.config.with_core(threads.get()));
        config.with_settings(settings)
      },
    };
    Box::new(ThreadPoolExecutor::numbered(name, config, numbers))
  }

  fn pinned_config(&self, settings: &ExecutorSettings) -> Option<ThreadPoolConfig> {
    let is_own = settings.executor.is_none_or(|named| named == ExecutorKind::ThreadPool);
    is_own.then(|| self.config.pinned_with(settings))
  }
}

impl DispatcherExecutorFactory for ThreadPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.make(name, None, OwnThreadNumbers::shared())
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.make(name, Some(settings), OwnThreadNumbers::shared())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::pinned(name, None, OwnThreadNumbers::shared()))
  }

  fn create_pinned_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::pinned(name, self.pinned_config(settings), OwnThreadNumbers::shared()))
  }

  fn makes_thread_pool(&self, settings: &ExecutorSettings) -> bool {
    self.pinned_config(settings).is_some()
  }

  fn numbered_by(&self, numbers: Box<dyn ThreadNumbers>) -> Option<Box<dyn DispatcherExecutorFactory>> {
    Some(Box::new(NumberedFactory::new(*self, numbers)))
  }
}
