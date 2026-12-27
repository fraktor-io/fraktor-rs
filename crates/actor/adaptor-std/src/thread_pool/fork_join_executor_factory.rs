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

//! Makes the fork-join executor of each dispatcher that asks.

use alloc::boxed::Box;
use core::num::NonZeroUsize;
use std::sync::Arc;

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  thread::ThreadNumbers,
  DispatcherExecutor, DispatcherExecutorFactory,
};

use super::{
  config::{available_processors, scaled},
  scaled_pool_size, ForkJoinConfig, ForkJoinExecutor, ThreadPoolConfig, ThreadPoolExecutor,
};
use crate::affinity_pool::AffinityPoolExecutorFactory;
use crate::thread_numbers::{NumberedExecutors, NumberedFactory, OwnThreadNumbers};

#[cfg(test)]
#[path = "fork_join_executor_factory_test.rs"]
mod tests;

/// Makes a [`ForkJoinExecutor`] of a fixed number of threads.
///
/// Mirrors Pekko's `ForkJoinExecutorConfigurator`
/// (`ForkJoinExecutorConfigurator.scala`); [`scaled_pool_size`] gives the
/// number of threads the way `ThreadPoolConfig.scaledPoolSize` does. Settings
/// that name the `thread-pool-executor` get a [`ThreadPoolExecutor`], and so
/// does a pinned dispatcher, whose one thread comes from a
/// `ThreadPoolExecutorConfigurator` upstream (`Dispatchers.scala`,
/// `PinnedDispatcherConfigurator`).
#[derive(Clone, Copy, Debug)]
pub struct ForkJoinExecutorFactory {
  threads: NonZeroUsize,
}

impl ForkJoinExecutorFactory {
  /// A factory of executors of `threads` threads.
  #[must_use]
  pub const fn new(threads: NonZeroUsize) -> Self {
    Self { threads }
  }

  /// A factory sized by Pekko v2.0.0's `default-dispatcher`
  /// `fork-join-executor` defaults (`reference.conf`: `parallelism-min = 8`,
  /// `parallelism-factor = 1.0`, `parallelism-max = 64`).
  #[must_use]
  pub fn default_dispatcher() -> Self {
    Self::default_dispatcher_for(available_processors())
  }

  /// A factory sized by Pekko v2.0.0's `internal-dispatcher`
  /// `fork-join-executor` defaults (`reference.conf:643-653`:
  /// `parallelism-min = 4`, `parallelism-factor = 1.0`, `parallelism-max = 64`).
  #[must_use]
  pub fn internal_dispatcher() -> Self {
    Self::internal_dispatcher_for(available_processors())
  }

  /// Returns the number of threads each executor this factory creates starts.
  #[must_use]
  pub const fn threads(&self) -> NonZeroUsize {
    self.threads
  }

  fn default_dispatcher_for(processors: usize) -> Self {
    Self::sized(scaled(processors, 8, 1.0, 64))
  }

  fn internal_dispatcher_for(processors: usize) -> Self {
    Self::sized(scaled(processors, 4, 1.0, 64))
  }

  fn sized(size: usize) -> Self {
    Self::new(NonZeroUsize::new(size).unwrap_or(NonZeroUsize::MIN))
  }
}

impl NumberedExecutors for ForkJoinExecutorFactory {
  fn make(
    &self,
    name: &str,
    settings: Option<&ExecutorSettings>,
    numbers: Arc<dyn ThreadNumbers>,
  ) -> Box<dyn DispatcherExecutor> {
    let Some(settings) = settings else {
      return Box::new(ForkJoinExecutor::numbered(name, ForkJoinConfig::new(self.threads), numbers));
    };
    if settings.executor == Some(ExecutorKind::ThreadPool) {
      let config = ThreadPoolConfig::new(self.threads.get()).with_settings(settings);
      return Box::new(ThreadPoolExecutor::numbered(name, config, numbers));
    }
    if settings.executor == Some(ExecutorKind::AffinityPool) {
      let factory = AffinityPoolExecutorFactory::default_affinity_pool();
      return factory.make(name, Some(settings), numbers);
    }
    let threads = settings.resolve_parallelism(scaled_pool_size).unwrap_or(self.threads);
    let mut config = ForkJoinConfig::new(threads);
    if let Some(mode) = settings.task_peeking_mode {
      config = config.with_task_peeking_mode(mode);
    }
    Box::new(ForkJoinExecutor::numbered(name, config, numbers))
  }

  fn pinned_config(&self, settings: &ExecutorSettings) -> Option<ThreadPoolConfig> {
    let is_named = settings.executor == Some(ExecutorKind::ThreadPool);
    is_named.then(|| ThreadPoolConfig::new(self.threads.get()).pinned_with(settings))
  }
}

impl DispatcherExecutorFactory for ForkJoinExecutorFactory {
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
