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

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  DispatcherExecutor, DispatcherExecutorFactory,
};

use super::{scaled_pool_size, ForkJoinExecutor, ThreadPoolExecutor};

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

  /// Returns the number of threads each executor this factory creates starts.
  #[must_use]
  pub const fn threads(&self) -> NonZeroUsize {
    self.threads
  }
}

impl DispatcherExecutorFactory for ForkJoinExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ForkJoinExecutor::new(name, self.threads))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    let threads = settings.resolve_threads(scaled_pool_size).unwrap_or(self.threads);
    match settings.executor {
      | Some(ExecutorKind::ThreadPool) => Box::new(ThreadPoolExecutor::new(name, threads)),
      | Some(ExecutorKind::Default | ExecutorKind::ForkJoin) | None => Box::new(ForkJoinExecutor::new(name, threads)),
    }
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, NonZeroUsize::MIN))
  }
}
