// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Factory for [`AffinityPoolExecutor`](super::AffinityPoolExecutor).

use alloc::boxed::Box;

use fraktor_actor_port::{executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory};

use super::{affinity_pool_config::AffinityPoolConfig, affinity_pool_executor::AffinityPoolExecutor};
use crate::thread_pool::{ThreadPoolConfig, ThreadPoolExecutor};

/// Makes an [`AffinityPoolExecutor`] with a given [`AffinityPoolConfig`].
///
/// Mirrors Pekko v2.0.0's `AffinityPoolConfigurator`
/// (`AffinityPool.scala:315-366`).
#[derive(Clone, Copy, Debug)]
pub struct AffinityPoolExecutorFactory {
  config: AffinityPoolConfig,
}

impl AffinityPoolExecutorFactory {
  /// Creates a factory using `config`.
  #[must_use]
  pub const fn new(config: AffinityPoolConfig) -> Self {
    Self { config }
  }

  /// Creates a factory sized by Pekko v2.0.0's `affinity-pool-executor`
  /// defaults (`reference.conf:405-472`).
  #[must_use]
  pub fn default_affinity_pool() -> Self {
    Self::new(AffinityPoolConfig::default_scaled())
  }

  /// Returns the factory's base [`AffinityPoolConfig`].
  #[must_use]
  pub const fn config(&self) -> AffinityPoolConfig {
    self.config
  }
}

impl DispatcherExecutorFactory for AffinityPoolExecutorFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(AffinityPoolExecutor::new(name, self.config))
  }

  fn create_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    Box::new(AffinityPoolExecutor::new(name, self.config.with_settings(settings)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(ThreadPoolExecutor::new(name, ThreadPoolConfig::new(1).with_allow_core_timeout(false)))
  }
}
