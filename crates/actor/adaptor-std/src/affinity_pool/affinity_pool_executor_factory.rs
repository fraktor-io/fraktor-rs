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
use std::{fmt, sync::Arc};

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  thread::ThreadNumbers,
  DispatcherExecutor, DispatcherExecutorFactory,
};

use super::{
  affinity_pool_config::AffinityPoolConfig, affinity_pool_executor::AffinityPoolExecutor,
  fair_distribution_hash_cache::FairDistributionHashCache, queue_selector::QueueSelector,
  rejection_handler::RejectionHandler, throw_on_overflow_rejection_handler::ThrowOnOverflowRejectionHandler,
};
use crate::thread_numbers::{NumberedExecutors, NumberedFactory, OwnThreadNumbers};
use crate::thread_pool::{ForkJoinExecutorFactory, ThreadPoolConfig, ThreadPoolExecutor};

type QueueSelectorFactoryFn = Arc<dyn Fn() -> Arc<dyn QueueSelector> + Send + Sync>;
type RejectionHandlerFactoryFn = Arc<dyn Fn() -> Arc<dyn RejectionHandler> + Send + Sync>;

/// Makes an [`AffinityPoolExecutor`] with a given [`AffinityPoolConfig`] and
/// optional custom queue-selector and rejection-handler factories.
///
/// Mirrors Pekko v2.0.0's `AffinityPoolConfigurator`
/// (`AffinityPool.scala:315-366`, `reference.conf:427,442`).
///
/// A dispatcher whose settings name another executor gets that one
/// (`AbstractDispatcher.scala:410-448`).
#[derive(Clone)]
pub struct AffinityPoolExecutorFactory {
  config: AffinityPoolConfig,
  queue_selector_factory: Option<QueueSelectorFactoryFn>,
  rejection_handler_factory: Option<RejectionHandlerFactoryFn>,
}

impl fmt::Debug for AffinityPoolExecutorFactory {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("AffinityPoolExecutorFactory")
      .field("config", &self.config)
      .field("custom_queue_selector", &self.queue_selector_factory.is_some())
      .field("custom_rejection_handler", &self.rejection_handler_factory.is_some())
      .finish()
  }
}

impl AffinityPoolExecutorFactory {
  /// Creates a factory using `config` with Pekko's default
  /// [`FairDistributionHashCache`] and [`ThrowOnOverflowRejectionHandler`].
  #[must_use]
  pub const fn new(config: AffinityPoolConfig) -> Self {
    Self { config, queue_selector_factory: None, rejection_handler_factory: None }
  }

  /// Creates a factory sized by Pekko v2.0.0's `affinity-pool-executor`
  /// defaults (`reference.conf:405-472`).
  #[must_use]
  pub fn default_affinity_pool() -> Self {
    Self::new(AffinityPoolConfig::default_scaled())
  }

  /// Configures a custom [`QueueSelector`] factory (`queue-selector`,
  /// `reference.conf:442`, `AffinityPool.scala:326-336`).
  #[must_use]
  pub fn with_queue_selector_factory<F>(mut self, factory: F) -> Self
  where
    F: Fn() -> Arc<dyn QueueSelector> + Send + Sync + 'static,
  {
    self.queue_selector_factory = Some(Arc::new(factory));
    self
  }

  /// Configures a custom [`RejectionHandler`] factory (`rejection-handler`,
  /// `reference.conf:427`, `AffinityPool.scala:338-347`).
  #[must_use]
  pub fn with_rejection_handler_factory<F>(mut self, factory: F) -> Self
  where
    F: Fn() -> Arc<dyn RejectionHandler> + Send + Sync + 'static,
  {
    self.rejection_handler_factory = Some(Arc::new(factory));
    self
  }

  /// Returns the factory's base [`AffinityPoolConfig`].
  #[must_use]
  pub const fn config(&self) -> AffinityPoolConfig {
    self.config
  }
}

impl NumberedExecutors for AffinityPoolExecutorFactory {
  fn make(
    &self,
    name: &str,
    settings: Option<&ExecutorSettings>,
    numbers: Arc<dyn ThreadNumbers>,
  ) -> Box<dyn DispatcherExecutor> {
    let config = match settings {
      | None => self.config,
      | Some(settings) if settings.executor.is_some_and(|named| named != ExecutorKind::AffinityPool) => {
        return ForkJoinExecutorFactory::default_dispatcher().make(name, Some(settings), numbers);
      },
      | Some(settings) => self.config.with_settings(settings),
    };
    let selector = match &self.queue_selector_factory {
      | Some(factory) => factory(),
      | None => Arc::new(FairDistributionHashCache::new(config.fair_work_distribution_threshold())),
    };
    let handler = match &self.rejection_handler_factory {
      | Some(factory) => factory(),
      | None => Arc::new(ThrowOnOverflowRejectionHandler::new()),
    };
    Box::new(AffinityPoolExecutor::numbered(name, config, selector, handler, numbers))
  }

  fn pinned_config(&self, settings: &ExecutorSettings) -> Option<ThreadPoolConfig> {
    ForkJoinExecutorFactory::default_dispatcher().pinned_config(settings)
  }
}

impl DispatcherExecutorFactory for AffinityPoolExecutorFactory {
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
    Some(Box::new(NumberedFactory::new(self.clone(), numbers)))
  }
}
